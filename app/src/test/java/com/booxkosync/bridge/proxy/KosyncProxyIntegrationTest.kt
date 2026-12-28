package com.booxkosync.bridge.proxy

import com.booxkosync.bridge.contract.GrimmoryContract
import com.booxkosync.bridge.contract.GrimmoryStubDispatcher
import com.booxkosync.bridge.data.BridgeConfig
import com.booxkosync.bridge.data.BridgeConfigProvider
import com.booxkosync.bridge.domain.BaseUrl
import com.booxkosync.bridge.domain.BookHash
import com.booxkosync.bridge.domain.EndpointReachabilityProbe
import com.booxkosync.bridge.domain.EpochMillis
import com.booxkosync.bridge.domain.KosyncAuthKey
import com.booxkosync.bridge.domain.ListenPort
import com.booxkosync.bridge.domain.ProgressFraction
import com.booxkosync.bridge.domain.ReachabilityProbeResult
import com.booxkosync.bridge.domain.ServerEndpoint
import com.booxkosync.bridge.domain.TailnetConnectionBudget
import com.booxkosync.bridge.domain.TailnetConnectionEnsurer
import com.booxkosync.bridge.domain.TailnetConnectionPolicy
import com.booxkosync.bridge.domain.TailscaleConnectRequestResult
import com.booxkosync.bridge.domain.TailscaleTunnelRequester
import com.booxkosync.bridge.domain.VpnTransportState
import com.booxkosync.bridge.kosync.AuthTestResult
import com.booxkosync.bridge.kosync.GeneratedKosyncContract
import com.booxkosync.bridge.kosync.KosyncProtocol
import com.booxkosync.bridge.kosync.OkHttpUpstreamForwarder
import com.booxkosync.bridge.onyx.OnyxLibrarySink
import com.booxkosync.bridge.onyx.OnyxWriteResult
import com.booxkosync.bridge.queue.FlushOutcome
import com.booxkosync.bridge.queue.InMemoryProgressBaselineStore
import com.booxkosync.bridge.queue.InMemorySyncStatusRecorder
import com.booxkosync.bridge.queue.InMemoryUpdateQueueStore
import com.booxkosync.bridge.queue.RetryScheduler
import com.booxkosync.bridge.queue.UpstreamQueueFlusher
import com.booxkosync.bridge.tailnet.TestTailnetEnsurers
import okhttp3.Dns
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import okhttp3.mockwebserver.Dispatcher
import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import okhttp3.mockwebserver.RecordedRequest
import org.json.JSONObject
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import java.net.InetAddress
import java.net.Socket
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.locks.ReentrantLock

/**
 * End-to-end proxy tests against BOTH the generated Grimmory stub AND a
 * generic reference koreader-sync-server-style upstream, plus monotonic
 * forward-only baseline regression protection.
 */
class KosyncProxyIntegrationTest {

    private lateinit var upstream: MockWebServer
    private lateinit var dispatcher: GrimmoryStubDispatcher
    private lateinit var proxyServer: LoopbackProxyServer
    private lateinit var configProvider: BridgeConfigProvider
    private lateinit var flushLock: ReentrantLock
    private lateinit var upstreamClient: OkHttpClient
    private lateinit var forwarder: OkHttpUpstreamForwarder
    private lateinit var queueStore: InMemoryUpdateQueueStore
    private lateinit var baselineStore: InMemoryProgressBaselineStore
    private lateinit var statusRecorder: InMemorySyncStatusRecorder
    private lateinit var onyxCalls: CopyOnWriteArrayList<Pair<KosyncProtocol.ProgressPayload, Boolean>>
    private lateinit var retryCount: AtomicInteger
    private lateinit var httpClient: OkHttpClient

    @Volatile
    private var upstreamUrlOverride: BaseUrl? = null

    @Volatile
    private var configUsernameOverride: String = GrimmoryContract.FIXTURE_USERNAME

    @Volatile
    private var configAuthKeyOverride: KosyncAuthKey? =
        requireNotNull(KosyncAuthKey.parseHex(GrimmoryContract.FIXTURE_STORED_MD5))

    @Volatile
    private var onyxResultOverride: ((KosyncProtocol.ProgressPayload) -> OnyxWriteResult)? = null

    @Volatile
    private var tailnetEnsurerOverride: TailnetConnectionEnsurer = TestTailnetEnsurers.assertNeverInvokedForNonTailnet()

    private fun hash(s: String): BookHash = requireNotNull(BookHash.parse(s))
    private fun pct(v: Double): ProgressFraction = requireNotNull(ProgressFraction.of(v))

    @Before
    fun setUp() {
        dispatcher = GrimmoryStubDispatcher()
        upstream = MockWebServer()
        upstream.dispatcher = dispatcher
        upstream.start()
        upstreamUrlOverride = BaseUrl.parseOrNull(upstream.url(GrimmoryContract.ROUTE_PREFIX).toString())
        configUsernameOverride = GrimmoryContract.FIXTURE_USERNAME
        configAuthKeyOverride = requireNotNull(KosyncAuthKey.parseHex(GrimmoryContract.FIXTURE_STORED_MD5))
        onyxResultOverride = null
        tailnetEnsurerOverride = TestTailnetEnsurers.assertNeverInvokedForNonTailnet()

        queueStore = InMemoryUpdateQueueStore()
        baselineStore = InMemoryProgressBaselineStore()
        statusRecorder = InMemorySyncStatusRecorder()
        onyxCalls = CopyOnWriteArrayList()
        retryCount = AtomicInteger(0)
        httpClient = OkHttpClient()

        configProvider = object : BridgeConfigProvider {
            override fun getConfig() = BridgeConfig(
                upstreamUrl = upstreamUrlOverride,
                username = configUsernameOverride,
                authKey = configAuthKeyOverride,
                listenPort = ListenPort.ephemeral(),
                proxyEnabled = true,
                booxWhitelistConfirmed = true
            )
        }
        flushLock = ReentrantLock()

        val fakeOnyx = object : OnyxLibrarySink {
            override fun applyProgress(
                payload: KosyncProtocol.ProgressPayload,
                protectNewerLocal: Boolean
            ): OnyxWriteResult {
                onyxCalls.add(payload to protectNewerLocal)
                onyxResultOverride?.let { return it(payload) }
                val mapping = KosyncProtocol.mapPercentageToOnyx(
                    payload.percentage,
                    payload.timestamp?.toMillis() ?: EpochMillis(1790007000_000L)
                ) ?: return OnyxWriteResult.Ignored("zero")
                return OnyxWriteResult.Updated(
                    bookTitle = "Dune.epub",
                    path = "/storage/emulated/0/Books/Dune.epub",
                    progressText = mapping.progressText,
                    readingStatus = mapping.readingStatus
                )
            }
        }

        val fakeScheduler = object : RetryScheduler {
            override fun scheduleRetry() {
                retryCount.incrementAndGet()
            }

            override fun scheduleImmediateFlush() {
                retryCount.incrementAndGet()
            }
        }

        val delegatingEnsurer = object : TailnetConnectionEnsurer {
            override fun ensureConnection(baseUrl: BaseUrl) = tailnetEnsurerOverride.ensureConnection(baseUrl)
        }
        upstreamClient = OkHttpUpstreamForwarder.defaultClient().newBuilder()
            .dns(object : Dns {
                override fun lookup(hostname: String): List<InetAddress> =
                    if (hostname.endsWith(".ts.net", ignoreCase = true)) {
                        listOf(InetAddress.getByName("127.0.0.1"))
                    } else {
                        Dns.SYSTEM.lookup(hostname)
                    }
            })
            .build()
        forwarder = OkHttpUpstreamForwarder(configProvider, delegatingEnsurer, client = upstreamClient)
        val engine = KosyncProxyEngine(
            configProvider = configProvider,
            statusRecorder = statusRecorder,
            onyxSink = fakeOnyx,
            queueStore = queueStore,
            forwarder = forwarder,
            retryScheduler = fakeScheduler,
            baselineStore = baselineStore,
            clock = { EpochMillis(1790007000_000L) },
            flushLock = flushLock
        )

        proxyServer = LoopbackProxyServer(
            requestedPort = ListenPort.ephemeral(),
            requestHandler = { engine.handle(it) }
        )
        proxyServer.start()
    }

    @After
    fun tearDown() {
        proxyServer.stop()
        forwarder.close()
        OkHttpUpstreamForwarder.shutdownClient(upstreamClient)
        runCatching { upstream.shutdown() }
    }

    private fun proxyPort(): Int = requireNotNull(proxyServer.actualPort)

    private fun proxyRequest(path: String): Request.Builder {
        return Request.Builder()
            .url("http://127.0.0.1:${proxyPort()}$path")
            .header("Accept", GeneratedKosyncContract.ACCEPT_V1)
            .header(GeneratedKosyncContract.HEADER_USER, "random-reader")
            .header(GeneratedKosyncContract.HEADER_KEY, "5d41402abc4b2a76b9719d911017c592")
    }

    // -------------------------------------------------------------------------
    // Finding #1 (F-00): Monotonic Forward-Only Progress Baseline Guard
    // -------------------------------------------------------------------------

    @Test
    fun pull89ThenPush0DropsRegressionLeavesUpstreamUntouchedAndAcksSafely() {
        val doc = "deadbeef0123456789abcdef01234567"
        dispatcher.seedProgress(
            doc,
            """{"document":"$doc","percentage":0.89,"progress":"/body/p[89]","device":"Boox Reader","device_id":"dev1","timestamp":1790006500}"""
        )

        // 1. Reader pulls 89% -> sets persisted baseline = 0.89
        httpClient.newCall(proxyRequest("/syncs/progress/$doc").get().build()).execute().use { resp ->
            assertEquals(200, resp.code)
            assertTrue(resp.body!!.string().contains("0.89"))
        }
        assertEquals(pct(0.89), baselineStore.getBaseline(hash(doc)))
        assertEquals(1, dispatcher.recordedRequests.size)
        onyxCalls.clear()

        // 2. Fresh launcher-opened Kobalt pushes 0% -> MUST be dropped, upstream UNTOUCHED, safe 200 ack
        val zeroPut = """{"document":"$doc","percentage":0.0,"progress":"/body/p[1]","device":"Boox Reader","device_id":"dev1"}"""
        httpClient.newCall(
            proxyRequest("/syncs/progress").put(zeroPut.toRequestBody("application/json".toMediaType())).build()
        ).execute().use { resp ->
            assertEquals(200, resp.code)
            assertEquals("regression", resp.header("X-Boox-KOSync-Dropped"))
            val ack = JSONObject(resp.body!!.string())
            assertEquals(doc, ack.getString("document"))
            assertTrue(ack.getLong("timestamp") > 0L)
        }

        // Upstream received ZERO PUTs (still only the 1 GET); queue empty; Onyx untouched
        assertEquals(1, dispatcher.recordedRequests.size)
        assertEquals(0, queueStore.count())
        assertEquals(0, onyxCalls.size)
        val err = statusRecorder.getStatus().lastError
        assertTrue("error must record dropped 0% regression: $err", err.contains("0%"))
        assertTrue("error must record baseline 89%: $err", err.contains("89%"))
    }

    @Test
    fun pull89ThenPush91ForwardsAndAdvancesBaselineThenRejects90() {
        val doc = "abcdef0123456789abcdef0123456789"
        dispatcher.seedProgress(
            doc,
            """{"document":"$doc","percentage":0.89,"progress":"/body/p[89]","timestamp":1790006500}"""
        )

        // Pull 89%
        httpClient.newCall(proxyRequest("/syncs/progress/$doc").get().build()).execute().use { resp ->
            assertEquals(200, resp.code)
        }
        assertEquals(pct(0.89), baselineStore.getBaseline(hash(doc)))

        // Push 91% -> forwarded, baseline advances to 91%
        val forwardPut = """{"document":"$doc","percentage":0.91,"progress":"/body/p[91]"}"""
        httpClient.newCall(
            proxyRequest("/syncs/progress").put(forwardPut.toRequestBody("application/json".toMediaType())).build()
        ).execute().use { resp ->
            assertEquals(200, resp.code)
            assertTrue(resp.body!!.string().contains(GrimmoryContract.PROGRESS_UPDATE_STATUS_VALUE))
        }
        assertEquals(pct(0.91), baselineStore.getBaseline(hash(doc)))
        assertEquals(2, dispatcher.recordedRequests.size)

        // Subsequent push 90% (below new 91% baseline) -> dropped!
        val regressPut = """{"document":"$doc","percentage":0.90,"progress":"/body/p[90]"}"""
        httpClient.newCall(
            proxyRequest("/syncs/progress").put(regressPut.toRequestBody("application/json".toMediaType())).build()
        ).execute().use { resp ->
            assertEquals(200, resp.code)
            assertEquals("regression", resp.header("X-Boox-KOSync-Dropped"))
        }
        assertEquals(2, dispatcher.recordedRequests.size)
        assertTrue(statusRecorder.getStatus().lastError.contains("90%"))
        assertTrue(statusRecorder.getStatus().lastError.contains("91%"))
    }

    @Test
    fun pushWithNoPriorBaselineForwardsNormallyAndEstablishesBaseline() {
        val doc = "11112222333344445555666677778888"
        val firstPut = """{"document":"$doc","percentage":0.15,"progress":"/body/p[15]"}"""
        httpClient.newCall(
            proxyRequest("/syncs/progress").put(firstPut.toRequestBody("application/json".toMediaType())).build()
        ).execute().use { resp ->
            assertEquals(200, resp.code)
            assertTrue(resp.body!!.string().contains(GrimmoryContract.PROGRESS_UPDATE_STATUS_VALUE))
        }
        assertEquals(1, dispatcher.recordedRequests.size)
        assertEquals(pct(0.15), baselineStore.getBaseline(hash(doc)))

        // Subsequent 5% push is blocked against the newly established 15% baseline
        val regPut = """{"document":"$doc","percentage":0.05,"progress":"/body/p[5]"}"""
        httpClient.newCall(
            proxyRequest("/syncs/progress").put(regPut.toRequestBody("application/json".toMediaType())).build()
        ).execute().use { resp ->
            assertEquals(200, resp.code)
            assertEquals("regression", resp.header("X-Boox-KOSync-Dropped"))
        }
        assertEquals(1, dispatcher.recordedRequests.size)
    }

    @Test
    fun queuedGetFallbackBelowBaselineIsDroppedAndNotServed() {
        val doc = "fedcba9876543210fedcba9876543210"
        baselineStore.recordForwardProgress(hash(doc), pct(0.89), EpochMillis(1000L))
        queueStore.enqueueOrReplace(
            document = hash(doc),
            requestBody = """{"document":"$doc","percentage":0.40,"progress":"p40"}""",
            acceptHeader = GeneratedKosyncContract.ACCEPT_V1,
            contentType = "application/json",
            percentage = pct(0.40),
            createdAt = EpochMillis(2000L),
            initialError = "offline"
        )
        upstreamUrlOverride = null

        httpClient.newCall(proxyRequest("/syncs/progress/$doc").get().build()).execute().use { resp ->
            assertEquals("stale queued fallback below baseline must NOT be served", 502, resp.code)
        }
        assertEquals(0, queueStore.count())
    }

    // -------------------------------------------------------------------------
    // Security, Auth Boundary, Offline Queue, and Generic Counterparty Tests
    // -------------------------------------------------------------------------

    @Test
    fun listenerBindsStrictlyToLoopback127001() {
        assertEquals("127.0.0.1", proxyServer.boundHostAddress)
    }

    @Test
    fun putProgressWritesOnyxAndForwardsConfiguredCredentialsOnly() {
        val bodyJson = """
            {
              "document": "59d481d168cca6267322f150c5f6a2a3",
              "progress": "/body/DocFragment[4]/body/p[2]",
              "percentage": 0.42,
              "device": "Boox Reader (Kobalt)",
              "device_id": "ABC123"
            }
        """.trimIndent()

        val req = proxyRequest("/syncs/progress")
            .put(bodyJson.toRequestBody("application/json".toMediaType()))
            .build()

        httpClient.newCall(req).execute().use { resp ->
            assertEquals(200, resp.code)
            assertTrue(resp.body!!.string().contains(GrimmoryContract.PROGRESS_UPDATE_STATUS_VALUE))
        }

        assertEquals(1, onyxCalls.size)
        assertEquals("59d481d168cca6267322f150c5f6a2a3", onyxCalls[0].first.document.value)
        assertEquals(0.42, onyxCalls[0].first.percentage!!.value, 1e-6)
        assertFalse(onyxCalls[0].second)

        val recorded = dispatcher.lastRequestTo(GrimmoryContract.PROGRESS_PUT_PATH)
        assertEquals("PUT", recorded?.method)
        assertEquals(GrimmoryContract.ROUTE_PREFIX + GrimmoryContract.PROGRESS_PUT_PATH, recorded?.path)
        assertEquals(GrimmoryContract.FIXTURE_USERNAME, recorded?.getHeader(GrimmoryContract.HEADER_USER))
        assertEquals(GrimmoryContract.FIXTURE_STORED_MD5, recorded?.getHeader(GrimmoryContract.HEADER_KEY))
        assertEquals(0, queueStore.count())
        assertEquals(0, retryCount.get())
        assertTrue(statusRecorder.getStatus().lastForwardedSummary.contains("42%"))
        assertTrue(statusRecorder.getStatus().lastForwardedSummary.contains("Dune.epub"))
    }

    @Test
    fun localAuthAndCreateAcceptAnyCredentialsNeverCallUpstreamAndNeverLeakConfiguredUser() {
        httpClient.newCall(proxyRequest("/users/auth").get().build()).execute().use { resp ->
            assertEquals(200, resp.code)
            val body = resp.body!!.string()
            assertTrue(body.contains("\"authorized\":\"OK\""))
            assertTrue(body.contains("\"username\":\"random-reader\""))
        }

        val anonAuthReq = Request.Builder().url("http://127.0.0.1:${proxyPort()}/users/auth").get().build()
        httpClient.newCall(anonAuthReq).execute().use { resp ->
            assertEquals(200, resp.code)
            val body = resp.body!!.string()
            assertTrue(body.contains("\"authorized\":\"OK\""))
            assertFalse(body.contains(GrimmoryContract.FIXTURE_USERNAME))
        }

        val createReq = proxyRequest("/users/create")
            .post("""{"username":"whoever","password":"whatever"}""".toRequestBody("application/json".toMediaType()))
            .build()
        httpClient.newCall(createReq).execute().use { resp ->
            assertEquals(201, resp.code)
            assertTrue(resp.body!!.string().contains("\"username\":\"whoever\""))
        }

        val anonCreateReq = Request.Builder()
            .url("http://127.0.0.1:${proxyPort()}/users/create")
            .post("""{}""".toRequestBody("application/json".toMediaType()))
            .build()
        httpClient.newCall(anonCreateReq).execute().use { resp ->
            assertEquals(201, resp.code)
            assertFalse(resp.body!!.string().contains(GrimmoryContract.FIXTURE_USERNAME))
        }

        // Malformed JSON create falls back to presented x-auth-user header
        val badJsonCreate = proxyRequest("/users/create")
            .post("not-json".toRequestBody("application/json".toMediaType()))
            .build()
        httpClient.newCall(badJsonCreate).execute().use { resp ->
            assertEquals(201, resp.code)
            assertTrue(resp.body!!.string().contains("random-reader"))
        }

        upstreamUrlOverride = null
        val healthReq = Request.Builder().url("http://127.0.0.1:${proxyPort()}/healthcheck").get().build()
        httpClient.newCall(healthReq).execute().use { resp ->
            assertEquals(200, resp.code)
            assertEquals("""{"state":"OK"}""", resp.body!!.string())
        }

        assertEquals(0, dispatcher.recordedRequests.size)
    }

    @Test
    fun closedRouteSurfaceRefusesNonSyncAndAccountMutationEndpointsLocally() {
        val forbiddenRequests = listOf(
            proxyRequest("/admin/panel").get().build(),
            proxyRequest("/").get().build(),
            proxyRequest("/kosync").get().build(),
            proxyRequest("/users/me").delete().build(),
            proxyRequest("/users/password")
                .put("""{"password":"hijacked"}""".toRequestBody("application/json".toMediaType()))
                .build(),
            proxyRequest("/users/auth")
                .post("{}".toRequestBody("application/json".toMediaType()))
                .build(),
            proxyRequest("/users/../../admin/secret").get().build(),
            proxyRequest("/syncs/progress/..").get().build(),
            proxyRequest("/syncs/progress/foo/bar").get().build()
        )

        for (req in forbiddenRequests) {
            httpClient.newCall(req).execute().use { resp ->
                assertEquals("Expected 404 for ${req.method} ${req.url.encodedPath}", 404, resp.code)
            }
        }
        assertEquals(0, dispatcher.recordedRequests.size)
    }

    @Test
    fun prefixedLocalClientUrlsNormalizeToCanonicalUpstreamPaths() {
        val bodyJson = """{"document":"prefixeddoc1234567890abcdef12345","percentage":0.6,"progress":"p60"}"""
        httpClient.newCall(
            proxyRequest("/api/koreader/syncs/progress").put(bodyJson.toRequestBody("application/json".toMediaType())).build()
        ).execute().use { resp -> assertEquals(200, resp.code) }

        httpClient.newCall(proxyRequest("/api/koreader/syncs/progress/prefixeddoc1234567890abcdef12345").get().build()).execute().use { resp ->
            assertEquals(200, resp.code)
            assertTrue(resp.body!!.string().contains("0.6"))
        }

        assertEquals(GrimmoryContract.ROUTE_PREFIX + GrimmoryContract.PROGRESS_PUT_PATH, dispatcher.recordedRequests[0].path)
        assertEquals(GrimmoryContract.ROUTE_PREFIX + "/syncs/progress/prefixeddoc1234567890abcdef12345", dispatcher.recordedRequests[1].path)
    }

    @Test
    fun unconfiguredUpstreamQueuesPutAndServesQueuedGet() {
        upstreamUrlOverride = null
        val bodyJson = """{"document":"aabbccdd","percentage":0.25,"progress":"p25"}"""
        httpClient.newCall(
            proxyRequest("/syncs/progress").put(bodyJson.toRequestBody("application/json".toMediaType())).build()
        ).execute().use { resp ->
            assertEquals(200, resp.code)
            assertEquals("true", resp.header("X-Boox-KOSync-Queued"))
        }
        assertEquals(1, queueStore.count())

        httpClient.newCall(proxyRequest("/syncs/progress/aabbccdd").get().build()).execute().use { resp ->
            assertEquals(200, resp.code)
            assertEquals("true", resp.header("X-Boox-KOSync-From-Queue"))
            assertTrue(resp.body!!.string().contains("0.25"))
        }

        httpClient.newCall(proxyRequest("/syncs/progress/otherbook").get().build()).execute().use { resp ->
            assertEquals(502, resp.code)
        }
    }

    @Test
    fun upstreamAuthRejectionOnPutQueuesProgressAndAcksLocally() {
        configAuthKeyOverride = requireNotNull(KosyncAuthKey.parseHex("5f4dcc3b5aa765d61d8327deb882cf99"))

        val putReq = proxyRequest("/syncs/progress")
            .put("""{"document":"abc","percentage":0.3}""".toRequestBody("application/json".toMediaType()))
            .build()

        httpClient.newCall(putReq).execute().use { resp ->
            assertEquals(200, resp.code)
            assertEquals("true", resp.header("X-Boox-KOSync-Queued"))
        }

        assertEquals(1, onyxCalls.size)
        assertEquals(1, queueStore.count())
        assertTrue(statusRecorder.getStatus().lastError.contains("401"))
        assertTrue(statusRecorder.getStatus().lastError.contains("configured"))
    }

    @Test
    fun transientUpstream429And503OnPutQueueAndAckLocally() {
        val flakyServer = MockWebServer()
        flakyServer.enqueue(MockResponse().setResponseCode(429).setBody("Slow down"))
        flakyServer.enqueue(MockResponse().setResponseCode(503).setBody("Unavailable"))
        flakyServer.start()
        try {
            upstreamUrlOverride = BaseUrl.parseOrNull(flakyServer.url("").toString())

            httpClient.newCall(
                proxyRequest("/syncs/progress")
                    .put("""{"document":"flakydoc","percentage":0.3}""".toRequestBody("application/json".toMediaType()))
                    .build()
            ).execute().use { resp ->
                assertEquals(200, resp.code)
                assertEquals("true", resp.header("X-Boox-KOSync-Queued"))
            }
            assertTrue(statusRecorder.getStatus().lastError.contains("429"))

            httpClient.newCall(
                proxyRequest("/syncs/progress")
                    .put("""{"document":"flakydoc","percentage":0.4}""".toRequestBody("application/json".toMediaType()))
                    .build()
            ).execute().use { resp ->
                assertEquals(200, resp.code)
                assertEquals("true", resp.header("X-Boox-KOSync-Queued"))
            }
            assertTrue(statusRecorder.getStatus().lastError.contains("503"))
            assertEquals(1, queueStore.count())
        } finally {
            flakyServer.shutdown()
        }
    }

    @Test
    fun offlineUpstreamQueuesUpdateUpdatesOnyxAndServesQueuedGet() {
        val closedServer = MockWebServer().apply { start() }
        val deadUrl = BaseUrl.parseOrNull(closedServer.url(GrimmoryContract.ROUTE_PREFIX).toString())
        closedServer.shutdown()
        upstreamUrlOverride = deadUrl

        val bodyJson = """{"document":"deadbeef00112233445566778899aabb","percentage":0.67,"progress":"p67"}"""
        httpClient.newCall(
            proxyRequest("/syncs/progress").put(bodyJson.toRequestBody("application/json".toMediaType())).build()
        ).execute().use { resp ->
            assertEquals(200, resp.code)
            assertEquals("true", resp.header("X-Boox-KOSync-Queued"))
            assertTrue(resp.body!!.string().contains("deadbeef00112233445566778899aabb"))
        }

        assertEquals(1, onyxCalls.size)
        assertEquals(0.67, onyxCalls[0].first.percentage!!.value, 1e-6)
        assertEquals(1, queueStore.count())
        assertEquals(1, retryCount.get())
        assertTrue(statusRecorder.getStatus().lastError.contains("unreachable"))

        httpClient.newCall(proxyRequest("/syncs/progress/deadbeef00112233445566778899aabb").get().build()).execute().use { resp ->
            assertEquals(200, resp.code)
            assertEquals("true", resp.header("X-Boox-KOSync-From-Queue"))
            assertTrue(resp.body!!.string().contains("0.67"))
        }

        // Unqueued doc when offline returns 502
        httpClient.newCall(proxyRequest("/syncs/progress/missingdoc").get().build()).execute().use { resp ->
            assertEquals(502, resp.code)
        }
    }

    @Test
    fun getProgressPullsWithConfiguredCredentialsAndWritesOnyx() {
        dispatcher.seedProgress(
            "abcd1234",
            """{"document":"abcd1234","percentage":0.78,"progress":"p78","timestamp":1790006500}"""
        )

        httpClient.newCall(proxyRequest("/syncs/progress/abcd1234").get().build()).execute().use { resp ->
            assertEquals(200, resp.code)
            assertTrue(resp.body!!.string().contains("0.78"))
        }

        assertEquals(1, onyxCalls.size)
        assertEquals("abcd1234", onyxCalls[0].first.document.value)
        assertEquals(0.78, onyxCalls[0].first.percentage!!.value, 1e-6)
        assertTrue(onyxCalls[0].second)

        val recorded = dispatcher.lastRequestTo("/syncs/progress/abcd1234")
        assertEquals(GrimmoryContract.FIXTURE_USERNAME, recorded?.getHeader(GrimmoryContract.HEADER_USER))
        assertEquals(GrimmoryContract.FIXTURE_STORED_MD5, recorded?.getHeader(GrimmoryContract.HEADER_KEY))
    }

    @Test
    fun getProgressFallsBackToQueueWhenUpstreamRejectsConfiguredCredentials() {
        queueStore.enqueueOrReplace(
            document = hash("queuedoc"),
            requestBody = """{"document":"queuedoc","percentage":0.33,"progress":"p33"}""",
            acceptHeader = GeneratedKosyncContract.ACCEPT_V1,
            contentType = "application/json",
            percentage = pct(0.33),
            createdAt = EpochMillis(1000L),
            initialError = "offline"
        )
        configAuthKeyOverride = requireNotNull(KosyncAuthKey.parseHex("5f4dcc3b5aa765d61d8327deb882cf99"))

        httpClient.newCall(proxyRequest("/syncs/progress/queuedoc").get().build()).execute().use { resp ->
            assertEquals(200, resp.code)
            assertEquals("true", resp.header("X-Boox-KOSync-From-Queue"))
            assertTrue(resp.body!!.string().contains("0.33"))
        }
        assertTrue(statusRecorder.getStatus().lastError.contains("401"))
    }

    @Test
    fun syncDisabledUpstreamQueuesPutAndAnswersGetLocally() {
        dispatcher.syncEnabled = false

        httpClient.newCall(
            proxyRequest("/syncs/progress")
                .put("""{"document":"syncdoc","percentage":0.5}""".toRequestBody("application/json".toMediaType()))
                .build()
        ).execute().use { resp ->
            assertEquals(200, resp.code)
            assertEquals("true", resp.header("X-Boox-KOSync-Queued"))
        }
        assertEquals(1, queueStore.count())

        httpClient.newCall(proxyRequest("/syncs/progress/otherdoc").get().build()).execute().use { resp ->
            assertEquals(502, resp.code)
            assertTrue(resp.body!!.string().contains("configured credentials"))
        }
    }

    @Test
    fun unknownBookPutSurfacesUpstream404AndOnyxResultVariantsFormatSummaries() {
        dispatcher.unknownDocuments.add("ghostdoc")

        val onyxVariants = listOf(
            OnyxWriteResult.Unchanged("BookU", "/u"),
            OnyxWriteResult.SkippedLocalNewer("BookS", "/s"),
            OnyxWriteResult.NotFoundInOnyx(hash("ghostdoc")),
            OnyxWriteResult.PermissionMissing("denied"),
            OnyxWriteResult.ProviderUnavailable("offline"),
            OnyxWriteResult.Ignored("skipped")
        )
        for (variant in onyxVariants) {
            onyxResultOverride = { variant }
            httpClient.newCall(
                proxyRequest("/syncs/progress")
                    .put("""{"document":"ghostdoc","percentage":0.1}""".toRequestBody("application/json".toMediaType()))
                    .build()
            ).execute().use { resp ->
                assertEquals(404, resp.code)
            }
            assertTrue(statusRecorder.getStatus().lastError.contains("404"))
        }
        assertEquals(0, queueStore.count())
    }

    @Test
    fun handlesExpect100ContinueAndChunkedPutBody() {
        val payload = """{"document":"chunkeddoc","percentage":0.51}"""
        val chunkHex = payload.toByteArray(Charsets.UTF_8).size.toString(16)

        Socket("127.0.0.1", proxyPort()).use { sock ->
            sock.soTimeout = 5_000
            val out = sock.getOutputStream()
            val inp = sock.getInputStream()

            val headers = buildString {
                append("PUT /syncs/progress HTTP/1.1\r\n")
                append("Host: 127.0.0.1\r\n")
                append("Expect: 100-continue\r\n")
                append("Transfer-Encoding: chunked\r\n")
                append("Content-Type: application/json\r\n")
                append("Accept: application/vnd.koreader.v1+json\r\n")
                append("x-auth-user: random-reader\r\n")
                append("x-auth-key: 5d41402abc4b2a76b9719d911017c592\r\n\r\n")
            }
            out.write(headers.toByteArray(Charsets.ISO_8859_1))
            out.flush()

            val firstBuf = ByteArray(64)
            val n = inp.read(firstBuf)
            val interim = String(firstBuf, 0, n, Charsets.ISO_8859_1)
            assertTrue("Expected 100 Continue, got: $interim", interim.startsWith("HTTP/1.1 100"))

            val chunkedBody = "$chunkHex\r\n$payload\r\n0\r\n\r\n"
            out.write(chunkedBody.toByteArray(Charsets.UTF_8))
            out.flush()

            val finalResp = inp.readBytes().toString(Charsets.UTF_8)
            assertTrue("Expected 200 OK, got: $finalResp", finalResp.startsWith("HTTP/1.1 200"))
        }

        val recorded = dispatcher.lastRequestTo(GrimmoryContract.PROGRESS_PUT_PATH)
        assertEquals(payload, recorded?.body?.readUtf8())
        assertEquals(GrimmoryContract.FIXTURE_STORED_MD5, recorded?.getHeader(GrimmoryContract.HEADER_KEY))
    }

    @Test
    fun livePutDropsStaleQueuedSameDocAndPiggybackFlushesOtherQueuedBooks() {
        queueStore.enqueueOrReplace(
            document = hash("doca"),
            requestBody = """{"document":"doca","percentage":0.20}""",
            acceptHeader = GeneratedKosyncContract.ACCEPT_V1,
            contentType = "application/json",
            percentage = pct(0.20),
            createdAt = EpochMillis(1000L),
            initialError = "offline"
        )
        queueStore.enqueueOrReplace(
            document = hash("docb"),
            requestBody = """{"document":"docb","percentage":0.35}""",
            acceptHeader = GeneratedKosyncContract.ACCEPT_V1,
            contentType = "application/json",
            percentage = pct(0.35),
            createdAt = EpochMillis(2000L),
            initialError = "offline"
        )
        assertEquals(2, queueStore.count())

        httpClient.newCall(
            proxyRequest("/syncs/progress")
                .put("""{"document":"doca","percentage":0.50}""".toRequestBody("application/json".toMediaType()))
                .build()
        ).execute().use { resp -> assertEquals(200, resp.code) }

        assertEquals(0, queueStore.count())
        val puts = dispatcher.recordedRequests.filter { it.method == "PUT" }
        assertEquals(2, puts.size)
        assertEquals("""{"document":"doca","percentage":0.50}""", puts[0].body.readUtf8())
        assertEquals("""{"document":"docb","percentage":0.35}""", puts[1].body.readUtf8())
        for (put in puts) {
            assertEquals(GrimmoryContract.FIXTURE_USERNAME, put.getHeader(GrimmoryContract.HEADER_USER))
            assertEquals(GrimmoryContract.FIXTURE_STORED_MD5, put.getHeader(GrimmoryContract.HEADER_KEY))
        }
    }

    @Test
    fun worksGenericallyAgainstReferenceKosyncServerWithoutGrimmoryPrefix() {
        val refUser = "generic-user"
        val refKey = KosyncAuthKey.fromPlaintextPassword("generic-kosync-pass")
        val refServer = MockWebServer()
        val stored = mutableMapOf<String, String>()
        val refRequests = CopyOnWriteArrayList<RecordedRequest>()
        refServer.dispatcher = object : Dispatcher() {
            override fun dispatch(request: RecordedRequest): MockResponse {
                refRequests.add(request)
                if (request.getHeader("Accept") != GeneratedKosyncContract.ACCEPT_V1) {
                    return MockResponse().setResponseCode(412).setBody("""{"message":"Invalid Accept"}""")
                }
                if (request.getHeader("x-auth-user") != refUser || request.getHeader("x-auth-key") != refKey.hex) {
                    return MockResponse().setResponseCode(401).setBody("""{"code":2001,"message":"Unauthorized"}""")
                }
                return when {
                    request.method == "GET" && request.path == "/users/auth" ->
                        MockResponse().setResponseCode(200).setBody("""{"authorized":"OK"}""")
                    request.method == "PUT" && request.path == "/syncs/progress" -> {
                        val body = request.body.clone().readUtf8()
                        val doc = JSONObject(body).getString("document")
                        stored[doc] = body
                        MockResponse().setResponseCode(200).setBody("""{"document":"$doc","timestamp":1790007000}""")
                    }
                    request.method == "GET" && request.path?.startsWith("/syncs/progress/") == true -> {
                        val doc = request.path!!.removePrefix("/syncs/progress/")
                        val body = stored[doc] ?: GeneratedKosyncContract.NO_PROGRESS_BODY
                        MockResponse().setResponseCode(200).setBody(body)
                    }
                    else -> MockResponse().setResponseCode(404).setBody("""{"message":"Not Found"}""")
                }
            }
        }
        refServer.start()
        try {
            upstreamUrlOverride = BaseUrl.parseOrNull(refServer.url("").toString())
            configUsernameOverride = refUser
            configAuthKeyOverride = refKey

            httpClient.newCall(proxyRequest("/syncs/progress/0123456789abcdef0123456789abcdef").get().build()).execute().use { resp ->
                assertEquals(200, resp.code)
                assertEquals(GeneratedKosyncContract.NO_PROGRESS_BODY, resp.body!!.string())
            }
            assertEquals(0, onyxCalls.size)

            val putBody = """{"document":"0123456789abcdef0123456789abcdef","progress":"p10","percentage":0.25,"device":"KOReader"}"""
            httpClient.newCall(
                proxyRequest("/syncs/progress").put(putBody.toRequestBody("application/json".toMediaType())).build()
            ).execute().use { resp ->
                assertEquals(200, resp.code)
                assertTrue(resp.body!!.string().contains("0123456789abcdef0123456789abcdef"))
            }
            assertEquals(1, onyxCalls.size)
            assertEquals("/syncs/progress", refRequests.last().path)
            assertEquals(refUser, refRequests.last().getHeader("x-auth-user"))
            assertEquals(refKey.hex, refRequests.last().getHeader("x-auth-key"))

            val authTest = OkHttpUpstreamForwarder.verifyCredentials(
                baseUrl = upstreamUrlOverride!!.value,
                username = refUser,
                authKey = refKey,
                tailnetEnsurer = TestTailnetEnsurers.assertNeverInvokedForNonTailnet()
            )
            assertTrue(authTest is AuthTestResult.Success)
        } finally {
            refServer.shutdown()
        }
    }

    @Test
    fun metadataAndArbitraryUnknownFieldsPassThroughByteForByteOnLivePutAndSubsets() {
        val docHash = "0123456789abcdef0123456789abcdef"
        val bodies = listOf(
            // Full Kobalt/KOReader metadata (all 3 fields) + arbitrary unknown nested/array/scalar fields + '/' + UTF-8
            """{"document":"$docHash","progress":"/body/DocFragment[3]/body/p[7]/text().0","percentage":0.30,"device":"Boox Reader","device_id":"kobalt-dev","metadata":{"filename":"Folder/Café — 村上春樹.epub","title":"Kafka on the Shore","authors":"Haruki Murakami"},"x_custom":{"nested":[1,2.50,null],"flag":true},"extra_note":"opaque"}""",
            // Subset: filename only
            """{"document":"$docHash","progress":"/body/p[8]","percentage":0.35,"device":"Kobalt","device_id":"kobalt-dev","metadata":{"filename":"Dune.epub"}}""",
            // Subset: title + authors only
            """{"document":"$docHash","progress":"/body/p[9]","percentage":0.40,"device":"KOReader","device_id":"kr-dev","metadata":{"title":"Dune","authors":"Frank Herbert"}}""",
            // Subset: filename + title only + non-metadata unknown field
            """{"document":"$docHash","progress":"/body/p[10]","percentage":0.45,"device":"Kobalt","device_id":"kobalt-dev","metadata":{"filename":"Dune.epub","title":"Dune"},"vendor_v2":{"chapter":4}}"""
        )

        for (rawBody in bodies) {
            httpClient.newCall(
                proxyRequest("/syncs/progress")
                    .put(rawBody.toRequestBody("application/json; charset=utf-8".toMediaType()))
                    .build()
            ).execute().use { resp ->
                assertEquals(200, resp.code)
            }
            val recorded = dispatcher.lastRequestTo(GrimmoryContract.PROGRESS_PUT_PATH)
            assertEquals(
                "Live PUT must arrive upstream byte-for-byte identical",
                rawBody,
                recorded?.body?.clone()?.readUtf8()
            )
        }
    }

    @Test
    fun metadataAndUnknownFieldsSurviveOfflineQueueReplayAndQueuedGetFallbackByteForByte() {
        val docNoTs = "11223344556677889900aabbccddeeff"
        val bodyNoTs = """{"document":"$docNoTs","progress":"/body/p[42]/text().0","percentage":0.62,"device":"Kobalt","device_id":"boox-1","metadata":{"filename":"Sample Book.epub","title":"Sample Book","authors":"Jane Author"},"custom_meta":{"reader_rev":7,"tags":["fiction","a/b"],"exact":0.50}}"""

        val docWithTs = "ffeeddccbbaa00998877665544332211"
        val bodyWithTs = """{"z_order":"first","timestamp":1790001111,"document":"$docWithTs","progress":"/body/p[5]","percentage":0.25,"device":"KOReader","device_id":"kr-1","metadata":{"title":"Snow Crash"},"other_unknown":[true,null,"x/y"]}"""

        // 1. Upstream unreachable -> both PUTs queue durably
        val savedUpstream = upstreamUrlOverride
        val dead = MockWebServer().apply { start() }
        val deadUrl = BaseUrl.parseOrNull(dead.url("").toString())
        dead.shutdown()
        upstreamUrlOverride = deadUrl

        for (raw in listOf(bodyNoTs, bodyWithTs)) {
            httpClient.newCall(
                proxyRequest("/syncs/progress")
                    .put(raw.toRequestBody("application/json; charset=utf-8".toMediaType()))
                    .build()
            ).execute().use { resp ->
                assertEquals(200, resp.code)
                assertEquals("true", resp.header("X-Boox-KOSync-Queued"))
            }
        }
        assertEquals(2, queueStore.count())

        // 2. Queued GET fallback while offline preserves metadata & unknown fields byte-for-byte
        httpClient.newCall(proxyRequest("/syncs/progress/$docNoTs").get().build()).execute().use { resp ->
            assertEquals(200, resp.code)
            assertEquals("true", resp.header("X-Boox-KOSync-From-Queue"))
            val getBody = resp.body!!.string()
            assertEquals(
                "Queued GET fallback without timestamp must preserve all original bytes verbatim before spliced timestamp",
                bodyNoTs.removeSuffix("}") + ""","timestamp":1790007000}""",
                getBody
            )
        }
        httpClient.newCall(proxyRequest("/syncs/progress/$docWithTs").get().build()).execute().use { resp ->
            assertEquals(200, resp.code)
            assertEquals("true", resp.header("X-Boox-KOSync-From-Queue"))
            assertEquals(
                "Queued GET fallback with pre-existing timestamp must be returned 100% byte-for-byte verbatim",
                bodyWithTs,
                resp.body!!.string()
            )
        }

        // 3. Upstream comes back -> UpstreamQueueFlusher replays BOTH payloads byte-for-byte identical
        upstreamUrlOverride = savedUpstream
        val flushOutcome = UpstreamQueueFlusher(
            configProvider = configProvider,
            statusRecorder = statusRecorder,
            queueStore = queueStore,
            forwarder = forwarder,
            baselineStore = baselineStore,
            clock = { EpochMillis(1_790_000_005_000L) },
            flushLock = flushLock
        ).flushAll(skipIfBusy = false)
        assertEquals(FlushOutcome.AllFlushed(2), flushOutcome)
        assertEquals(0, queueStore.count())

        val replayedBodies = dispatcher.recordedRequests
            .filter { it.method == "PUT" }
            .map { it.body.clone().readUtf8() }
        assertEquals(listOf(bodyNoTs, bodyWithTs), replayedBodies)
    }

    @Test
    fun liveGetResponseWithMetadataAndUnknownFieldsFromCustomUpstreamPassesThroughByteForByte() {
        val customServer = MockWebServer()
        val docHash = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
        val customGetBody = """{"z_custom":"kept","document":"$docHash","progress":"/body/p[99]","percentage":0.75,"device":"OtherReader","device_id":"dev-2","timestamp":1790009000,"metadata":{"filename":"Dune.epub","title":"Dune","authors":"Frank Herbert"},"server_extra":{"rating":5,"path":"lib/dune"}}"""
        customServer.enqueue(
            MockResponse()
                .setResponseCode(200)
                .setHeader("Content-Type", "application/json; charset=utf-8")
                .setBody(customGetBody)
        )
        customServer.start()
        try {
            upstreamUrlOverride = BaseUrl.parseOrNull(customServer.url("").toString())
            httpClient.newCall(proxyRequest("/syncs/progress/$docHash").get().build()).execute().use { resp ->
                assertEquals(200, resp.code)
                assertEquals(customGetBody, resp.body!!.string())
            }
            assertEquals(pct(0.75), baselineStore.getBaseline(hash(docHash)))
        } finally {
            customServer.shutdown()
        }
    }

    @Test
    fun baselineGuardDropsRegressedMetadataPutAndForwardsEqualOrHigherMetadataPutVerbatim() {
        val docHash = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
        dispatcher.seedProgress(
            docHash,
            """{"document":"$docHash","progress":"/body/p[89]","percentage":0.89,"device":"Kobalt","device_id":"same-dev","timestamp":1790000100}"""
        )

        // 1. Pull 89% -> establishes persisted baseline
        httpClient.newCall(proxyRequest("/syncs/progress/$docHash").get().build()).execute().use { resp ->
            assertEquals(200, resp.code)
        }
        assertEquals(pct(0.89), baselineStore.getBaseline(hash(docHash)))

        // 2. Push 0% WITH metadata + unknown fields -> dropped cleanly, upstream untouched, queue empty
        val regressedWithMeta = """{"document":"$docHash","progress":"/body/p[1]","percentage":0.0,"device":"Kobalt","device_id":"same-dev","metadata":{"filename":"Book.epub","title":"Book","authors":"Author"},"extra":1}"""
        httpClient.newCall(
            proxyRequest("/syncs/progress")
                .put(regressedWithMeta.toRequestBody("application/json".toMediaType()))
                .build()
        ).execute().use { resp ->
            assertEquals(200, resp.code)
            assertEquals("regression", resp.header("X-Boox-KOSync-Dropped"))
        }
        assertEquals(0, dispatcher.recordedRequests.count { it.method == "PUT" })
        assertEquals(0, queueStore.count())

        // 3. Push equal 89% WITH metadata (e.g. user just enabled send_metadata) -> forwarded byte-for-byte!
        val equalWithMeta = """{"document":"$docHash","progress":"/body/p[89]","percentage":0.89,"device":"Kobalt","device_id":"same-dev","metadata":{"filename":"Book.epub","title":"Book","authors":"Author"},"extra":2}"""
        httpClient.newCall(
            proxyRequest("/syncs/progress")
                .put(equalWithMeta.toRequestBody("application/json".toMediaType()))
                .build()
        ).execute().use { resp ->
            assertEquals(200, resp.code)
            assertNull(resp.header("X-Boox-KOSync-Dropped"))
        }
        assertEquals(equalWithMeta, dispatcher.lastRequestTo(GrimmoryContract.PROGRESS_PUT_PATH)?.body?.clone()?.readUtf8())

        // 4. Push higher 91% WITH metadata -> forwarded byte-for-byte & advances baseline
        val higherWithMeta = """{"document":"$docHash","progress":"/body/p[91]","percentage":0.91,"device":"Kobalt","device_id":"same-dev","metadata":{"filename":"Book.epub","title":"Book","authors":"Author"},"extra":3}"""
        httpClient.newCall(
            proxyRequest("/syncs/progress")
                .put(higherWithMeta.toRequestBody("application/json".toMediaType()))
                .build()
        ).execute().use { resp ->
            assertEquals(200, resp.code)
        }
        assertEquals(higherWithMeta, dispatcher.lastRequestTo(GrimmoryContract.PROGRESS_PUT_PATH)?.body?.clone()?.readUtf8())
        assertEquals(pct(0.91), baselineStore.getBaseline(hash(docHash)))
    }

    @Test
    fun tailnetPutRaisesTunnelThenForwardsAndQueuesWithoutDroppingOnTimeoutOrMissingTailscale() {
        val tailnetBase = requireNotNull(
            BaseUrl.parseOrNull("http://reader-srv.tail9999.ts.net:${upstream.port}${GrimmoryContract.ROUTE_PREFIX}")
        )
        upstreamUrlOverride = tailnetBase
        val docHash = "cafebabe0123456789abcdef01234567"

        // 1. Tailscale NOT installed -> explicit error recorded, update durably queued (never dropped)
        tailnetEnsurerOverride = TailnetConnectionPolicy(
            tunnelRequester = object : TailscaleTunnelRequester {
                override fun currentVpnTransportState() = VpnTransportState.INACTIVE
                override fun requestConnect() = TailscaleConnectRequestResult.AppNotInstalled(
                    "Tailscale Android app (com.tailscale.ipn) is not installed"
                )
            },
            reachabilityProbe = object : EndpointReachabilityProbe {
                override fun probe(endpoint: ServerEndpoint, timeoutMs: Long) =
                    ReachabilityProbeResult.Unreachable("unused")
            },
            budget = TailnetConnectionBudget.DEFAULT,
            monotonicTimeMs = { 0L },
            sleeper = {},
            jitterSource = { 0.0 },
            singleFlightLock = ReentrantLock()
        )
        val firstPut = """{"document":"$docHash","percentage":0.30,"progress":"/body/p[30]"}"""
        httpClient.newCall(
            proxyRequest("/syncs/progress").put(firstPut.toRequestBody("application/json".toMediaType())).build()
        ).execute().use { resp ->
            assertEquals(200, resp.code)
            assertEquals("true", resp.header("X-Boox-KOSync-Queued"))
        }
        assertEquals(1, queueStore.count())
        assertEquals(1, retryCount.get())
        assertTrue(statusRecorder.getStatus().lastError.contains("com.tailscale.ipn"))
        assertEquals(0, dispatcher.recordedRequests.size)

        // 2. Tunnel cannot be raised within budget -> update stays queued for retry/backoff
        var nowTimeout = 0L
        tailnetEnsurerOverride = TailnetConnectionPolicy(
            tunnelRequester = object : TailscaleTunnelRequester {
                override fun currentVpnTransportState() = VpnTransportState.INACTIVE
                override fun requestConnect() = TailscaleConnectRequestResult.Requested
            },
            reachabilityProbe = object : EndpointReachabilityProbe {
                override fun probe(endpoint: ServerEndpoint, timeoutMs: Long): ReachabilityProbeResult {
                    nowTimeout += timeoutMs
                    return ReachabilityProbeResult.Unreachable("no route to tailnet")
                }
            },
            budget = TailnetConnectionBudget(600L, 250L, 100L, 250L, 0.0),
            monotonicTimeMs = { nowTimeout },
            sleeper = { nowTimeout += it },
            jitterSource = { 0.0 },
            singleFlightLock = ReentrantLock()
        )
        val secondPut = """{"document":"$docHash","percentage":0.45,"progress":"/body/p[45]"}"""
        httpClient.newCall(
            proxyRequest("/syncs/progress").put(secondPut.toRequestBody("application/json".toMediaType())).build()
        ).execute().use { resp ->
            assertEquals(200, resp.code)
            assertEquals("true", resp.header("X-Boox-KOSync-Queued"))
        }
        assertEquals(1, queueStore.count())
        assertEquals(2, retryCount.get())
        assertTrue(statusRecorder.getStatus().lastError.contains("no route to tailnet"))
        assertEquals(0, dispatcher.recordedRequests.size)

        // 3. Tunnel comes up on 2nd probe -> forward succeeds and clears queue
        var nowConnect = 0L
        var connectIntents = 0
        var probeCount = 0
        tailnetEnsurerOverride = TailnetConnectionPolicy(
            tunnelRequester = object : TailscaleTunnelRequester {
                override fun currentVpnTransportState() = VpnTransportState.INACTIVE
                override fun requestConnect(): TailscaleConnectRequestResult {
                    connectIntents++
                    return TailscaleConnectRequestResult.Requested
                }
            },
            reachabilityProbe = object : EndpointReachabilityProbe {
                override fun probe(endpoint: ServerEndpoint, timeoutMs: Long): ReachabilityProbeResult {
                    probeCount++
                    nowConnect += 50L
                    return if (probeCount == 1) {
                        ReachabilityProbeResult.Unreachable("handshake in progress")
                    } else {
                        ReachabilityProbeResult.Reachable
                    }
                }
            },
            budget = TailnetConnectionBudget(2_000L, 500L, 100L, 500L, 0.0),
            monotonicTimeMs = { nowConnect },
            sleeper = { nowConnect += it },
            jitterSource = { 0.0 },
            singleFlightLock = ReentrantLock()
        )
        val thirdPut = """{"document":"$docHash","percentage":0.55,"progress":"/body/p[55]"}"""
        httpClient.newCall(
            proxyRequest("/syncs/progress").put(thirdPut.toRequestBody("application/json".toMediaType())).build()
        ).execute().use { resp ->
            assertEquals(200, resp.code)
            assertNull(resp.header("X-Boox-KOSync-Queued"))
            assertTrue(resp.body!!.string().contains(GrimmoryContract.PROGRESS_UPDATE_STATUS_VALUE))
        }
        assertEquals(1, connectIntents)
        assertEquals(2, probeCount)
        assertEquals(0, queueStore.count())
        assertEquals(pct(0.55), baselineStore.getBaseline(hash(docHash)))
        assertEquals(thirdPut, dispatcher.lastRequestTo(GrimmoryContract.PROGRESS_PUT_PATH)?.body?.clone()?.readUtf8())
    }
}
