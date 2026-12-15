package com.booxkosync.bridge.proxy

import com.booxkosync.bridge.contract.GrimmoryContract
import com.booxkosync.bridge.contract.GrimmoryStubDispatcher
import com.booxkosync.bridge.data.BridgeConfig
import com.booxkosync.bridge.data.BridgeConfigProvider
import com.booxkosync.bridge.hash.PartialMd5Hasher
import com.booxkosync.bridge.kosync.GeneratedKosyncContract
import com.booxkosync.bridge.kosync.KosyncProtocol
import com.booxkosync.bridge.kosync.OkHttpUpstreamForwarder
import com.booxkosync.bridge.onyx.OnyxLibrarySink
import com.booxkosync.bridge.onyx.OnyxWriteResult
import com.booxkosync.bridge.queue.InMemorySyncStatusRecorder
import com.booxkosync.bridge.queue.InMemoryUpdateQueueStore
import com.booxkosync.bridge.queue.RetryScheduler
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import okhttp3.mockwebserver.Dispatcher
import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import okhttp3.mockwebserver.RecordedRequest
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import java.net.Socket
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicInteger

/**
 * End-to-end proxy tests against BOTH the generated Grimmory stub AND a
 * generic reference koreader-sync-server-style upstream.
 *
 * The upstream in these tests actually verifies credentials — unlike v0.1.0's
 * passive MockWebServer. Local clients intentionally present random/junk
 * credentials: the proxy must accept them locally, never forward them
 * upstream, and never leak configured upstream credentials back to local
 * callers.
 */
class KosyncProxyIntegrationTest {

    private lateinit var upstream: MockWebServer
    private lateinit var dispatcher: GrimmoryStubDispatcher
    private lateinit var proxyServer: LoopbackProxyServer
    private lateinit var queueStore: InMemoryUpdateQueueStore
    private lateinit var statusRecorder: InMemorySyncStatusRecorder
    private lateinit var onyxCalls: CopyOnWriteArrayList<Pair<KosyncProtocol.ProgressPayload, Boolean>>
    private lateinit var retryCount: AtomicInteger
    private lateinit var httpClient: OkHttpClient

    @Volatile
    private var upstreamUrlOverride: String = ""

    @Volatile
    private var configUsernameOverride: String = GrimmoryContract.FIXTURE_USERNAME

    @Volatile
    private var configAuthKeyOverride: String = GrimmoryContract.FIXTURE_STORED_MD5

    @Before
    fun setUp() {
        dispatcher = GrimmoryStubDispatcher()
        upstream = MockWebServer()
        upstream.dispatcher = dispatcher
        upstream.start()
        upstreamUrlOverride = upstream.url(GrimmoryContract.ROUTE_PREFIX).toString()
        configUsernameOverride = GrimmoryContract.FIXTURE_USERNAME
        configAuthKeyOverride = GrimmoryContract.FIXTURE_STORED_MD5

        queueStore = InMemoryUpdateQueueStore()
        statusRecorder = InMemorySyncStatusRecorder()
        onyxCalls = CopyOnWriteArrayList()
        retryCount = AtomicInteger(0)
        httpClient = OkHttpClient()

        val configProvider = object : BridgeConfigProvider {
            override fun getConfig() = BridgeConfig(
                upstreamUrl = upstreamUrlOverride,
                username = configUsernameOverride,
                authKey = configAuthKeyOverride,
                listenPort = 0,
                proxyEnabled = true,
                booxWhitelistConfirmed = true
            )
        }

        val fakeOnyx = object : OnyxLibrarySink {
            override fun applyProgress(
                payload: KosyncProtocol.ProgressPayload,
                protectNewerLocal: Boolean
            ): OnyxWriteResult {
                onyxCalls.add(payload to protectNewerLocal)
                val mapping = KosyncProtocol.mapPercentageToOnyx(payload.percentage, payload.timestampSeconds)
                    ?: return OnyxWriteResult.Ignored("zero")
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

        val engine = KosyncProxyEngine(
            configProvider = configProvider,
            statusRecorder = statusRecorder,
            onyxSink = fakeOnyx,
            queueStore = queueStore,
            forwarder = OkHttpUpstreamForwarder(configProvider),
            retryScheduler = fakeScheduler,
            clockMs = { 1790007000_000L }
        )

        proxyServer = LoopbackProxyServer(
            requestedPort = 0, // ephemeral loopback port on 127.0.0.1
            requestHandler = { engine.handle(it) }
        )
        proxyServer.start()
    }

    @After
    fun tearDown() {
        proxyServer.stop()
        runCatching { upstream.shutdown() }
    }

    private fun proxyRequest(path: String): Request.Builder {
        return Request.Builder()
            .url("http://127.0.0.1:${proxyServer.actualPort}$path")
            .header("Accept", GeneratedKosyncContract.ACCEPT_V1)
            // Junk local credentials on purpose: a random pair the user typed
            // into the reader. The proxy must accept them locally and never
            // forward them upstream.
            .header(GeneratedKosyncContract.HEADER_USER, "random-reader")
            .header(GeneratedKosyncContract.HEADER_KEY, "5d41402abc4b2a76b9719d911017c592") // md5("hello")
    }

    @Test
    fun listenerBindsStrictlyToLoopback127001() {
        // Security basis for accept-any local auth: must bind 127.0.0.1 only.
        assertEquals("127.0.0.1", proxyServer.boundHostAddress)
    }

    @Test
    fun putProgressWritesOnyxAndForwardsConfiguredCredentialsOnly() {
        val bodyJson = """
            {
              "document": "59d481d168cca6267322f150c5f6a2a3",
              "progress": "/body/DocFragment[4]/body/p[2]",
              "percentage": 0.42,
              "device": "BOOX Go 7 (Kobalt)",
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

        // Onyx sink received the exact progress
        assertEquals(1, onyxCalls.size)
        assertEquals("59d481d168cca6267322f150c5f6a2a3", onyxCalls[0].first.document)
        assertEquals(0.42, onyxCalls[0].first.percentage!!, 1e-6)
        assertFalse(onyxCalls[0].second)

        // Upstream received ONLY the configured credentials
        val recorded = dispatcher.lastRequestTo(GrimmoryContract.PROGRESS_PUT_PATH)
        assertEquals("PUT", recorded?.method)
        assertEquals(
            GrimmoryContract.ROUTE_PREFIX + GrimmoryContract.PROGRESS_PUT_PATH,
            recorded?.path
        )
        assertEquals(
            GrimmoryContract.FIXTURE_USERNAME,
            recorded?.getHeader(GrimmoryContract.HEADER_USER)
        )
        assertEquals(
            GrimmoryContract.FIXTURE_STORED_MD5,
            recorded?.getHeader(GrimmoryContract.HEADER_KEY)
        )
        assertEquals(0, queueStore.count())
        assertEquals(0, retryCount.get())
        assertTrue(statusRecorder.getStatus().lastForwardedSummary.contains("42%"))
        assertTrue(statusRecorder.getStatus().lastForwardedSummary.contains("Dune.epub"))
    }

    @Test
    fun localAuthAndCreateAcceptAnyCredentialsNeverCallUpstreamAndNeverLeakConfiguredUser() {
        // 1. GET /users/auth with random credentials succeeds locally
        val authReq = proxyRequest("/users/auth").get().build()
        httpClient.newCall(authReq).execute().use { resp ->
            assertEquals(200, resp.code)
            val body = resp.body!!.string()
            assertTrue(body.contains("\"authorized\":\"OK\""))
            assertTrue(body.contains("\"username\":\"random-reader\""))
        }

        // 2. GET /users/auth with NO credentials at all still succeeds locally
        //    and NEVER leaks the bridge's configured upstream username
        val anonAuthReq = Request.Builder()
            .url("http://127.0.0.1:${proxyServer.actualPort}/users/auth")
            .get()
            .build()
        httpClient.newCall(anonAuthReq).execute().use { resp ->
            assertEquals(200, resp.code)
            val body = resp.body!!.string()
            assertTrue(body.contains("\"authorized\":\"OK\""))
            assertFalse(
                "local auth must never leak configured upstream username: $body",
                body.contains(GrimmoryContract.FIXTURE_USERNAME)
            )
        }

        // 3. POST /users/create succeeds locally with 201 and never leaks configured user
        val createReq = proxyRequest("/users/create")
            .post("""{"username":"whoever","password":"whatever"}""".toRequestBody("application/json".toMediaType()))
            .build()
        httpClient.newCall(createReq).execute().use { resp ->
            assertEquals(201, resp.code)
            assertTrue(resp.body!!.string().contains("\"username\":\"whoever\""))
        }

        val anonCreateReq = Request.Builder()
            .url("http://127.0.0.1:${proxyServer.actualPort}/users/create")
            .post("""{}""".toRequestBody("application/json".toMediaType()))
            .build()
        httpClient.newCall(anonCreateReq).execute().use { resp ->
            assertEquals(201, resp.code)
            assertFalse(resp.body!!.string().contains(GrimmoryContract.FIXTURE_USERNAME))
        }

        // 4. GET /healthcheck answers locally even when upstream URL is unconfigured
        upstreamUrlOverride = ""
        val healthReq = Request.Builder()
            .url("http://127.0.0.1:${proxyServer.actualPort}/healthcheck")
            .get()
            .build()
        httpClient.newCall(healthReq).execute().use { resp ->
            assertEquals(200, resp.code)
            assertEquals("""{"state":"OK"}""", resp.body!!.string())
        }

        // Zero upstream calls across all local endpoints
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
        // Even if a reader was configured with http://127.0.0.1:<port>/api/koreader,
        // the proxy reconstructs canonical upstream paths instead of doubling prefixes.
        val bodyJson = """{"document":"prefixeddoc1234567890abcdef12345","percentage":0.6,"progress":"p60"}"""
        val putReq = proxyRequest("/api/koreader/syncs/progress")
            .put(bodyJson.toRequestBody("application/json".toMediaType()))
            .build()
        httpClient.newCall(putReq).execute().use { resp ->
            assertEquals(200, resp.code)
        }

        val getReq = proxyRequest("/api/koreader/syncs/progress/prefixeddoc1234567890abcdef12345")
            .get()
            .build()
        httpClient.newCall(getReq).execute().use { resp ->
            assertEquals(200, resp.code)
            assertTrue(resp.body!!.string().contains("0.6"))
        }

        assertEquals(
            GrimmoryContract.ROUTE_PREFIX + GrimmoryContract.PROGRESS_PUT_PATH,
            dispatcher.recordedRequests[0].path
        )
        assertEquals(
            GrimmoryContract.ROUTE_PREFIX + "/syncs/progress/prefixeddoc1234567890abcdef12345",
            dispatcher.recordedRequests[1].path
        )
    }

    @Test
    fun upstreamAuthRejectionOnPutQueuesProgressAndAcksLocally() {
        configAuthKeyOverride = "5f4dcc3b5aa765d61d8327deb882cf99" // md5("password")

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
    fun offlineUpstreamQueuesUpdateUpdatesOnyxAndServesQueuedGet() {
        val closedServer = MockWebServer()
        closedServer.start()
        val deadUrl = closedServer.url(GrimmoryContract.ROUTE_PREFIX).toString()
        closedServer.shutdown()
        upstreamUrlOverride = deadUrl

        val bodyJson = """{"document":"deadbeef00112233445566778899aabb","percentage":0.67,"progress":"p67"}"""
        val putReq = proxyRequest("/syncs/progress")
            .put(bodyJson.toRequestBody("application/json".toMediaType()))
            .build()

        httpClient.newCall(putReq).execute().use { resp ->
            assertEquals(200, resp.code)
            assertEquals("true", resp.header("X-Boox-KOSync-Queued"))
            val ack = resp.body!!.string()
            assertTrue(ack.contains("deadbeef00112233445566778899aabb"))
        }

        assertEquals(1, onyxCalls.size)
        assertEquals(0.67, onyxCalls[0].first.percentage!!, 1e-6)
        assertEquals(1, queueStore.count())
        assertEquals(1, retryCount.get())
        assertEquals(1, statusRecorder.getStatus().queuedCount)
        assertTrue(statusRecorder.getStatus().lastError.contains("unreachable"))

        val getReq = proxyRequest("/syncs/progress/deadbeef00112233445566778899aabb")
            .get()
            .build()

        httpClient.newCall(getReq).execute().use { resp ->
            assertEquals(200, resp.code)
            assertEquals("true", resp.header("X-Boox-KOSync-From-Queue"))
            val pulled = resp.body!!.string()
            assertTrue(pulled.contains("0.67"))
        }
    }

    @Test
    fun getProgressPullsWithConfiguredCredentialsAndWritesOnyx() {
        dispatcher.seedProgress(
            "abcd1234",
            """{"document":"abcd1234","percentage":0.78,"progress":"p78","timestamp":1790006500}"""
        )

        val getReq = proxyRequest("/syncs/progress/abcd1234").get().build()

        httpClient.newCall(getReq).execute().use { resp ->
            assertEquals(200, resp.code)
            assertTrue(resp.body!!.string().contains("0.78"))
        }

        assertEquals(1, onyxCalls.size)
        assertEquals("abcd1234", onyxCalls[0].first.document)
        assertEquals(0.78, onyxCalls[0].first.percentage!!, 1e-6)
        assertTrue(onyxCalls[0].second)

        val recorded = dispatcher.lastRequestTo("/syncs/progress/abcd1234")
        assertEquals(
            GrimmoryContract.FIXTURE_USERNAME,
            recorded?.getHeader(GrimmoryContract.HEADER_USER)
        )
        assertEquals(
            GrimmoryContract.FIXTURE_STORED_MD5,
            recorded?.getHeader(GrimmoryContract.HEADER_KEY)
        )
    }

    @Test
    fun getProgressFallsBackToQueueWhenUpstreamRejectsConfiguredCredentials() {
        queueStore.enqueueOrReplace(
            document = "queuedoc",
            requestBody = """{"document":"queuedoc","percentage":0.33,"progress":"p33"}""",
            acceptHeader = GeneratedKosyncContract.ACCEPT_V1,
            contentType = "application/json",
            percentage = 0.33,
            createdAtMs = 1000L,
            initialError = "offline"
        )
        configAuthKeyOverride = "5f4dcc3b5aa765d61d8327deb882cf99" // md5("password")

        val getReq = proxyRequest("/syncs/progress/queuedoc").get().build()
        httpClient.newCall(getReq).execute().use { resp ->
            assertEquals(200, resp.code)
            assertEquals("true", resp.header("X-Boox-KOSync-From-Queue"))
            assertTrue(resp.body!!.string().contains("0.33"))
        }
        assertTrue(statusRecorder.getStatus().lastError.contains("401"))
    }

    @Test
    fun syncDisabledUpstreamQueuesPutAndAnswersGetLocally() {
        dispatcher.syncEnabled = false

        val putReq = proxyRequest("/syncs/progress")
            .put("""{"document":"syncdoc","percentage":0.5}""".toRequestBody("application/json".toMediaType()))
            .build()
        httpClient.newCall(putReq).execute().use { resp ->
            assertEquals(200, resp.code)
            assertEquals("true", resp.header("X-Boox-KOSync-Queued"))
        }
        assertEquals(1, queueStore.count())

        val getReq = proxyRequest("/syncs/progress/otherdoc").get().build()
        httpClient.newCall(getReq).execute().use { resp ->
            assertEquals(502, resp.code)
            assertTrue(resp.body!!.string().contains("configured credentials"))
        }
    }

    @Test
    fun unknownBookPutSurfacesUpstream404() {
        dispatcher.unknownDocuments.add("ghostdoc")

        val putReq = proxyRequest("/syncs/progress")
            .put("""{"document":"ghostdoc","percentage":0.1}""".toRequestBody("application/json".toMediaType()))
            .build()
        httpClient.newCall(putReq).execute().use { resp ->
            assertEquals(404, resp.code)
        }
        assertEquals(1, onyxCalls.size)
        assertEquals(0, queueStore.count())
        assertTrue(statusRecorder.getStatus().lastError.contains("404"))
    }

    @Test
    fun handlesExpect100ContinueAndChunkedPutBody() {
        val payload = """{"document":"chunkeddoc","percentage":0.51}"""
        val chunkHex = payload.toByteArray(Charsets.UTF_8).size.toString(16)

        Socket("127.0.0.1", proxyServer.actualPort).use { sock ->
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
        assertEquals(
            GrimmoryContract.FIXTURE_STORED_MD5,
            recorded?.getHeader(GrimmoryContract.HEADER_KEY)
        )
    }

    @Test
    fun livePutDropsStaleQueuedSameDocAndPiggybackFlushesOtherQueuedBooks() {
        // Queue holds no credentials at all; stale docA (20%) must be dropped
        // before piggyback flush drains docB (35%), even if the configured
        // username changed since queueing.
        queueStore.enqueueOrReplace(
            document = "doca",
            requestBody = """{"document":"doca","percentage":0.20}""",
            acceptHeader = GeneratedKosyncContract.ACCEPT_V1,
            contentType = "application/json",
            percentage = 0.20,
            createdAtMs = 1000L,
            initialError = "offline"
        )
        queueStore.enqueueOrReplace(
            document = "docb",
            requestBody = """{"document":"docb","percentage":0.35}""",
            acceptHeader = GeneratedKosyncContract.ACCEPT_V1,
            contentType = "application/json",
            percentage = 0.35,
            createdAtMs = 2000L,
            initialError = "offline"
        )
        assertEquals(2, queueStore.count())

        val liveReq = proxyRequest("/syncs/progress")
            .put("""{"document":"doca","percentage":0.50}""".toRequestBody("application/json".toMediaType()))
            .build()

        httpClient.newCall(liveReq).execute().use { resp ->
            assertEquals(200, resp.code)
        }

        assertEquals(0, queueStore.count())
        val puts = dispatcher.recordedRequests.filter { it.method == "PUT" }
        assertEquals(2, puts.size)
        assertEquals("""{"document":"doca","percentage":0.50}""", puts[0].body.readUtf8())
        assertEquals("""{"document":"docb","percentage":0.35}""", puts[1].body.readUtf8())
        for (put in puts) {
            assertEquals(
                GrimmoryContract.FIXTURE_USERNAME,
                put.getHeader(GrimmoryContract.HEADER_USER)
            )
            assertEquals(
                GrimmoryContract.FIXTURE_STORED_MD5,
                put.getHeader(GrimmoryContract.HEADER_KEY)
            )
        }
    }

    @Test
    fun worksGenericallyAgainstReferenceKosyncServerWithoutGrimmoryPrefix() {
        // Proves the proxy is a generic KOSync proxy, not coupled to Grimmory:
        // root-path server (like sync.koreader.rocks / koreader-sync-server),
        // strict byte-exact lowercase x-auth-key, {"authorized":"OK"},
        // {"document":..., "timestamp":...} PUT ack, and 200 {} on absent doc.
        val refUser = "generic-user"
        val refKey = PartialMd5Hasher.md5Hex("generic-kosync-pass")
        val refServer = MockWebServer()
        val stored = mutableMapOf<String, String>()
        val refRequests = CopyOnWriteArrayList<RecordedRequest>()
        refServer.dispatcher = object : Dispatcher() {
            override fun dispatch(request: RecordedRequest): MockResponse {
                refRequests.add(request)
                if (request.getHeader("Accept") != GeneratedKosyncContract.ACCEPT_V1) {
                    return MockResponse().setResponseCode(412).setBody("""{"message":"Invalid Accept"}""")
                }
                if (request.getHeader("x-auth-user") != refUser || request.getHeader("x-auth-key") != refKey) {
                    return MockResponse().setResponseCode(401).setBody("""{"code":2001,"message":"Unauthorized"}""")
                }
                return when {
                    request.method == "GET" && request.path == "/users/auth" ->
                        MockResponse().setResponseCode(200).setBody("""{"authorized":"OK"}""")
                    request.method == "PUT" && request.path == "/syncs/progress" -> {
                        val body = request.body.clone().readUtf8()
                        val doc = org.json.JSONObject(body).getString("document")
                        stored[doc] = body
                        MockResponse().setResponseCode(200).setBody("""{"document":"$doc","timestamp":1790007000}""")
                    }
                    request.method == "GET" && request.path?.startsWith("/syncs/progress/") == true -> {
                        val doc = request.path!!.removePrefix("/syncs/progress/")
                        val body = stored[doc] ?: "{}"
                        MockResponse().setResponseCode(200).setBody(body)
                    }
                    else -> MockResponse().setResponseCode(404).setBody("""{"message":"Not Found"}""")
                }
            }
        }
        refServer.start()
        try {
            upstreamUrlOverride = refServer.url("").toString()
            configUsernameOverride = refUser
            configAuthKeyOverride = refKey

            // Absent book returns 200 {} verbatim without touching Onyx
            val missReq = proxyRequest("/syncs/progress/0123456789abcdef0123456789abcdef").get().build()
            httpClient.newCall(missReq).execute().use { resp ->
                assertEquals(200, resp.code)
                assertEquals("{}", resp.body!!.string())
            }
            assertEquals(0, onyxCalls.size)

            // PUT writes Onyx + forwards to root /syncs/progress with configured credentials
            val putBody = """{"document":"0123456789abcdef0123456789abcdef","progress":"p10","percentage":0.25,"device":"KOReader"}"""
            val putReq = proxyRequest("/syncs/progress")
                .put(putBody.toRequestBody("application/json".toMediaType()))
                .build()
            httpClient.newCall(putReq).execute().use { resp ->
                assertEquals(200, resp.code)
                assertTrue(resp.body!!.string().contains("0123456789abcdef0123456789abcdef"))
            }
            assertEquals(1, onyxCalls.size)
            assertEquals("/syncs/progress", refRequests.last().path)
            assertEquals(refUser, refRequests.last().getHeader("x-auth-user"))
            assertEquals(refKey, refRequests.last().getHeader("x-auth-key"))

            // Verify Test button works against reference server too
            val authTest = OkHttpUpstreamForwarder.verifyCredentials(
                baseUrl = upstreamUrlOverride,
                username = refUser,
                authKey = refKey
            )
            assertTrue(authTest is com.booxkosync.bridge.kosync.AuthTestResult.Success)
        } finally {
            refServer.shutdown()
        }
    }
}
