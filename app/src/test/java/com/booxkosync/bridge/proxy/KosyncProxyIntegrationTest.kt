package com.booxkosync.bridge.proxy

import com.booxkosync.bridge.data.BridgeConfig
import com.booxkosync.bridge.data.BridgeConfigProvider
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
import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import java.net.Socket
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicInteger

class KosyncProxyIntegrationTest {

    private lateinit var upstream: MockWebServer
    private lateinit var proxyServer: LoopbackProxyServer
    private lateinit var queueStore: InMemoryUpdateQueueStore
    private lateinit var statusRecorder: InMemorySyncStatusRecorder
    private lateinit var onyxCalls: CopyOnWriteArrayList<Pair<KosyncProtocol.ProgressPayload, Boolean>>
    private lateinit var retryCount: AtomicInteger
    private lateinit var httpClient: OkHttpClient

    @Volatile
    private var upstreamUrlOverride: String = ""

    @Before
    fun setUp() {
        upstream = MockWebServer()
        upstream.start()
        upstreamUrlOverride = upstream.url("/api/koreader").toString()

        queueStore = InMemoryUpdateQueueStore()
        statusRecorder = InMemorySyncStatusRecorder()
        onyxCalls = CopyOnWriteArrayList()
        retryCount = AtomicInteger(0)
        httpClient = OkHttpClient()

        val configProvider = object : BridgeConfigProvider {
            override fun getConfig() = BridgeConfig(
                upstreamUrl = upstreamUrlOverride,
                username = "cfguser",
                authKey = "00000000000000000000000000000000",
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
            forwarder = OkHttpUpstreamForwarder(),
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

    @Test
    fun putProgressWritesOnyxAndForwardsHeadersUnchanged() {
        upstream.enqueue(
            MockResponse()
                .setResponseCode(200)
                .setHeader("Content-Type", "application/json")
                .setBody("""{"document":"59d481d168cca6267322f150c5f6a2a3","timestamp":1790007000}""")
        )

        val bodyJson = """
            {
              "document": "59d481d168cca6267322f150c5f6a2a3",
              "progress": "/body/DocFragment[4]/body/p[2]",
              "percentage": 0.42,
              "device": "BOOX Go 7 (Kobalt)",
              "device_id": "ABC123"
            }
        """.trimIndent()

        val req = Request.Builder()
            .url("http://127.0.0.1:${proxyServer.actualPort}/syncs/progress")
            .header("Accept", "application/vnd.koreader.v1+json")
            .header("x-auth-user", "reader-user")
            .header("x-auth-key", "5ebe2294ecd0e0f08eab7690d2a6ee69")
            .put(bodyJson.toRequestBody("application/json".toMediaType()))
            .build()

        httpClient.newCall(req).execute().use { resp ->
            assertEquals(200, resp.code)
            assertTrue(resp.body!!.string().contains("59d481d168cca6267322f150c5f6a2a3"))
        }

        // Verify Onyx sink received the exact progress
        assertEquals(1, onyxCalls.size)
        assertEquals("59d481d168cca6267322f150c5f6a2a3", onyxCalls[0].first.document)
        assertEquals(0.42, onyxCalls[0].first.percentage!!, 1e-6)
        assertFalse(onyxCalls[0].second) // PUT does not suppress local overwrite

        // Verify upstream received headers verbatim
        val recorded = upstream.takeRequest()
        assertEquals("PUT", recorded.method)
        assertEquals("/api/koreader/syncs/progress", recorded.path)
        assertEquals("reader-user", recorded.getHeader("x-auth-user"))
        assertEquals("5ebe2294ecd0e0f08eab7690d2a6ee69", recorded.getHeader("x-auth-key"))
        assertEquals("application/vnd.koreader.v1+json", recorded.getHeader("Accept"))
        assertEquals(0, queueStore.count())
        assertEquals(0, retryCount.get())
        assertTrue(statusRecorder.getStatus().lastForwardedSummary.contains("42%"))
        assertTrue(statusRecorder.getStatus().lastForwardedSummary.contains("Dune.epub"))
    }

    @Test
    fun offlineUpstreamQueuesUpdateUpdatesOnyxAndServesQueuedGet() {
        // Point upstream at an unreachable closed port
        val closedServer = MockWebServer()
        closedServer.start()
        val deadUrl = closedServer.url("/api/koreader").toString()
        closedServer.shutdown()
        upstreamUrlOverride = deadUrl

        val bodyJson = """{"document":"deadbeef00112233445566778899aabb","percentage":0.67,"progress":"p67"}"""
        val putReq = Request.Builder()
            .url("http://127.0.0.1:${proxyServer.actualPort}/syncs/progress")
            .header("Accept", "application/vnd.koreader.v1+json")
            .header("x-auth-user", "reader-user")
            .header("x-auth-key", "5ebe2294ecd0e0f08eab7690d2a6ee69")
            .put(bodyJson.toRequestBody("application/json".toMediaType()))
            .build()

        httpClient.newCall(putReq).execute().use { resp ->
            assertEquals(200, resp.code)
            assertEquals("true", resp.header("X-Boox-KOSync-Queued"))
            val ack = resp.body!!.string()
            assertTrue(ack.contains("deadbeef00112233445566778899aabb"))
        }

        // Onyx STILL updated locally despite upstream being offline
        assertEquals(1, onyxCalls.size)
        assertEquals(0.67, onyxCalls[0].first.percentage!!, 1e-6)

        // Update queued durably and WorkManager retry scheduled
        assertEquals(1, queueStore.count())
        assertEquals(1, retryCount.get())
        assertEquals(1, statusRecorder.getStatus().queuedCount)
        assertTrue(statusRecorder.getStatus().lastError.contains("unreachable"))

        // Offline GET for the same document returns locally queued progress
        val getReq = Request.Builder()
            .url("http://127.0.0.1:${proxyServer.actualPort}/syncs/progress/deadbeef00112233445566778899aabb")
            .header("Accept", "application/vnd.koreader.v1+json")
            .header("x-auth-user", "reader-user")
            .header("x-auth-key", "5ebe2294ecd0e0f08eab7690d2a6ee69")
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
    fun getProgressWritesPulledProgressToOnyxWithLocalProtection() {
        upstream.enqueue(
            MockResponse()
                .setResponseCode(200)
                .setHeader("Content-Type", "application/json")
                .setBody("""{"document":"abcd1234","percentage":0.78,"progress":"p78","timestamp":1790006500}""")
        )

        val getReq = Request.Builder()
            .url("http://127.0.0.1:${proxyServer.actualPort}/syncs/progress/abcd1234")
            .header("Accept", "application/vnd.koreader.v1+json")
            .header("x-auth-user", "reader-user")
            .header("x-auth-key", "5ebe2294ecd0e0f08eab7690d2a6ee69")
            .get()
            .build()

        httpClient.newCall(getReq).execute().use { resp ->
            assertEquals(200, resp.code)
            assertTrue(resp.body!!.string().contains("0.78"))
        }

        assertEquals(1, onyxCalls.size)
        assertEquals("abcd1234", onyxCalls[0].first.document)
        assertEquals(0.78, onyxCalls[0].first.percentage!!, 1e-6)
        assertTrue(onyxCalls[0].second) // protectNewerLocal = true on GET pull
    }

    @Test
    fun unauthorized401OnPutIsPropagatedVerbatimAndNotQueued() {
        upstream.enqueue(
            MockResponse()
                .setResponseCode(401)
                .setHeader("Content-Type", "application/json")
                .setBody("""{"message":"Unauthorized"}""")
        )

        val putReq = Request.Builder()
            .url("http://127.0.0.1:${proxyServer.actualPort}/syncs/progress")
            .header("Accept", "application/vnd.koreader.v1+json")
            .header("x-auth-user", "reader-user")
            .header("x-auth-key", "wrongkey")
            .put("""{"document":"abc","percentage":0.3}""".toRequestBody("application/json".toMediaType()))
            .build()

        httpClient.newCall(putReq).execute().use { resp ->
            assertEquals(401, resp.code)
            assertTrue(resp.body!!.string().contains("Unauthorized"))
        }

        assertEquals(0, queueStore.count())
        assertEquals(0, retryCount.get())
        assertTrue(statusRecorder.getStatus().lastError.contains("401"))
    }

    @Test
    fun handlesExpect100ContinueAndChunkedPutBody() {
        upstream.enqueue(
            MockResponse()
                .setResponseCode(200)
                .setHeader("Content-Type", "application/json")
                .setBody("""{"document":"chunkeddoc","timestamp":1790007000}""")
        )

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
                append("x-auth-user: reader-user\r\n")
                append("x-auth-key: 5ebe2294ecd0e0f08eab7690d2a6ee69\r\n\r\n")
            }
            out.write(headers.toByteArray(Charsets.ISO_8859_1))
            out.flush()

            // Read "HTTP/1.1 100 Continue\r\n\r\n"
            val firstBuf = ByteArray(64)
            val n = inp.read(firstBuf)
            val interim = String(firstBuf, 0, n, Charsets.ISO_8859_1)
            assertTrue("Expected 100 Continue, got: $interim", interim.startsWith("HTTP/1.1 100"))

            val chunkedBody = "$chunkHex\r\n$payload\r\n0\r\n\r\n"
            out.write(chunkedBody.toByteArray(Charsets.UTF_8))
            out.flush()

            val finalResp = inp.readBytes().toString(Charsets.UTF_8)
            assertTrue("Expected 200 OK, got: $finalResp", finalResp.startsWith("HTTP/1.1 200"))
            assertTrue(finalResp.contains("chunkeddoc"))
        }

        val recorded = upstream.takeRequest()
        assertEquals(payload, recorded.body.readUtf8())
    }

    @Test
    fun livePutDropsStaleQueuedSameDocAndPiggybackFlushesOtherQueuedBooks() {
        // Seed queue with stale progress for docA (20%) and pending offline progress for docB (35%)
        queueStore.enqueueOrReplace(
            document = "doca",
            requestPath = "/syncs/progress",
            requestBody = """{"document":"doca","percentage":0.20}""",
            authUser = "reader-user",
            authKey = "5ebe2294ecd0e0f08eab7690d2a6ee69",
            acceptHeader = "application/vnd.koreader.v1+json",
            contentType = "application/json",
            percentage = 0.20,
            createdAtMs = 1000L,
            initialError = "offline"
        )
        queueStore.enqueueOrReplace(
            document = "docb",
            requestPath = "/syncs/progress",
            requestBody = """{"document":"docb","percentage":0.35}""",
            authUser = "reader-user",
            authKey = "5ebe2294ecd0e0f08eab7690d2a6ee69",
            acceptHeader = "application/vnd.koreader.v1+json",
            contentType = "application/json",
            percentage = 0.35,
            createdAtMs = 2000L,
            initialError = "offline"
        )
        assertEquals(2, queueStore.count())

        // Upstream accepts live PUT for docA (50%), then piggyback flush for docB (35%)
        upstream.enqueue(MockResponse().setResponseCode(200).setBody("""{"document":"doca","timestamp":3}"""))
        upstream.enqueue(MockResponse().setResponseCode(200).setBody("""{"document":"docb","timestamp":4}"""))

        val liveReq = Request.Builder()
            .url("http://127.0.0.1:${proxyServer.actualPort}/syncs/progress")
            .header("Accept", "application/vnd.koreader.v1+json")
            .header("x-auth-user", "reader-user")
            .header("x-auth-key", "5ebe2294ecd0e0f08eab7690d2a6ee69")
            .put("""{"document":"doca","percentage":0.50}""".toRequestBody("application/json".toMediaType()))
            .build()

        httpClient.newCall(liveReq).execute().use { resp ->
            assertEquals(200, resp.code)
        }

        // Queue completely drained; only 2 upstream requests sent (docA 50% and docB 35%, NOT stale docA 20%)
        assertEquals(0, queueStore.count())
        assertEquals(2, upstream.requestCount)
        assertEquals("""{"document":"doca","percentage":0.50}""", upstream.takeRequest().body.readUtf8())
        assertEquals("""{"document":"docb","percentage":0.35}""", upstream.takeRequest().body.readUtf8())
    }

    @Test
    fun getUsersAuthForwardsHeadersUnchanged() {
        upstream.enqueue(
            MockResponse()
                .setResponseCode(200)
                .setHeader("Content-Type", "application/json")
                .setBody("""{"authorized":"OK"}""")
        )

        val authReq = Request.Builder()
            .url("http://127.0.0.1:${proxyServer.actualPort}/users/auth")
            .header("Accept", "application/vnd.koreader.v1+json")
            .header("x-auth-user", "reader-user")
            .header("x-auth-key", "5ebe2294ecd0e0f08eab7690d2a6ee69")
            .get()
            .build()

        httpClient.newCall(authReq).execute().use { resp ->
            assertEquals(200, resp.code)
            assertEquals("""{"authorized":"OK"}""", resp.body!!.string())
        }

        val recorded = upstream.takeRequest()
        assertEquals("GET", recorded.method)
        assertEquals("/api/koreader/users/auth", recorded.path)
        assertEquals("reader-user", recorded.getHeader("x-auth-user"))
        assertEquals("5ebe2294ecd0e0f08eab7690d2a6ee69", recorded.getHeader("x-auth-key"))
        assertEquals("application/vnd.koreader.v1+json", recorded.getHeader("Accept"))
    }
}
