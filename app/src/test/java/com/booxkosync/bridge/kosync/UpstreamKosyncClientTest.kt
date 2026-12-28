package com.booxkosync.bridge.kosync

import com.booxkosync.bridge.data.BridgeConfig
import com.booxkosync.bridge.data.BridgeConfigProvider
import com.booxkosync.bridge.domain.BaseUrl
import com.booxkosync.bridge.domain.EndpointReachabilityProbe
import com.booxkosync.bridge.domain.KosyncAuthKey
import com.booxkosync.bridge.domain.ListenPort
import com.booxkosync.bridge.domain.ReachabilityProbeResult
import com.booxkosync.bridge.domain.ServerEndpoint
import com.booxkosync.bridge.domain.TailnetConnectionBudget
import com.booxkosync.bridge.domain.TailnetConnectionPolicy
import com.booxkosync.bridge.domain.TailscaleConnectRequestResult
import com.booxkosync.bridge.domain.TailscaleTunnelRequester
import com.booxkosync.bridge.domain.VpnTransportState
import com.booxkosync.bridge.tailnet.TestTailnetEnsurers
import okhttp3.Dns
import okhttp3.mockwebserver.Dispatcher
import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import okhttp3.mockwebserver.RecordedRequest
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotEquals
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import java.net.InetAddress
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.locks.ReentrantLock

class UpstreamKosyncClientTest {

    private lateinit var server: MockWebServer

    @Before
    fun setUp() {
        server = MockWebServer()
        server.start()
    }

    @After
    fun tearDown() {
        server.shutdown()
    }

    private fun key(hex: String): KosyncAuthKey = requireNotNull(KosyncAuthKey.parseHex(hex))
    private val nonTailnetEnsurer = TestTailnetEnsurers.assertNeverInvokedForNonTailnet()

    private fun configProvider(
        path: String? = "/api/koreader",
        username: String = "reader1",
        authKey: KosyncAuthKey? = key("5ebe2294ecd0e0f08eab7690d2a6ee69")
    ): BridgeConfigProvider = object : BridgeConfigProvider {
        override fun getConfig() = BridgeConfig(
            upstreamUrl = path?.let { BaseUrl.parseOrNull(server.url(it).toString()) },
            username = username,
            authKey = authKey,
            listenPort = ListenPort.DEFAULT,
            proxyEnabled = true,
            booxWhitelistConfirmed = true
        )
    }

    @Test
    fun forwardsConfiguredCredentialsTypedAcceptAndStripsHopByHopHeaders() {
        server.enqueue(
            MockResponse()
                .setResponseCode(200)
                .setHeader("Content-Type", "application/json")
                .setHeader("Connection", "keep-alive")
                .setHeader("X-Custom-Echo", "kept")
                .setBody("""{"document":"deadbeef","timestamp":1790006348}""")
        )

        OkHttpUpstreamForwarder(configProvider(), nonTailnetEnsurer).use { forwarder ->
            val body = """{"document":"deadbeef","percentage":0.5}""".toByteArray()
            val outcome = forwarder.forward(
                UpstreamRequest(
                    method = "PUT",
                    pathAndQuery = GeneratedKosyncContract.PROGRESS_PUT_PATH,
                    accept = GeneratedKosyncContract.ACCEPT_V1,
                    contentType = "application/json",
                    body = body
                )
            )

            assertTrue(outcome is UpstreamOutcome.HttpResponse)
            val response = outcome as UpstreamOutcome.HttpResponse
            assertEquals(200, response.statusCode)
            assertTrue(response.headers.any { it.first.equals("X-Custom-Echo", ignoreCase = true) && it.second == "kept" })
            assertFalse(response.headers.any { it.first.equals("Connection", ignoreCase = true) })
            assertFalse(response.headers.any { it.first.equals("Content-Length", ignoreCase = true) })

            val recorded = server.takeRequest()
            assertEquals("PUT", recorded.method)
            assertEquals("/api/koreader/syncs/progress", recorded.path)
            assertEquals("reader1", recorded.getHeader(GeneratedKosyncContract.HEADER_USER))
            assertEquals("5ebe2294ecd0e0f08eab7690d2a6ee69", recorded.getHeader(GeneratedKosyncContract.HEADER_KEY))
            assertEquals(GeneratedKosyncContract.ACCEPT_V1, recorded.getHeader("Accept"))
            assertEquals("""{"document":"deadbeef","percentage":0.5}""", recorded.body.readUtf8())
        }
    }

    @Test
    fun returnsNetworkErrorWhenUpstreamUrlIsUnconfigured() {
        OkHttpUpstreamForwarder(configProvider(path = null), nonTailnetEnsurer).use { forwarder ->
            val outcome = forwarder.forward(
                UpstreamRequest(
                    method = "GET",
                    pathAndQuery = GeneratedKosyncContract.AUTH_PATH,
                    accept = KosyncProtocol.ACCEPT_V1
                )
            )
            assertTrue(outcome is UpstreamOutcome.NetworkError)
            assertTrue((outcome as UpstreamOutcome.NetworkError).message.contains("not configured"))
        }
    }

    @Test
    fun omitsAuthHeadersWhenConfiguredCredentialsAreIncomplete() {
        server.enqueue(MockResponse().setResponseCode(401).setBody("{}"))

        OkHttpUpstreamForwarder(configProvider(username = "reader1", authKey = null), nonTailnetEnsurer).use { forwarder ->
            val outcome = forwarder.forward(
                UpstreamRequest(
                    method = "GET",
                    pathAndQuery = GeneratedKosyncContract.AUTH_PATH,
                    accept = KosyncProtocol.ACCEPT_V1
                )
            )
            assertTrue(outcome is UpstreamOutcome.HttpResponse)
            val recorded = server.takeRequest()
            assertNull(recorded.getHeader(GeneratedKosyncContract.HEADER_USER))
            assertNull(recorded.getHeader(GeneratedKosyncContract.HEADER_KEY))
            assertEquals(GeneratedKosyncContract.ACCEPT_V1, recorded.getHeader("Accept"))
        }
    }

    @Test
    fun readsLatestConfigCredentialsDynamicallyOnEachForward() {
        var currentUser = "user-one"
        var currentKey = key("11111111111111111111111111111111")
        val provider = object : BridgeConfigProvider {
            override fun getConfig() = BridgeConfig(
                upstreamUrl = BaseUrl.parseOrNull(server.url("").toString()),
                username = currentUser,
                authKey = currentKey,
                listenPort = ListenPort.DEFAULT,
                proxyEnabled = true,
                booxWhitelistConfirmed = true
            )
        }
        OkHttpUpstreamForwarder(provider, nonTailnetEnsurer).use { forwarder ->
            server.enqueue(MockResponse().setResponseCode(200).setBody("{}"))
            forwarder.forward(UpstreamRequest(method = "GET", pathAndQuery = "/syncs/progress/doc1", accept = KosyncProtocol.ACCEPT_V1))
            val req1 = server.takeRequest()
            assertEquals("user-one", req1.getHeader(GeneratedKosyncContract.HEADER_USER))
            assertEquals("11111111111111111111111111111111", req1.getHeader(GeneratedKosyncContract.HEADER_KEY))

            currentUser = "user-two"
            currentKey = key("22222222222222222222222222222222")
            server.enqueue(MockResponse().setResponseCode(200).setBody("{}"))
            forwarder.forward(UpstreamRequest(method = "GET", pathAndQuery = "/syncs/progress/doc1", accept = KosyncProtocol.ACCEPT_V1))
            val req2 = server.takeRequest()
            assertEquals("user-two", req2.getHeader(GeneratedKosyncContract.HEADER_USER))
            assertEquals("22222222222222222222222222222222", req2.getHeader(GeneratedKosyncContract.HEADER_KEY))
        }
    }

    @Test
    fun supportsPostPatchAndDeleteWithAndWithoutBody() {
        OkHttpUpstreamForwarder(configProvider(path = ""), nonTailnetEnsurer).use { forwarder ->
            server.enqueue(MockResponse().setResponseCode(200).setBody("{}"))
            forwarder.forward(UpstreamRequest("POST", "/users/create", KosyncProtocol.ACCEPT_V1, body = "{}".toByteArray()))
            assertEquals("POST", server.takeRequest().method)

            server.enqueue(MockResponse().setResponseCode(200).setBody("{}"))
            forwarder.forward(UpstreamRequest("DELETE", "/syncs/progress/a", KosyncProtocol.ACCEPT_V1, body = null))
            val delEmpty = server.takeRequest()
            assertEquals("DELETE", delEmpty.method)
            assertEquals(0L, delEmpty.bodySize)

            server.enqueue(MockResponse().setResponseCode(200).setBody("{}"))
            forwarder.forward(UpstreamRequest("DELETE", "/syncs/progress/a", KosyncProtocol.ACCEPT_V1, body = "{}".toByteArray()))
            val delBody = server.takeRequest()
            assertEquals("DELETE", delBody.method)
            assertEquals("{}", delBody.body.readUtf8())
        }
    }

    @Test
    fun doesNotFollowRedirectsToPreventCredentialLeakage() {
        server.enqueue(
            MockResponse()
                .setResponseCode(302)
                .setHeader("Location", "https://attacker.invalid/steal")
        )

        val result = OkHttpUpstreamForwarder.verifyCredentials(
            baseUrl = server.url("").toString(),
            username = "reader1",
            authKey = key("5ebe2294ecd0e0f08eab7690d2a6ee69"),
            tailnetEnsurer = nonTailnetEnsurer
        )

        assertTrue(result is AuthTestResult.Failure)
        assertTrue((result as AuthTestResult.Failure).message.contains("302"))
        assertEquals(1, server.requestCount)
    }

    @Test
    fun verifyCredentialsValidatesInputsAndCoversFullFailureMatrix() {
        val secretHex = "0123456789abcdef0123456789abcdef"
        val secretKey = key(secretHex)

        // Input validation before hitting network
        assertTrue(OkHttpUpstreamForwarder.verifyCredentials("", "alice", secretKey, nonTailnetEnsurer) is AuthTestResult.Failure)
        assertTrue(OkHttpUpstreamForwarder.verifyCredentials("ftp://bad.host", "alice", secretKey, nonTailnetEnsurer) is AuthTestResult.Failure)
        assertTrue(OkHttpUpstreamForwarder.verifyCredentials(server.url("").toString(), "  ", secretKey, nonTailnetEnsurer) is AuthTestResult.Failure)
        assertTrue(OkHttpUpstreamForwarder.verifyCredentials(server.url("").toString(), "alice", null, nonTailnetEnsurer) is AuthTestResult.Failure)
        assertEquals(0, server.requestCount)

        // 200 reference & username shapes
        server.enqueue(MockResponse().setResponseCode(200).setBody("""{"authorized":"OK"}"""))
        val refResult = OkHttpUpstreamForwarder.verifyCredentials(server.url("").toString(), "alice", secretKey, nonTailnetEnsurer)
        assertTrue(refResult is AuthTestResult.Success)
        assertNull((refResult as AuthTestResult.Success).normalizedBaseUrl)
        assertEquals(1, server.requestCount)

        server.enqueue(MockResponse().setResponseCode(200).setBody("""{"username":"alice"}"""))
        assertTrue(OkHttpUpstreamForwarder.verifyCredentials(server.url("").toString(), "alice", secretKey, nonTailnetEnsurer) is AuthTestResult.Success)
        assertEquals(2, server.requestCount)

        // 401 with body & empty body
        server.enqueue(MockResponse().setResponseCode(401).setBody("""{"message":"Unauthorized"}"""))
        val msg401 = (OkHttpUpstreamForwarder.verifyCredentials(server.url("").toString(), "alice", secretKey, nonTailnetEnsurer) as AuthTestResult.Failure).message
        assertTrue(msg401.contains("401") && msg401.contains("alice") && msg401.contains("/users/auth") && msg401.contains("Unauthorized"))
        assertFalse("key must never appear in error message", msg401.contains(secretHex))
        assertNoBrandHints(msg401)

        server.enqueue(MockResponse().setResponseCode(401).setBody(""))
        assertTrue((OkHttpUpstreamForwarder.verifyCredentials(server.url("").toString(), "alice", secretKey, nonTailnetEnsurer) as AuthTestResult.Failure).message.contains("(empty)"))

        // 403 Forbidden
        server.enqueue(MockResponse().setResponseCode(403).setBody("disabled"))
        val msg403 = (OkHttpUpstreamForwarder.verifyCredentials(server.url("").toString(), "alice", secretKey, nonTailnetEnsurer) as AuthTestResult.Failure).message
        assertTrue(msg403.contains("403") && msg403.contains("disabled"))
        assertNoBrandHints(msg403)

        // 404 Not Found
        server.enqueue(MockResponse().setResponseCode(404).setBody("Not Found"))
        val msg404 = (OkHttpUpstreamForwarder.verifyCredentials(server.url("").toString(), "alice", secretKey, nonTailnetEnsurer) as AuthTestResult.Failure).message
        assertTrue(msg404.contains("404") && msg404.contains("/users/auth") && msg404.contains("Not Found"))
        assertNoBrandHints(msg404)

        // 412 Precondition Failed
        server.enqueue(MockResponse().setResponseCode(412).setBody("Bad Accept"))
        val msg412 = (OkHttpUpstreamForwarder.verifyCredentials(server.url("").toString(), "alice", secretKey, nonTailnetEnsurer) as AuthTestResult.Failure).message
        assertTrue(msg412.contains("412") && msg412.contains("Accept"))
        assertNoBrandHints(msg412)

        // 500 Internal Server Error
        server.enqueue(MockResponse().setResponseCode(500).setBody("boom"))
        val msg500 = (OkHttpUpstreamForwarder.verifyCredentials(server.url("").toString(), "alice", secretKey, nonTailnetEnsurer) as AuthTestResult.Failure).message
        assertTrue(msg500.contains("500") && msg500.contains("boom"))

        // Unexpected 200 JSON shape
        server.enqueue(MockResponse().setResponseCode(200).setBody("""{"status":"weird"}"""))
        val msg200 = (OkHttpUpstreamForwarder.verifyCredentials(server.url("").toString(), "alice", secretKey, nonTailnetEnsurer) as AuthTestResult.Failure).message
        assertTrue(msg200.contains("Unexpected HTTP 200") && msg200.contains("weird"))

        // HTML 200
        server.enqueue(
            MockResponse()
                .setResponseCode(200)
                .setHeader("Content-Type", "text/html")
                .setBody("<!doctype html><html><head><title>Nginx</title></head></html>")
        )
        val htmlMsg = (OkHttpUpstreamForwarder.verifyCredentials(server.url("").toString(), "alice", secretKey, nonTailnetEnsurer) as AuthTestResult.Failure).message
        assertTrue(htmlMsg.contains("HTML instead of KOSync JSON") && htmlMsg.contains("/users/auth"))
        assertNoBrandHints(htmlMsg)

        // Network error (closed server)
        val deadServer = MockWebServer().apply { start() }
        val deadUrl = deadServer.url("").toString()
        deadServer.shutdown()
        val netErr = OkHttpUpstreamForwarder.verifyCredentials(deadUrl, "alice", secretKey, nonTailnetEnsurer) as AuthTestResult.Failure
        assertTrue(netErr.message.contains("Network error on GET"))
    }

    @Test
    fun verifyCredentialsIsStrictlyGenericForUnknownServersWithZeroDiscoveryProbes() {
        val secretKey = key("0123456789abcdef0123456789abcdef")
        val recorded = CopyOnWriteArrayList<RecordedRequest>()
        server.dispatcher = object : Dispatcher() {
            override fun dispatch(request: RecordedRequest): MockResponse {
                recorded.add(request)
                return when (request.path) {
                    "/" -> MockResponse()
                        .setResponseCode(200)
                        .setHeader("Content-Type", "text/html")
                        .setBody("<!doctype html><html><head><title>CustomEbookVault</title></head></html>")
                    "/api/kosync/users/auth" -> MockResponse()
                        .setResponseCode(401)
                        .setBody("""{"error":"Unauthorized","path":"/api/kosync/users/auth"}""")
                    "/my-sync/users/auth" -> MockResponse()
                        .setResponseCode(200)
                        .setBody("""{"authorized":"OK"}""")
                    else -> MockResponse().setResponseCode(404).setBody("Unknown route ${request.path}")
                }
            }
        }

        val rootRes = OkHttpUpstreamForwarder.verifyCredentials(server.url("").toString(), "alice", secretKey, nonTailnetEnsurer) as AuthTestResult.Failure
        assertNull(rootRes.normalizedBaseUrl)
        assertEquals(listOf("/users/auth"), recorded.map { it.path })
        assertNoBrandHints(rootRes.message)

        recorded.clear()
        val wrongPathRes = OkHttpUpstreamForwarder.verifyCredentials(server.url("/api/kosync").toString(), "alice", secretKey, nonTailnetEnsurer) as AuthTestResult.Failure
        assertNull(wrongPathRes.normalizedBaseUrl)
        assertEquals(listOf("/api/kosync/users/auth"), recorded.map { it.path })
        assertNoBrandHints(wrongPathRes.message)

        recorded.clear()
        val okRes = OkHttpUpstreamForwarder.verifyCredentials(server.url("/my-sync").toString(), "alice", secretKey, nonTailnetEnsurer) as AuthTestResult.Success
        assertNull(okRes.normalizedBaseUrl)
        assertEquals(listOf("/my-sync/users/auth"), recorded.map { it.path })

        recorded.clear()
        val pastedRes = OkHttpUpstreamForwarder.verifyCredentials(server.url("/my-sync/users/auth").toString(), "alice", secretKey, nonTailnetEnsurer) as AuthTestResult.Success
        assertEquals(server.url("/my-sync").toString().trimEnd('/'), pastedRes.normalizedBaseUrl!!.value)
        assertEquals(listOf("/my-sync/users/auth"), recorded.map { it.path })
    }

    @Test
    fun verifyCredentialsNeverProbesOrRewritesBrandedHtmlServers() {
        val secretKey = key("0123456789abcdef0123456789abcdef")
        val recorded = CopyOnWriteArrayList<RecordedRequest>()
        server.dispatcher = object : Dispatcher() {
            override fun dispatch(request: RecordedRequest): MockResponse {
                recorded.add(request)
                return when (request.path) {
                    "/", "/users/auth" -> MockResponse()
                        .setResponseCode(200)
                        .setHeader("Content-Type", "text/html")
                        .setBody("<!doctype html><html><head><title>BookOrbit</title></head></html>")
                    "/api/v1/koreader/users/auth" -> MockResponse()
                        .setResponseCode(200)
                        .setBody("""{"username":"alice"}""")
                    else -> MockResponse().setResponseCode(404)
                }
            }
        }

        val failure = OkHttpUpstreamForwarder.verifyCredentials(server.url("").toString(), "alice", secretKey, nonTailnetEnsurer) as AuthTestResult.Failure
        assertNull(failure.normalizedBaseUrl)
        assertEquals(listOf("/users/auth"), recorded.map { it.path })
        assertTrue(failure.message.contains("HTML instead of KOSync JSON"))
        assertNoBrandHints(failure.message.substringBefore("Response:"))
    }

    @Test
    fun upstreamRequestAndResponseUseContentBasedByteArrayEquality() {
        val req1 = UpstreamRequest("PUT", "/syncs/progress", KosyncProtocol.ACCEPT_V1, "application/json", "abc".toByteArray())
        val req2 = UpstreamRequest("PUT", "/syncs/progress", KosyncProtocol.ACCEPT_V1, "application/json", "abc".toByteArray())
        val req3 = UpstreamRequest("PUT", "/syncs/progress", KosyncProtocol.ACCEPT_V1, "application/json", "xyz".toByteArray())
        assertEquals(req1, req2)
        assertEquals(req1.hashCode(), req2.hashCode())
        assertNotEquals(req1, req3)

        val resp1 = UpstreamOutcome.HttpResponse(200, "OK", "application/json", emptyList(), "ok".toByteArray())
        val resp2 = UpstreamOutcome.HttpResponse(200, "OK", "application/json", emptyList(), "ok".toByteArray())
        val resp3 = UpstreamOutcome.HttpResponse(200, "OK", "application/json", emptyList(), "no".toByteArray())
        assertEquals(resp1, resp2)
        assertEquals(resp1.hashCode(), resp2.hashCode())
        assertNotEquals(resp1, resp3)
    }

    @Test
    fun tailnetUpstreamRaisesTunnelBeforeForwardingAndFailsExplicitlyWhenTailscaleMissing() {
        val secretKey = key("5ebe2294ecd0e0f08eab7690d2a6ee69")
        val tailnetUrl = "http://books.tail1234.ts.net:${server.port}/sync"
        val loopbackDns = object : Dns {
            override fun lookup(hostname: String): List<InetAddress> =
                listOf(InetAddress.getByName("127.0.0.1"))
        }
        val testClient = OkHttpUpstreamForwarder.defaultClient().newBuilder().dns(loopbackDns).build()

        try {
            // 1. Missing Tailscale app -> explicit failure without touching server
            val missingPolicy = TailnetConnectionPolicy(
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
            val missingAuth = OkHttpUpstreamForwarder.verifyCredentials(
                baseUrl = tailnetUrl,
                username = "reader1",
                authKey = secretKey,
                tailnetEnsurer = missingPolicy,
                client = testClient
            )
            assertTrue(missingAuth is AuthTestResult.Failure)
            assertTrue((missingAuth as AuthTestResult.Failure).message.contains("com.tailscale.ipn"))
            assertEquals(0, server.requestCount)

            // 2. Tailscale connects on 2nd probe -> verifyCredentials succeeds against MockWebServer
            var now = 0L
            var intentCalls = 0
            var probes = 0
            val raisingPolicy = TailnetConnectionPolicy(
                tunnelRequester = object : TailscaleTunnelRequester {
                    override fun currentVpnTransportState() = VpnTransportState.INACTIVE
                    override fun requestConnect(): TailscaleConnectRequestResult {
                        intentCalls++
                        return TailscaleConnectRequestResult.Requested
                    }
                },
                reachabilityProbe = object : EndpointReachabilityProbe {
                    override fun probe(endpoint: ServerEndpoint, timeoutMs: Long): ReachabilityProbeResult {
                        assertEquals(ServerEndpoint("books.tail1234.ts.net", server.port), endpoint)
                        probes++
                        now += 100L
                        return if (probes == 1) {
                            ReachabilityProbeResult.Unreachable("bringing up tunnel")
                        } else {
                            ReachabilityProbeResult.Reachable
                        }
                    }
                },
                budget = TailnetConnectionBudget(2_000L, 500L, 100L, 500L, 0.0),
                monotonicTimeMs = { now },
                sleeper = { now += it },
                jitterSource = { 0.0 },
                singleFlightLock = ReentrantLock()
            )
            server.enqueue(MockResponse().setResponseCode(200).setBody("""{"authorized":"OK"}"""))
            val okAuth = OkHttpUpstreamForwarder.verifyCredentials(
                baseUrl = tailnetUrl,
                username = "reader1",
                authKey = secretKey,
                tailnetEnsurer = raisingPolicy,
                client = testClient
            )
            assertTrue("expected Success after Tailscale connect, got $okAuth", okAuth is AuthTestResult.Success)
            assertEquals(1, intentCalls)
            assertEquals(2, probes)
            assertEquals(1, server.requestCount)
        } finally {
            OkHttpUpstreamForwarder.shutdownClient(testClient)
        }
    }

    private fun assertNoBrandHints(message: String) {
        val lower = message.lowercase()
        assertFalse("diagnostic must not coach Grimmory brand: $message", lower.contains("grimmory"))
        assertFalse("diagnostic must not coach BookOrbit brand: $message", lower.contains("bookorbit"))
        assertFalse("diagnostic must not coach /api/koreader: $message", lower.contains("/api/koreader"))
    }
}
