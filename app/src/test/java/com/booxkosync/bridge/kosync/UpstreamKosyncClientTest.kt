package com.booxkosync.bridge.kosync

import com.booxkosync.bridge.data.BridgeConfig
import com.booxkosync.bridge.data.BridgeConfigProvider
import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test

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

    private fun configProvider(
        path: String = "/api/koreader",
        username: String = "reader1",
        authKey: String = "5ebe2294ecd0e0f08eab7690d2a6ee69"
    ): BridgeConfigProvider = object : BridgeConfigProvider {
        override fun getConfig() = BridgeConfig(
            upstreamUrl = server.url(path).toString(),
            username = username,
            authKey = authKey,
            listenPort = 8080,
            proxyEnabled = true,
            booxWhitelistConfirmed = true
        )
    }

    @Test
    fun forwardsConfiguredCredentialsAndTypedAcceptHeader() {
        server.enqueue(
            MockResponse()
                .setResponseCode(200)
                .setHeader("Content-Type", "application/json")
                .setBody("""{"document":"deadbeef","timestamp":1790006348}""")
        )

        val forwarder = OkHttpUpstreamForwarder(configProvider())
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

        val recorded = server.takeRequest()
        assertEquals("PUT", recorded.method)
        assertEquals("/api/koreader/syncs/progress", recorded.path)
        assertEquals("reader1", recorded.getHeader(GeneratedKosyncContract.HEADER_USER))
        assertEquals("5ebe2294ecd0e0f08eab7690d2a6ee69", recorded.getHeader(GeneratedKosyncContract.HEADER_KEY))
        assertEquals(GeneratedKosyncContract.ACCEPT_V1, recorded.getHeader("Accept"))
        assertEquals("""{"document":"deadbeef","percentage":0.5}""", recorded.body.readUtf8())
    }

    @Test
    fun omitsAuthHeadersWhenConfiguredCredentialsAreIncomplete() {
        server.enqueue(MockResponse().setResponseCode(401).setBody("{}"))

        val forwarder = OkHttpUpstreamForwarder(configProvider(username = "reader1", authKey = ""))
        val outcome = forwarder.forward(
            UpstreamRequest(
                method = "GET",
                pathAndQuery = GeneratedKosyncContract.AUTH_PATH
            )
        )

        assertTrue(outcome is UpstreamOutcome.HttpResponse)
        val recorded = server.takeRequest()
        assertNull(recorded.getHeader(GeneratedKosyncContract.HEADER_USER))
        assertNull(recorded.getHeader(GeneratedKosyncContract.HEADER_KEY))
        assertEquals(GeneratedKosyncContract.ACCEPT_V1, recorded.getHeader("Accept"))
    }

    @Test
    fun readsLatestConfigCredentialsDynamicallyOnEachForward() {
        var currentUser = "user-one"
        var currentKey = "11111111111111111111111111111111"
        val provider = object : BridgeConfigProvider {
            override fun getConfig() = BridgeConfig(
                upstreamUrl = server.url("").toString(),
                username = currentUser,
                authKey = currentKey,
                listenPort = 8080,
                proxyEnabled = true,
                booxWhitelistConfirmed = true
            )
        }
        val forwarder = OkHttpUpstreamForwarder(provider)

        server.enqueue(MockResponse().setResponseCode(200).setBody("{}"))
        forwarder.forward(UpstreamRequest(method = "GET", pathAndQuery = "/syncs/progress/doc1"))
        val req1 = server.takeRequest()
        assertEquals("user-one", req1.getHeader(GeneratedKosyncContract.HEADER_USER))
        assertEquals("11111111111111111111111111111111", req1.getHeader(GeneratedKosyncContract.HEADER_KEY))

        currentUser = "user-two"
        currentKey = "22222222222222222222222222222222"
        server.enqueue(MockResponse().setResponseCode(200).setBody("{}"))
        forwarder.forward(UpstreamRequest(method = "GET", pathAndQuery = "/syncs/progress/doc1"))
        val req2 = server.takeRequest()
        assertEquals("user-two", req2.getHeader(GeneratedKosyncContract.HEADER_USER))
        assertEquals("22222222222222222222222222222222", req2.getHeader(GeneratedKosyncContract.HEADER_KEY))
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
            authKey = "5ebe2294ecd0e0f08eab7690d2a6ee69"
        )

        assertTrue(result is AuthTestResult.Failure)
        assertTrue((result as AuthTestResult.Failure).message.contains("302"))
        assertEquals(1, server.requestCount)
    }

    @Test
    fun verifyCredentialsAcceptsReferenceAndGrimmoryResponsesAndDiagnoses401() {
        val secretKey = "0123456789abcdef0123456789abcdef"

        server.enqueue(MockResponse().setResponseCode(200).setBody("""{"authorized":"OK"}"""))
        val refResult = OkHttpUpstreamForwarder.verifyCredentials(server.url("").toString(), "alice", secretKey)
        assertTrue(refResult is AuthTestResult.Success)
        assertEquals(1, server.requestCount) // Generic KOSync server: zero discovery overhead

        server.enqueue(MockResponse().setResponseCode(200).setBody("""{"username":"alice"}"""))
        val grimmoryResult = OkHttpUpstreamForwarder.verifyCredentials(server.url("").toString(), "alice", secretKey)
        assertTrue(grimmoryResult is AuthTestResult.Success)

        // Direct 401 + non-matching root HTML (404) -> reports 401 diagnostics without leaking key
        server.enqueue(MockResponse().setResponseCode(401).setBody("""{"message":"Unauthorized"}"""))
        server.enqueue(MockResponse().setResponseCode(404).setBody("Not Found"))
        val badResult = OkHttpUpstreamForwarder.verifyCredentials(server.url("").toString(), "alice", secretKey)
        assertTrue(badResult is AuthTestResult.Failure)
        val msg = (badResult as AuthTestResult.Failure).message
        assertTrue(msg.contains("401"))
        assertTrue(msg.contains("alice"))
        assertTrue(msg.contains("/users/auth"))
        assertTrue(msg.contains("Unauthorized"))
        assertFalse("key must never appear in error message", msg.contains(secretKey))

        server.enqueue(MockResponse().setResponseCode(401).setBody(""))
        server.enqueue(MockResponse().setResponseCode(404).setBody(""))
        val emptyBodyResult = OkHttpUpstreamForwarder.verifyCredentials(server.url("").toString(), "alice", secretKey)
        assertTrue((emptyBodyResult as AuthTestResult.Failure).message.contains("(empty)"))

        server.enqueue(MockResponse().setResponseCode(404).setBody("Not Found"))
        server.enqueue(MockResponse().setResponseCode(404).setBody("Not Found"))
        val notFoundResult = OkHttpUpstreamForwarder.verifyCredentials(server.url("").toString(), "alice", secretKey)
        assertTrue((notFoundResult as AuthTestResult.Failure).message.contains(GeneratedKosyncContract.ROUTE_PREFIX))

        // Unknown web server returning HTML 200 on /users/auth gives an explicit HTML diagnostic
        server.enqueue(
            MockResponse()
                .setResponseCode(200)
                .setHeader("Content-Type", "text/html")
                .setBody("<!doctype html><html><head><title>Nginx</title></head></html>")
        )
        server.enqueue(
            MockResponse()
                .setResponseCode(200)
                .setHeader("Content-Type", "text/html")
                .setBody("<!doctype html><html><head><title>Nginx</title></head></html>")
        )
        val htmlResult = OkHttpUpstreamForwarder.verifyCredentials(server.url("").toString(), "alice", secretKey)
        assertTrue(htmlResult is AuthTestResult.Failure)
        assertTrue((htmlResult as AuthTestResult.Failure).message.contains("HTML instead of KOSync JSON"))
    }

    @Test
    fun verifyCredentialsDiscoversBookOrbitEndpointAndNeverSendsCredsOnDiscoveryProbe() {
        val secretKey = "0123456789abcdef0123456789abcdef"
        val recorded = java.util.concurrent.CopyOnWriteArrayList<okhttp3.mockwebserver.RecordedRequest>()
        server.dispatcher = object : okhttp3.mockwebserver.Dispatcher() {
            override fun dispatch(request: okhttp3.mockwebserver.RecordedRequest): MockResponse {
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

        val result = OkHttpUpstreamForwarder.verifyCredentials(server.url("").toString(), "alice", secretKey)
        assertTrue("expected Success, got $result", result is AuthTestResult.Success)
        val resolved = (result as AuthTestResult.Success).resolvedBaseUrl
        assertTrue("expected BookOrbit prefix, got $resolved", resolved?.endsWith("/api/v1/koreader") == true)

        val rootProbe = recorded.first { it.path == "/" }
        assertNull("discovery probe MUST NOT send x-auth-user", rootProbe.getHeader(GeneratedKosyncContract.HEADER_USER))
        assertNull("discovery probe MUST NOT send x-auth-key", rootProbe.getHeader(GeneratedKosyncContract.HEADER_KEY))
    }
}
