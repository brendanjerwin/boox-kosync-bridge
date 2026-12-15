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
    fun verifyCredentialsAcceptsReferenceAndUsernameShapesAndReportsGenericDiagnostics() {
        val secretKey = "0123456789abcdef0123456789abcdef"

        server.enqueue(MockResponse().setResponseCode(200).setBody("""{"authorized":"OK"}"""))
        val refResult = OkHttpUpstreamForwarder.verifyCredentials(server.url("").toString(), "alice", secretKey)
        assertTrue(refResult is AuthTestResult.Success)
        assertNull((refResult as AuthTestResult.Success).normalizedBaseUrl)
        assertEquals(1, server.requestCount)

        server.enqueue(MockResponse().setResponseCode(200).setBody("""{"username":"alice"}"""))
        val usernameResult = OkHttpUpstreamForwarder.verifyCredentials(server.url("").toString(), "alice", secretKey)
        assertTrue(usernameResult is AuthTestResult.Success)
        assertEquals(2, server.requestCount)

        // Direct 401 -> strictly 1 request, explicit generic diagnostic, zero key leakage, zero brand names
        server.enqueue(MockResponse().setResponseCode(401).setBody("""{"message":"Unauthorized"}"""))
        val badResult = OkHttpUpstreamForwarder.verifyCredentials(server.url("").toString(), "alice", secretKey)
        assertTrue(badResult is AuthTestResult.Failure)
        val msg = (badResult as AuthTestResult.Failure).message
        assertEquals(3, server.requestCount)
        assertTrue(msg.contains("401"))
        assertTrue(msg.contains("alice"))
        assertTrue(msg.contains("/users/auth"))
        assertTrue(msg.contains("Unauthorized"))
        assertFalse("key must never appear in error message", msg.contains(secretKey))
        assertNoBrandHints(msg)

        server.enqueue(MockResponse().setResponseCode(401).setBody(""))
        val emptyBodyResult = OkHttpUpstreamForwarder.verifyCredentials(server.url("").toString(), "alice", secretKey)
        assertEquals(4, server.requestCount)
        val emptyMsg = (emptyBodyResult as AuthTestResult.Failure).message
        assertTrue(emptyMsg.contains("(empty)"))
        assertNoBrandHints(emptyMsg)

        server.enqueue(MockResponse().setResponseCode(404).setBody("Not Found"))
        val notFoundResult = OkHttpUpstreamForwarder.verifyCredentials(server.url("").toString(), "alice", secretKey)
        assertEquals(5, server.requestCount)
        val notFoundMsg = (notFoundResult as AuthTestResult.Failure).message
        assertTrue(notFoundMsg.contains("404"))
        assertTrue(notFoundMsg.contains("/users/auth"))
        assertTrue(notFoundMsg.contains("Not Found"))
        assertNoBrandHints(notFoundMsg)

        // HTML 200 on /users/auth -> strictly 1 request, explicit generic HTML diagnostic
        server.enqueue(
            MockResponse()
                .setResponseCode(200)
                .setHeader("Content-Type", "text/html")
                .setBody("<!doctype html><html><head><title>Nginx</title></head></html>")
        )
        val htmlResult = OkHttpUpstreamForwarder.verifyCredentials(server.url("").toString(), "alice", secretKey)
        assertEquals(6, server.requestCount)
        assertTrue(htmlResult is AuthTestResult.Failure)
        val htmlMsg = (htmlResult as AuthTestResult.Failure).message
        assertTrue(htmlMsg.contains("HTML instead of KOSync JSON"))
        assertTrue(htmlMsg.contains("/users/auth"))
        assertNoBrandHints(htmlMsg)
    }

    @Test
    fun verifyCredentialsIsStrictlyGenericForUnknownServersWithZeroDiscoveryProbes() {
        val secretKey = "0123456789abcdef0123456789abcdef"
        val recorded = java.util.concurrent.CopyOnWriteArrayList<okhttp3.mockwebserver.RecordedRequest>()
        server.dispatcher = object : okhttp3.mockwebserver.Dispatcher() {
            override fun dispatch(request: okhttp3.mockwebserver.RecordedRequest): MockResponse {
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

        // 1. Bare root hits only GET /users/auth (no root "/" discovery probe, no URL rewrite)
        val rootRes = OkHttpUpstreamForwarder.verifyCredentials(server.url("").toString(), "alice", secretKey)
        assertTrue(rootRes is AuthTestResult.Failure)
        assertNull((rootRes as AuthTestResult.Failure).normalizedBaseUrl)
        assertEquals(listOf("/users/auth"), recorded.map { it.path })
        assertTrue(rootRes.message.contains("404"))
        assertTrue(rootRes.message.contains("/users/auth"))
        assertNoBrandHints(rootRes.message)

        // 2. Arbitrary wrong path /api/kosync hits only GET /api/kosync/users/auth
        recorded.clear()
        val wrongPathRes = OkHttpUpstreamForwarder.verifyCredentials(server.url("/api/kosync").toString(), "alice", secretKey)
        assertTrue(wrongPathRes is AuthTestResult.Failure)
        assertNull((wrongPathRes as AuthTestResult.Failure).normalizedBaseUrl)
        assertEquals(listOf("/api/kosync/users/auth"), recorded.map { it.path })
        assertTrue(wrongPathRes.message.contains("401"))
        assertTrue(wrongPathRes.message.contains("/api/kosync/users/auth"))
        assertNoBrandHints(wrongPathRes.message)

        // 3. Correct custom path /my-sync succeeds in 1 request with no rewrite
        recorded.clear()
        val okRes = OkHttpUpstreamForwarder.verifyCredentials(server.url("/my-sync").toString(), "alice", secretKey)
        assertTrue(okRes is AuthTestResult.Success)
        assertNull((okRes as AuthTestResult.Success).normalizedBaseUrl)
        assertEquals(listOf("/my-sync/users/auth"), recorded.map { it.path })

        // 4. Pasted protocol endpoint /my-sync/users/auth strips only /users/auth in 1 request
        recorded.clear()
        val pastedRes = OkHttpUpstreamForwarder.verifyCredentials(server.url("/my-sync/users/auth").toString(), "alice", secretKey)
        assertTrue(pastedRes is AuthTestResult.Success)
        assertEquals(server.url("/my-sync").toString().trimEnd('/'), (pastedRes as AuthTestResult.Success).normalizedBaseUrl)
        assertEquals(listOf("/my-sync/users/auth"), recorded.map { it.path })
    }

    @Test
    fun verifyCredentialsNeverProbesOrRewritesBrandedHtmlServers() {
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
        assertTrue("expected Failure with zero brand rewriting, got $result", result is AuthTestResult.Failure)
        val failure = result as AuthTestResult.Failure
        assertNull("must not rewrite base URL", failure.normalizedBaseUrl)
        assertEquals(listOf("/users/auth"), recorded.map { it.path })
        assertTrue(failure.message.contains("HTML instead of KOSync JSON"))
        assertTrue(failure.message.contains("/users/auth"))
        assertNoBrandHints(failure.message.substringBefore("Response:"))
    }

    private fun assertNoBrandHints(message: String) {
        val lower = message.lowercase()
        assertFalse("diagnostic must not coach Grimmory brand: $message", lower.contains("grimmory"))
        assertFalse("diagnostic must not coach BookOrbit brand: $message", lower.contains("bookorbit"))
        assertFalse("diagnostic must not coach /api/koreader: $message", lower.contains("/api/koreader"))
    }
}
