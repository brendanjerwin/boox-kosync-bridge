package com.booxkosync.bridge.kosync

import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test

class UpstreamKosyncClientTest {

    private lateinit var server: MockWebServer
    private lateinit var forwarder: OkHttpUpstreamForwarder

    @Before
    fun setUp() {
        server = MockWebServer()
        server.start()
        forwarder = OkHttpUpstreamForwarder()
    }

    @After
    fun tearDown() {
        server.shutdown()
    }

    @Test
    fun forwardsAuthHeadersAndAcceptUnchanged() {
        server.enqueue(
            MockResponse()
                .setResponseCode(200)
                .setHeader("Content-Type", "application/json")
                .setBody("""{"document":"deadbeef","timestamp":1790006348}""")
        )

        val body = """{"document":"deadbeef","percentage":0.5}""".toByteArray()
        val outcome = forwarder.forward(
            baseUrl = server.url("/api/koreader").toString(),
            request = UpstreamRequest(
                method = "PUT",
                pathAndQuery = "/syncs/progress",
                headers = mapOf(
                    "x-auth-user" to "reader1",
                    "x-auth-key" to "5ebe2294ecd0e0f08eab7690d2a6ee69",
                    "Accept" to "application/vnd.koreader.v1+json",
                    "Content-Type" to "application/json"
                ),
                body = body
            )
        )

        assertTrue(outcome is UpstreamOutcome.HttpResponse)
        val response = outcome as UpstreamOutcome.HttpResponse
        assertEquals(200, response.statusCode)

        val recorded = server.takeRequest()
        assertEquals("PUT", recorded.method)
        assertEquals("/api/koreader/syncs/progress", recorded.path)
        assertEquals("reader1", recorded.getHeader("x-auth-user"))
        assertEquals("5ebe2294ecd0e0f08eab7690d2a6ee69", recorded.getHeader("x-auth-key"))
        assertEquals("application/vnd.koreader.v1+json", recorded.getHeader("Accept"))
        assertEquals("""{"document":"deadbeef","percentage":0.5}""", recorded.body.readUtf8())
    }

    @Test
    fun doesNotFollowRedirectsToPreventCredentialLeakage() {
        server.enqueue(
            MockResponse()
                .setResponseCode(302)
                .setHeader("Location", "https://attacker.invalid/steal")
        )

        val result = forwarder.verifyCredentials(
            baseUrl = server.url("").toString(),
            username = "reader1",
            authKey = "5ebe2294ecd0e0f08eab7690d2a6ee69"
        )

        assertTrue(result is AuthTestResult.Failure)
        assertTrue((result as AuthTestResult.Failure).message.contains("302"))
        assertEquals(1, server.requestCount)
    }

    @Test
    fun verifyCredentialsAcceptsReferenceAndGrimmoryResponses() {
        server.enqueue(MockResponse().setResponseCode(200).setBody("""{"authorized":"OK"}"""))
        val refResult = forwarder.verifyCredentials(server.url("").toString(), "alice", "0123456789abcdef0123456789abcdef")
        assertTrue(refResult is AuthTestResult.Success)

        server.enqueue(MockResponse().setResponseCode(200).setBody("""{"username":"alice"}"""))
        val grimmoryResult = forwarder.verifyCredentials(server.url("").toString(), "alice", "0123456789abcdef0123456789abcdef")
        assertTrue(grimmoryResult is AuthTestResult.Success)

        server.enqueue(MockResponse().setResponseCode(401).setBody("""{"message":"Unauthorized"}"""))
        val badResult = forwarder.verifyCredentials(server.url("").toString(), "alice", "0123456789abcdef0123456789abcdef")
        assertTrue(badResult is AuthTestResult.Failure)
    }
}
