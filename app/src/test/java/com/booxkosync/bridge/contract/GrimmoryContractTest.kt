package com.booxkosync.bridge.contract

import com.booxkosync.bridge.data.BridgeConfig
import com.booxkosync.bridge.data.BridgeConfigProvider
import com.booxkosync.bridge.hash.PartialMd5Hasher
import com.booxkosync.bridge.kosync.AuthTestResult
import com.booxkosync.bridge.kosync.GeneratedKosyncContract
import com.booxkosync.bridge.kosync.OkHttpUpstreamForwarder
import com.booxkosync.bridge.kosync.UpstreamOutcome
import com.booxkosync.bridge.kosync.UpstreamRequest
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import okhttp3.mockwebserver.MockWebServer
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test

/**
 * Contract tests against the GENERATED Grimmory stub (see
 * tools/generate_contract.py and POSTMORTEM.md). The stub's behaviour is
 * extracted from Grimmory's real source, and production wire constants are
 * generated from Grimmory, KOReader, reference koreader-sync-server, and
 * Kobalt, so these tests verify the app against real counterparty contracts —
 * not against the app's own assumptions.
 */
class GrimmoryContractTest {

    private lateinit var server: MockWebServer
    private lateinit var dispatcher: GrimmoryStubDispatcher

    @Before
    fun setUp() {
        dispatcher = GrimmoryStubDispatcher()
        server = MockWebServer()
        server.dispatcher = dispatcher
        server.start()
    }

    @After
    fun tearDown() {
        server.shutdown()
    }

    private fun baseUrl(): String = server.url(GrimmoryContract.ROUTE_PREFIX).toString()

    @Test
    fun appMd5DerivationMatchesGrimmoryKnownAnswersIncludingUtf8() {
        // The generator computed these vectors with Python hashlib from the
        // derivation rule extracted from Grimmory's Md5Util (MD5 over UTF-8,
        // lowercase hex), including non-ASCII UTF-8 characters.
        assertTrue(
            "expected at least one non-ASCII UTF-8 KAT vector",
            GrimmoryContract.MD5_KNOWN_ANSWERS.any { (input, _) -> input.any { it.code > 127 } }
        )
        for ((input, expected) in GrimmoryContract.MD5_KNOWN_ANSWERS) {
            assertEquals(
                "md5Hex mismatch for input of length ${input.length}",
                expected,
                PartialMd5Hasher.md5Hex(input)
            )
        }
        assertEquals(
            GrimmoryContract.FIXTURE_STORED_MD5,
            PartialMd5Hasher.md5Hex(GrimmoryContract.FIXTURE_PASSWORD)
        )
    }

    @Test
    fun verifyCredentialsSucceedsAgainstGeneratedStub() {
        val result = OkHttpUpstreamForwarder.verifyCredentials(
            baseUrl = baseUrl(),
            username = GrimmoryContract.FIXTURE_USERNAME,
            authKey = GrimmoryContract.FIXTURE_STORED_MD5
        )
        assertTrue("expected Success, got $result", result is AuthTestResult.Success)

        val recorded = dispatcher.lastRequestTo(GrimmoryContract.AUTH_PATH)
        assertEquals(
            GrimmoryContract.ROUTE_PREFIX + GrimmoryContract.AUTH_PATH,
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
        assertEquals(
            GeneratedKosyncContract.ACCEPT_V1,
            recorded?.getHeader("Accept")
        )
    }

    @Test
    fun verifyCredentialsWithWrongPasswordFailsLikeTheRealServerWithoutLeakingKey() {
        val wrongKey = PartialMd5Hasher.md5Hex("not the fixture password")
        val result = OkHttpUpstreamForwarder.verifyCredentials(
            baseUrl = baseUrl(),
            username = GrimmoryContract.FIXTURE_USERNAME,
            authKey = wrongKey
        )
        assertTrue("expected Failure, got $result", result is AuthTestResult.Failure)
        val message = (result as AuthTestResult.Failure).message
        assertTrue("failure must name the 401: $message", message.contains("401"))
        assertTrue("failure must name the URL hit: $message", message.contains(GrimmoryContract.AUTH_PATH))
        assertTrue("failure must name the user sent: $message", message.contains(GrimmoryContract.FIXTURE_USERNAME))
        assertFalse("failure must NEVER include the auth key: $message", message.contains(wrongKey))
    }

    @Test
    fun verifyCredentialsWithUnknownUserFails() {
        val result = OkHttpUpstreamForwarder.verifyCredentials(
            baseUrl = baseUrl(),
            username = "no-such-user",
            authKey = GrimmoryContract.FIXTURE_STORED_MD5
        )
        assertTrue("expected Failure, got $result", result is AuthTestResult.Failure)
    }

    @Test
    fun verifyCredentialsWithPlaintextPasswordFails() {
        val result = OkHttpUpstreamForwarder.verifyCredentials(
            baseUrl = baseUrl(),
            username = GrimmoryContract.FIXTURE_USERNAME,
            authKey = GrimmoryContract.FIXTURE_PASSWORD
        )
        assertTrue("expected Failure, got $result", result is AuthTestResult.Failure)
    }

    @Test
    fun forwardAndVerifyCredentialsProduceIdenticalAuthWireHeaders() {
        // Both forward() and verifyCredentials() execute through the exact same
        // private transport builder; verify their auth + Accept headers match
        // identically against the generated stub.
        val configProvider = object : BridgeConfigProvider {
            override fun getConfig() = BridgeConfig(
                upstreamUrl = baseUrl(),
                username = GrimmoryContract.FIXTURE_USERNAME,
                authKey = GrimmoryContract.FIXTURE_STORED_MD5,
                listenPort = 0,
                proxyEnabled = true,
                booxWhitelistConfirmed = true
            )
        }
        val forwarder = OkHttpUpstreamForwarder(configProvider)
        val fwdOutcome = forwarder.forward(
            UpstreamRequest(
                method = "GET",
                pathAndQuery = GeneratedKosyncContract.AUTH_PATH
            )
        )
        assertTrue(fwdOutcome is UpstreamOutcome.HttpResponse)
        assertEquals(200, (fwdOutcome as UpstreamOutcome.HttpResponse).statusCode)

        val testResult = OkHttpUpstreamForwarder.verifyCredentials(
            baseUrl = baseUrl(),
            username = GrimmoryContract.FIXTURE_USERNAME,
            authKey = GrimmoryContract.FIXTURE_STORED_MD5
        )
        assertTrue(testResult is AuthTestResult.Success)

        assertEquals(2, dispatcher.recordedRequests.size)
        val fwdReq = dispatcher.recordedRequests[0]
        val testReq = dispatcher.recordedRequests[1]
        assertEquals(fwdReq.path, testReq.path)
        assertEquals(
            fwdReq.getHeader(GrimmoryContract.HEADER_USER),
            testReq.getHeader(GrimmoryContract.HEADER_USER)
        )
        assertEquals(
            fwdReq.getHeader(GrimmoryContract.HEADER_KEY),
            testReq.getHeader(GrimmoryContract.HEADER_KEY)
        )
        assertEquals(fwdReq.getHeader("Accept"), testReq.getHeader("Accept"))
    }

    private fun rawAuthStatus(headers: Map<String, String>): Int {
        val builder = Request.Builder().url(baseUrl() + GrimmoryContract.AUTH_PATH)
        for ((name, value) in headers) builder.header(name, value)
        return OkHttpClient().newCall(builder.build()).execute().use { it.code }
    }

    @Test
    fun stubRejectsMissingAuthHeaders() {
        assertEquals(401, rawAuthStatus(emptyMap()))
        assertEquals(
            401,
            rawAuthStatus(mapOf(GrimmoryContract.HEADER_USER to GrimmoryContract.FIXTURE_USERNAME))
        )
    }

    @Test
    fun stubRejectsNonHexAndOddLengthKeys() {
        assertEquals(
            401,
            rawAuthStatus(
                mapOf(
                    GrimmoryContract.HEADER_USER to GrimmoryContract.FIXTURE_USERNAME,
                    GrimmoryContract.HEADER_KEY to "not-a-hex-key!"
                )
            )
        )
        assertEquals(
            401,
            rawAuthStatus(
                mapOf(
                    GrimmoryContract.HEADER_USER to GrimmoryContract.FIXTURE_USERNAME,
                    GrimmoryContract.HEADER_KEY to "abc"
                )
            )
        )
    }

    @Test
    fun stubAcceptsUppercaseHexKey() {
        assertEquals(
            200,
            rawAuthStatus(
                mapOf(
                    GrimmoryContract.HEADER_USER to GrimmoryContract.FIXTURE_USERNAME,
                    GrimmoryContract.HEADER_KEY to GrimmoryContract.FIXTURE_STORED_MD5.uppercase()
                )
            )
        )
    }

    @Test
    fun stubMirrorsSecurityChainOnCreateEndpoint() {
        val client = OkHttpClient()
        val body = """{"username":"newuser","password":"secret"}"""
            .toRequestBody("application/json".toMediaType())

        // Unauthenticated POST /users/create is stopped by AuthenticationCheckFilter with 401
        val unauthReq = Request.Builder()
            .url(baseUrl() + GrimmoryContract.CREATE_PATH)
            .post(body)
            .build()
        client.newCall(unauthReq).execute().use { resp ->
            assertEquals(401, resp.code)
        }

        // Authenticated POST /users/create reaches KoreaderController.createUser -> 403 disabled
        val authReq = Request.Builder()
            .url(baseUrl() + GrimmoryContract.CREATE_PATH)
            .header(GrimmoryContract.HEADER_USER, GrimmoryContract.FIXTURE_USERNAME)
            .header(GrimmoryContract.HEADER_KEY, GrimmoryContract.FIXTURE_STORED_MD5)
            .post(body)
            .build()
        client.newCall(authReq).execute().use { resp ->
            assertEquals(GrimmoryContract.CREATE_STATUS, resp.code)
            assertTrue(resp.body!!.string().contains(GrimmoryContract.CREATE_ERROR_MESSAGE))
        }
    }

    @Test
    fun verifyCredentialsDoesNotRewriteWrongGrimmoryApiPathsAndReportsExact401() {
        // Reproduces misconfigured base URLs against Grimmory's /api/** JWT
        // filter (/api/kosync and /api/v1). Under the v0.1.3 genericity ruling,
        // the app MUST NOT probe "/" or rewrite the URL — it sends strictly
        // 1 request to the configured path and surfaces the exact URL, status,
        // and response body snippet (never the key, never brand hints).
        for (wrongPrefix in listOf("/api/kosync", "/api/v1")) {
            dispatcher.recordedRequests.clear()
            val wrongUrl = server.url(wrongPrefix).toString()

            val result = OkHttpUpstreamForwarder.verifyCredentials(
                baseUrl = wrongUrl,
                username = GrimmoryContract.FIXTURE_USERNAME,
                authKey = GrimmoryContract.FIXTURE_STORED_MD5
            )
            assertTrue("expected Failure for $wrongPrefix, got $result", result is AuthTestResult.Failure)
            val failure = result as AuthTestResult.Failure
            assertEquals(null, failure.normalizedBaseUrl)
            assertEquals(
                listOf("$wrongPrefix${GrimmoryContract.AUTH_PATH}"),
                dispatcher.recordedRequests.map { it.path }
            )
            assertTrue("failure must name 401: ${failure.message}", failure.message.contains("401"))
            assertTrue(
                "failure must name exact URL hit: ${failure.message}",
                failure.message.contains("$wrongPrefix${GrimmoryContract.AUTH_PATH}")
            )
            assertFalse("key must never leak", failure.message.contains(GrimmoryContract.FIXTURE_STORED_MD5))
            assertFalse(
                "failure must not inject Grimmory brand hint: ${failure.message}",
                failure.message.lowercase().contains("grimmory") || failure.message.contains(GrimmoryContract.ROUTE_PREFIX)
            )
        }
    }

    @Test
    fun verifyCredentialsDoesNotRewriteGrimmoryServerRootSpaHtmlAndReportsExactFailure() {
        // Bare server root against Grimmory serves Angular SPA HTML 200 on
        // /users/auth (with <title>Grimmory</title>). The app must make
        // strictly 1 request (zero "/" probe, zero rewrite to /api/koreader)
        // and explicitly report HTML instead of KOSync JSON on the exact URL.
        val rootUrl = server.url("").toString()

        val result = OkHttpUpstreamForwarder.verifyCredentials(
            baseUrl = rootUrl,
            username = GrimmoryContract.FIXTURE_USERNAME,
            authKey = GrimmoryContract.FIXTURE_STORED_MD5
        )
        assertTrue("expected Failure for bare root HTML, got $result", result is AuthTestResult.Failure)
        val failure = result as AuthTestResult.Failure
        assertEquals(null, failure.normalizedBaseUrl)
        assertEquals(listOf(GrimmoryContract.AUTH_PATH), dispatcher.recordedRequests.map { it.path })
        assertTrue(failure.message.contains("HTML instead of KOSync JSON"))
        assertTrue(failure.message.contains(GrimmoryContract.AUTH_PATH))
        val diagnosticPrefix = failure.message.substringBefore("Response:")
        assertFalse(
            "diagnostic prefix must not inject Grimmory brand hint: $diagnosticPrefix",
            diagnosticPrefix.lowercase().contains("grimmory") || diagnosticPrefix.contains(GrimmoryContract.ROUTE_PREFIX)
        )
    }

    @Test
    fun verifyCredentialsNormalizesPastedAuthEndpointDirectly() {
        val pastedUrl = server.url(GrimmoryContract.ROUTE_PREFIX + GrimmoryContract.AUTH_PATH).toString()
        val expectedNormalized = server.url(GrimmoryContract.ROUTE_PREFIX).toString().trimEnd('/')

        val result = OkHttpUpstreamForwarder.verifyCredentials(
            baseUrl = pastedUrl,
            username = GrimmoryContract.FIXTURE_USERNAME,
            authKey = GrimmoryContract.FIXTURE_STORED_MD5
        )
        assertTrue("expected Success after stripping /users/auth, got $result", result is AuthTestResult.Success)
        assertEquals(expectedNormalized, (result as AuthTestResult.Success).normalizedBaseUrl)
        // Normalized before sending -> succeeded on the very first request
        assertEquals(1, dispatcher.recordedRequests.size)
    }
}
