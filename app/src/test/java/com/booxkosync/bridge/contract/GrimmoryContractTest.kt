package com.booxkosync.bridge.contract

import com.booxkosync.bridge.data.BridgeConfig
import com.booxkosync.bridge.data.BridgeConfigProvider
import com.booxkosync.bridge.domain.BaseUrl
import com.booxkosync.bridge.domain.KosyncAuthKey
import com.booxkosync.bridge.domain.ListenPort
import com.booxkosync.bridge.domain.WireBookHash
import com.booxkosync.bridge.hash.PartialMd5Hasher
import com.booxkosync.bridge.kosync.AuthTestResult
import com.booxkosync.bridge.kosync.GeneratedKosyncContract
import com.booxkosync.bridge.kosync.KosyncProtocol
import com.booxkosync.bridge.kosync.OkHttpUpstreamForwarder
import com.booxkosync.bridge.kosync.UpstreamOutcome
import com.booxkosync.bridge.kosync.UpstreamRequest
import com.booxkosync.bridge.tailnet.TestTailnetEnsurers
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import okhttp3.mockwebserver.MockWebServer
import org.json.JSONObject
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test

/**
 * Contract tests against the GENERATED Grimmory stub (see
 * tools/generate_contract.py and POSTMORTEM.md).
 */
class GrimmoryContractTest {

    private lateinit var server: MockWebServer
    private lateinit var dispatcher: GrimmoryStubDispatcher

    private val fixtureKey: KosyncAuthKey = requireNotNull(KosyncAuthKey.parseHex(GrimmoryContract.FIXTURE_STORED_MD5))
    private val nonTailnetEnsurer = TestTailnetEnsurers.assertNeverInvokedForNonTailnet()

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

    private fun configuredProvider(): BridgeConfigProvider = object : BridgeConfigProvider {
        override fun getConfig() = BridgeConfig(
            upstreamUrl = BaseUrl.parseOrNull(baseUrl()),
            username = GrimmoryContract.FIXTURE_USERNAME,
            authKey = fixtureKey,
            listenPort = ListenPort.ephemeral(),
            proxyEnabled = true,
            booxWhitelistConfirmed = true
        )
    }

    @Test
    fun appMd5DerivationMatchesGrimmoryKnownAnswersIncludingUtf8() {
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
            fixtureKey,
            KosyncAuthKey.fromPlaintextPassword(GrimmoryContract.FIXTURE_PASSWORD)
        )
    }

    @Test
    fun verifyCredentialsSucceedsAgainstGeneratedStub() {
        val result = OkHttpUpstreamForwarder.verifyCredentials(
            baseUrl = baseUrl(),
            username = GrimmoryContract.FIXTURE_USERNAME,
            authKey = fixtureKey,
            tailnetEnsurer = nonTailnetEnsurer
        )
        assertTrue("expected Success, got $result", result is AuthTestResult.Success)

        val recorded = dispatcher.lastRequestTo(GrimmoryContract.AUTH_PATH)
        assertEquals(GrimmoryContract.ROUTE_PREFIX + GrimmoryContract.AUTH_PATH, recorded?.path)
        assertEquals(GrimmoryContract.FIXTURE_USERNAME, recorded?.getHeader(GrimmoryContract.HEADER_USER))
        assertEquals(GrimmoryContract.FIXTURE_STORED_MD5, recorded?.getHeader(GrimmoryContract.HEADER_KEY))
        assertEquals(GeneratedKosyncContract.ACCEPT_V1, recorded?.getHeader("Accept"))
    }

    @Test
    fun verifyCredentialsWithWrongPasswordFailsLikeTheRealServerWithoutLeakingKey() {
        val wrongKey = KosyncAuthKey.fromPlaintextPassword("not the fixture password")
        val result = OkHttpUpstreamForwarder.verifyCredentials(
            baseUrl = baseUrl(),
            username = GrimmoryContract.FIXTURE_USERNAME,
            authKey = wrongKey,
            tailnetEnsurer = nonTailnetEnsurer
        )
        assertTrue("expected Failure, got $result", result is AuthTestResult.Failure)
        val message = (result as AuthTestResult.Failure).message
        assertTrue("failure must name the 401: $message", message.contains("401"))
        assertTrue("failure must name the URL hit: $message", message.contains(GrimmoryContract.AUTH_PATH))
        assertTrue("failure must name the user sent: $message", message.contains(GrimmoryContract.FIXTURE_USERNAME))
        assertFalse("failure must NEVER include the auth key: $message", message.contains(wrongKey.hex))
    }

    @Test
    fun verifyCredentialsWithUnknownUserFails() {
        val result = OkHttpUpstreamForwarder.verifyCredentials(
            baseUrl = baseUrl(),
            username = "no-such-user",
            authKey = fixtureKey,
            tailnetEnsurer = nonTailnetEnsurer
        )
        assertTrue("expected Failure, got $result", result is AuthTestResult.Failure)
    }

    @Test
    fun plaintextPasswordIsRejectedAtDomainTypeBoundaryAndOnRawWire() {
        // Compile-time / boundary guarantee: plaintext passwords cannot be parsed into KosyncAuthKey
        assertNull(KosyncAuthKey.parseHex(GrimmoryContract.FIXTURE_PASSWORD))
        assertFalse(fixtureKey.toString().contains(GrimmoryContract.FIXTURE_STORED_MD5))

        // Stub contract check: raw wire plaintext key also gets 401
        assertEquals(
            401,
            rawAuthStatus(
                mapOf(
                    GrimmoryContract.HEADER_USER to GrimmoryContract.FIXTURE_USERNAME,
                    GrimmoryContract.HEADER_KEY to GrimmoryContract.FIXTURE_PASSWORD
                )
            )
        )
    }

    @Test
    fun forwardAndVerifyCredentialsProduceIdenticalAuthWireHeaders() {
        val configProvider = object : BridgeConfigProvider {
            override fun getConfig() = BridgeConfig(
                upstreamUrl = BaseUrl.parseOrNull(baseUrl()),
                username = GrimmoryContract.FIXTURE_USERNAME,
                authKey = fixtureKey,
                listenPort = ListenPort.ephemeral(),
                proxyEnabled = true,
                booxWhitelistConfirmed = true
            )
        }
        OkHttpUpstreamForwarder(configProvider, nonTailnetEnsurer).use { forwarder ->
            val fwdOutcome = forwarder.forward(
                UpstreamRequest(
                    method = "GET",
                    pathAndQuery = GeneratedKosyncContract.AUTH_PATH,
                    accept = KosyncProtocol.ACCEPT_V1
                )
            )
            assertTrue(fwdOutcome is UpstreamOutcome.HttpResponse)
            assertEquals(200, (fwdOutcome as UpstreamOutcome.HttpResponse).statusCode)

            val testResult = OkHttpUpstreamForwarder.verifyCredentials(
                baseUrl = baseUrl(),
                username = GrimmoryContract.FIXTURE_USERNAME,
                authKey = fixtureKey,
                tailnetEnsurer = nonTailnetEnsurer
            )
            assertTrue(testResult is AuthTestResult.Success)

            assertEquals(2, dispatcher.recordedRequests.size)
            val fwdReq = dispatcher.recordedRequests[0]
            val testReq = dispatcher.recordedRequests[1]
            assertEquals(fwdReq.path, testReq.path)
            assertEquals(fwdReq.getHeader(GrimmoryContract.HEADER_USER), testReq.getHeader(GrimmoryContract.HEADER_USER))
            assertEquals(fwdReq.getHeader(GrimmoryContract.HEADER_KEY), testReq.getHeader(GrimmoryContract.HEADER_KEY))
            assertEquals(fwdReq.getHeader("Accept"), testReq.getHeader("Accept"))
        }
    }

    private fun rawAuthStatus(headers: Map<String, String>): Int {
        val builder = Request.Builder().url(baseUrl() + GrimmoryContract.AUTH_PATH)
        for ((name, value) in headers) builder.header(name, value)
        return OkHttpClient().newCall(builder.build()).execute().use { it.code }
    }

    @Test
    fun stubRejectsMissingAuthHeaders() {
        assertEquals(401, rawAuthStatus(emptyMap()))
        assertEquals(401, rawAuthStatus(mapOf(GrimmoryContract.HEADER_USER to GrimmoryContract.FIXTURE_USERNAME)))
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

        val unauthReq = Request.Builder().url(baseUrl() + GrimmoryContract.CREATE_PATH).post(body).build()
        client.newCall(unauthReq).execute().use { resp -> assertEquals(401, resp.code) }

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
        for (wrongPrefix in listOf("/api/kosync", "/api/v1")) {
            dispatcher.recordedRequests.clear()
            val wrongUrl = server.url(wrongPrefix).toString()

            val result = OkHttpUpstreamForwarder.verifyCredentials(
                baseUrl = wrongUrl,
                username = GrimmoryContract.FIXTURE_USERNAME,
                authKey = fixtureKey,
                tailnetEnsurer = nonTailnetEnsurer
            )
            assertTrue("expected Failure for $wrongPrefix, got $result", result is AuthTestResult.Failure)
            val failure = result as AuthTestResult.Failure
            assertNull(failure.normalizedBaseUrl)
            assertEquals(
                listOf("$wrongPrefix${GrimmoryContract.AUTH_PATH}"),
                dispatcher.recordedRequests.map { it.path }
            )
            assertTrue(failure.message.contains("401"))
            assertTrue(failure.message.contains("$wrongPrefix${GrimmoryContract.AUTH_PATH}"))
            assertFalse(failure.message.contains(GrimmoryContract.FIXTURE_STORED_MD5))
            assertFalse(
                failure.message.lowercase().contains("grimmory") || failure.message.contains(GrimmoryContract.ROUTE_PREFIX)
            )
        }
    }

    @Test
    fun verifyCredentialsDoesNotRewriteGrimmoryServerRootSpaHtmlAndReportsExactFailure() {
        val rootUrl = server.url("").toString()

        val result = OkHttpUpstreamForwarder.verifyCredentials(
            baseUrl = rootUrl,
            username = GrimmoryContract.FIXTURE_USERNAME,
            authKey = fixtureKey,
            tailnetEnsurer = nonTailnetEnsurer
        )
        assertTrue("expected Failure for bare root HTML, got $result", result is AuthTestResult.Failure)
        val failure = result as AuthTestResult.Failure
        assertNull(failure.normalizedBaseUrl)
        assertEquals(listOf(GrimmoryContract.AUTH_PATH), dispatcher.recordedRequests.map { it.path })
        assertTrue(failure.message.contains("HTML instead of KOSync JSON"))
        assertTrue(failure.message.contains(GrimmoryContract.AUTH_PATH))
        val diagnosticPrefix = failure.message.substringBefore("Response:")
        assertFalse(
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
            authKey = fixtureKey,
            tailnetEnsurer = nonTailnetEnsurer
        )
        assertTrue("expected Success after stripping /users/auth, got $result", result is AuthTestResult.Success)
        assertEquals(expectedNormalized, (result as AuthTestResult.Success).normalizedBaseUrl!!.value)
        assertEquals(1, dispatcher.recordedRequests.size)
    }

    @Test
    fun generatedMetadataContractPinsCounterpartyShapesAndDispositions() {
        // Kobalt (C++ + Android) & KOReader wire shape extracted by tools/generate_contract.py
        assertEquals("metadata", KosyncMetadataContract.METADATA_FIELD)
        assertEquals("send_metadata", KosyncMetadataContract.SEND_METADATA_SETTING)
        assertEquals(listOf("filename", "title", "authors"), KosyncMetadataContract.METADATA_SUBFIELDS)
        assertTrue(KosyncMetadataContract.METADATA_OMITTED_WHEN_EMPTY)

        // Upstream server dispositions extracted from Grimmory and reference koreader-sync-server
        assertTrue(GrimmoryContract.ACCEPTS_UNKNOWN_PUT_FIELDS)
        assertFalse(GrimmoryContract.STORES_METADATA)
        assertFalse(GrimmoryContract.GET_EMITS_METADATA)
        assertFalse(GrimmoryContract.PROGRESS_FIELDS.contains(KosyncMetadataContract.METADATA_FIELD))

        assertTrue(KosyncMetadataContract.REF_SERVER_ACCEPTS_UNKNOWN_PUT_FIELDS)
        assertFalse(KosyncMetadataContract.REF_SERVER_STORES_METADATA)
        assertFalse(KosyncMetadataContract.REF_SERVER_GET_EMITS_METADATA)
    }

    @Test
    fun metadataAndUnknownFieldsArriveByteForByteAtGrimmoryStubAndGetOmitsMetadata() {
        val docHash = "99887766554433221100aabbccddeeff"
        val payloads = listOf(
            // All three Kobalt/KOReader metadata fields + arbitrary unknown fields
            """{"document":"$docHash","progress":"/body/p[10]/text().0","percentage":0.42,"device":"Kobalt","device_id":"kobalt-boox","metadata":{"filename":"Dune (1965).epub","title":"Dune","authors":"Frank Herbert"},"custom_extension":{"version":2,"tags":["sci-fi","classic"]}}""",
            // Metadata subset: filename + title only (no authors)
            """{"document":"$docHash","progress":"/body/p[12]/text().0","percentage":0.45,"device":"Kobalt","device_id":"kobalt-boox","metadata":{"filename":"Dune (1965).epub","title":"Dune"}}""",
            // Metadata subset: single field (title only, non-ASCII UTF-8) + unknown scalar
            """{"document":"$docHash","progress":"/body/p[15]/text().0","percentage":0.48,"device":"KOReader","device_id":"kr-boox","metadata":{"title":"Café — 村上春樹"},"x_opaque_flag":true}"""
        )

        OkHttpUpstreamForwarder(configuredProvider(), nonTailnetEnsurer).use { forwarder ->
            for (rawBody in payloads) {
                val putOutcome = forwarder.forward(
                    UpstreamRequest(
                        method = "PUT",
                        pathAndQuery = GeneratedKosyncContract.PROGRESS_PUT_PATH,
                        accept = GeneratedKosyncContract.ACCEPT_V1,
                        contentType = KosyncProtocol.CONTENT_TYPE_JSON,
                        body = rawBody.toByteArray(Charsets.UTF_8)
                    )
                )
                assertTrue("Grimmory stub must accept unknown/metadata PUT fields", putOutcome is UpstreamOutcome.HttpResponse)
                val putResp = putOutcome as UpstreamOutcome.HttpResponse
                assertEquals(200, putResp.statusCode)
                assertEquals(
                    GrimmoryContract.PROGRESS_UPDATE_STATUS_VALUE,
                    JSONObject(putResp.body.toString(Charsets.UTF_8)).getString("status")
                )

                val recorded = dispatcher.lastRequestTo(GrimmoryContract.PROGRESS_PUT_PATH)
                assertEquals(
                    "PUT body carrying metadata/unknown fields must arrive upstream byte-for-byte identical",
                    rawBody,
                    recorded?.body?.clone()?.readUtf8()
                )
            }

            // Grimmory GET returns strictly KoreaderProgress DTO fields (never emits metadata or unknown keys)
            val getOutcome = forwarder.forward(
                UpstreamRequest(
                    method = "GET",
                    pathAndQuery = KosyncProtocol.buildGetProgressPath(WireBookHash.parse(docHash)!!),
                    accept = GeneratedKosyncContract.ACCEPT_V1
                )
            ) as UpstreamOutcome.HttpResponse
            assertEquals(200, getOutcome.statusCode)
            val getJson = JSONObject(getOutcome.body.toString(Charsets.UTF_8))
            assertEquals(docHash, getJson.getString("document"))
            assertEquals(0.48, getJson.getDouble("percentage"), 1e-6)
            assertFalse("Grimmory GET must not emit metadata", getJson.has(KosyncMetadataContract.METADATA_FIELD))
            assertFalse("Grimmory GET must not emit unknown fields", getJson.has("x_opaque_flag"))
        }
    }
}
