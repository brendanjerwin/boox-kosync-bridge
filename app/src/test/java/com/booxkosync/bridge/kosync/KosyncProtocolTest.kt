package com.booxkosync.bridge.kosync

import com.booxkosync.bridge.domain.BaseUrl
import com.booxkosync.bridge.domain.BookHash
import com.booxkosync.bridge.domain.DeviceId
import com.booxkosync.bridge.domain.EpochMillis
import com.booxkosync.bridge.domain.EpochSeconds
import com.booxkosync.bridge.domain.OnyxReadingStatus
import com.booxkosync.bridge.domain.ParsedTimestamp
import com.booxkosync.bridge.domain.ProgressFraction
import com.booxkosync.bridge.domain.WireBookHash
import org.json.JSONObject
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test

class KosyncProtocolTest {

    private fun pct(v: Double): ProgressFraction = requireNotNull(ProgressFraction.of(v))

    @Test
    fun parseProgressPayloadHandlesStandardPutBody() {
        val json = """
            {
              "document": "59D481D168CCA6267322F150C5F6A2A3",
              "progress": "/body/DocFragment[11]/body/div/p[7]/text().123",
              "percentage": 0.4213,
              "device": "Boox Reader (Kobalt)",
              "device_id": "1A2B3C4D5E6F",
              "timestamp": 1790006348
            }
        """.trimIndent()

        val payload = KosyncProtocol.parseProgressPayload(json)
        assertNotNull(payload)
        assertEquals("59d481d168cca6267322f150c5f6a2a3", payload!!.document.value)
        assertEquals(0.4213, payload.percentage!!.value, 1e-6)
        assertEquals(EpochSeconds.ofPositive(1790006348L), payload.timestamp)
        assertEquals("Boox Reader (Kobalt)", payload.device)
        assertEquals(DeviceId.ofOrNull("1A2B3C4D5E6F"), payload.deviceId)
    }

    @Test
    fun parseProgressPayloadNeverSubstitutesSilentZeroDefaultsForMissingOrInvalidFields() {
        val missingPct = KosyncProtocol.parseProgressPayload("""{"document":"abc123","progress":"p1"}""")!!
        assertNull("missing percentage must parse as null, never 0.0", missingPct.percentage)

        val nullPct = KosyncProtocol.parseProgressPayload("""{"document":"abc123","percentage":null}""")!!
        assertNull("null percentage must parse as null, never 0.0", nullPct.percentage)

        val nonNumericPct = KosyncProtocol.parseProgressPayload("""{"document":"abc123","percentage":"not-a-number"}""")!!
        assertNull("non-numeric percentage must parse as null, never 0.0", nonNumericPct.percentage)

        val boolPct = KosyncProtocol.parseProgressPayload("""{"document":"abc123","percentage":true}""")!!
        assertNull("boolean percentage must parse as null, never 0.0", boolPct.percentage)

        val outOfRangePct = KosyncProtocol.parseProgressPayload("""{"document":"abc123","percentage":1.5}""")!!
        assertNull("percentage > 1.0 must parse as null", outOfRangePct.percentage)

        val negativePct = KosyncProtocol.parseProgressPayload("""{"document":"abc123","percentage":-0.1}""")!!
        assertNull("negative percentage must parse as null", negativePct.percentage)

        // Stringified numeric values still parse accurately
        val stringPct = KosyncProtocol.parseProgressPayload("""{"document":"abc123","percentage":"0.75","timestamp":"1700000000"}""")!!
        assertEquals(0.75, stringPct.percentage!!.value, 1e-9)
        assertEquals(1700000000L, stringPct.timestamp!!.value)

        // Explicit 0 parses as ProgressFraction.ZERO (distinct from null)
        val explicitZero = KosyncProtocol.parseProgressPayload("""{"document":"abc123","percentage":0}""")!!
        assertEquals(ProgressFraction.ZERO, explicitZero.percentage)
        assertFalse(explicitZero.percentage!!.isPositive)

        // Zero, negative, null, or non-numeric timestamp must be ParsedTimestamp.Invalid (never 0L or Absent)
        val zeroTs = KosyncProtocol.parseProgressPayload("""{"document":"abc123","percentage":0.5,"timestamp":0}""")!!
        assertNull(zeroTs.timestamp)
        assertTrue(zeroTs.parsedTimestamp is ParsedTimestamp.Invalid)

        val nullTs = KosyncProtocol.parseProgressPayload("""{"document":"abc123","percentage":0.5,"timestamp":null}""")!!
        assertNull(nullTs.timestamp)
        assertTrue(nullTs.parsedTimestamp is ParsedTimestamp.Invalid)

        val badTs = KosyncProtocol.parseProgressPayload("""{"document":"abc123","percentage":0.5,"timestamp":"not-epoch"}""")!!
        assertNull(badTs.timestamp)
        assertTrue(badTs.parsedTimestamp is ParsedTimestamp.Invalid)

        val absentTs = KosyncProtocol.parseProgressPayload("""{"document":"abc123","percentage":0.5}""")!!
        assertNull(absentTs.timestamp)
        assertEquals(ParsedTimestamp.Absent, absentTs.parsedTimestamp)

        assertEquals(EpochSeconds.ofPositive(1700000000L), KosyncProtocol.extractResponseTimestamp("""{"document":"abc","timestamp":1700000000}"""))
        assertNull(KosyncProtocol.extractResponseTimestamp("""{"status":"progress updated"}"""))
        assertNull(KosyncProtocol.extractResponseTimestamp("not-json"))
    }

    @Test
    fun parseProgressPayloadHandlesGrimmoryNullProgressWithPercentageAndFallbackDoc() {
        val json = """{"document":"abc123","progress":null,"percentage":0.55,"timestamp":1700000000}"""
        val payload = KosyncProtocol.parseProgressPayload(json)
        assertNotNull(payload)
        assertNull(payload!!.progress)
        assertEquals(0.55, payload.percentage!!.value, 1e-6)

        val fallbackDoc = BookHash.parse("deadbeef")!!
        val withoutDocField = KosyncProtocol.parseProgressPayload("""{"percentage":0.55}""", fallbackDocument = fallbackDoc)
        assertEquals(fallbackDoc, withoutDocField!!.document)
    }

    @Test
    fun parseProgressPayloadReturnsNullForEmptyAbsentOrInvalidDocumentResponses() {
        assertNull(KosyncProtocol.parseProgressPayload(GeneratedKosyncContract.NO_PROGRESS_BODY))
        assertNull(KosyncProtocol.parseProgressPayload("[]"))
        assertNull(KosyncProtocol.parseProgressPayload(""))
        assertNull(KosyncProtocol.parseProgressPayload("not json"))
        assertNull(KosyncProtocol.parseProgressPayload("""{"document":"../evil","percentage":0.5}"""))
        assertNull(KosyncProtocol.parseProgressPayload("""{"percentage":0.5}"""))
    }

    @Test
    fun mapPercentageToOnyxCoversReadingFinishedZeroAndNullableTimestamp() {
        val now = EpochMillis(999L)
        assertNull(KosyncProtocol.mapPercentageToOnyx(null, now))
        assertNull(KosyncProtocol.mapPercentageToOnyx(ProgressFraction.ZERO, now))

        val tiny = KosyncProtocol.mapPercentageToOnyx(pct(0.002), EpochMillis(1700000000_000L))!!
        assertEquals(OnyxReadingStatus.READING, tiny.readingStatus)
        assertEquals("1/100", tiny.progressText)
        assertEquals(EpochMillis(1700000000_000L), tiny.lastAccess)

        val mid = KosyncProtocol.mapPercentageToOnyx(pct(0.426), null)!!
        assertEquals(OnyxReadingStatus.READING, mid.readingStatus)
        assertEquals("42/100", mid.progressText)
        assertNull("unknown lastAccess must remain null, never fabricated", mid.lastAccess)

        val nearEnd = KosyncProtocol.mapPercentageToOnyx(pct(0.994), EpochMillis(1700000001_000L))!!
        assertEquals(OnyxReadingStatus.READING, nearEnd.readingStatus)
        assertEquals("99/100", nearEnd.progressText)

        val finished = KosyncProtocol.mapPercentageToOnyx(pct(0.995), EpochMillis(1700000002_000L))!!
        assertEquals(OnyxReadingStatus.FINISHED, finished.readingStatus)
        assertEquals("1/1", finished.progressText)
    }

    @Test
    fun percentageConversionTruncatesToMatchKobaltAcrossBoundariesAndExactFractions() {
        assertEquals("89/100", KosyncProtocol.mapPercentageToOnyx(pct(0.895), EpochMillis(1_000L))!!.progressText)
        assertEquals("89%", KosyncProtocol.formatPercentLabel(pct(0.895)))

        assertEquals("89/100", KosyncProtocol.mapPercentageToOnyx(pct(0.8999), EpochMillis(1_000L))!!.progressText)
        assertEquals("89%", KosyncProtocol.formatPercentLabel(pct(0.8999)))

        assertEquals("90/100", KosyncProtocol.mapPercentageToOnyx(pct(0.90), EpochMillis(1_000L))!!.progressText)
        assertEquals("90%", KosyncProtocol.formatPercentLabel(pct(0.90)))

        // IEEE-754 binary64 pitfall fractions (29/50 == 0.58 -> 57.99999999999999)
        for ((fraction, expected) in listOf(0.29 to 29, 0.57 to 57, (29.0 / 50.0) to 58)) {
            assertEquals("$expected/100", KosyncProtocol.mapPercentageToOnyx(pct(fraction), EpochMillis(1_000L))!!.progressText)
            assertEquals("$expected%", KosyncProtocol.formatPercentLabel(pct(fraction)))
        }

        // Clamping & threshold preservation
        assertEquals("1/100", KosyncProtocol.mapPercentageToOnyx(pct(0.002), EpochMillis(1_000L))!!.progressText)
        assertEquals("0%", KosyncProtocol.formatPercentLabel(pct(0.002)))

        assertEquals("99/100", KosyncProtocol.mapPercentageToOnyx(pct(0.994), EpochMillis(1_000L))!!.progressText)
        assertEquals("99%", KosyncProtocol.formatPercentLabel(pct(0.994)))

        val atThreshold = KosyncProtocol.mapPercentageToOnyx(pct(0.995), EpochMillis(1_000L))!!
        assertEquals(OnyxReadingStatus.FINISHED, atThreshold.readingStatus)
        assertEquals("1/1", atThreshold.progressText)
        assertEquals("99%", KosyncProtocol.formatPercentLabel(pct(0.995)))

        val atFull = KosyncProtocol.mapPercentageToOnyx(ProgressFraction.FULL, EpochMillis(1_000L))!!
        assertEquals(OnyxReadingStatus.FINISHED, atFull.readingStatus)
        assertEquals("1/1", atFull.progressText)
        assertEquals("100%", KosyncProtocol.formatPercentLabel(ProgressFraction.FULL))

        assertEquals("?%", KosyncProtocol.formatPercentLabel(null))
        assertEquals("0%", KosyncProtocol.formatPercentLabel(ProgressFraction.ZERO))
    }

    @Test
    fun authResponseValidationSupportsReferenceAndUsernameShapesAndRejectsInvalid() {
        assertTrue(KosyncProtocol.isAuthResponseValid(200, """{"authorized":"OK"}""", "reader-user"))
        assertTrue(KosyncProtocol.isAuthResponseValid(200, """{"username":"reader-user"}""", "reader-user"))
        assertFalse(KosyncProtocol.isAuthResponseValid(200, """{"username":"other"}""", "reader-user"))
        assertFalse(KosyncProtocol.isAuthResponseValid(200, """{"status":"ok"}""", "reader-user"))
        assertFalse(KosyncProtocol.isAuthResponseValid(200, "[]", "reader-user"))
        assertFalse(KosyncProtocol.isAuthResponseValid(200, "", "reader-user"))
        assertFalse(KosyncProtocol.isAuthResponseValid(200, "not-json", "reader-user"))
        assertFalse(KosyncProtocol.isAuthResponseValid(401, """{"authorized":"OK"}""", "reader-user"))
    }

    @Test
    fun jsonMessageAndQueuedPayloadHelpersProduceValidJson() {
        val msg = KosyncProtocol.jsonMessage("Bad \"quote\" \\ slash\nnewline")
        assertEquals("Bad \"quote\" \\ slash\nnewline", JSONObject(msg).getString("message"))

        val enriched = KosyncProtocol.enrichQueuedPayloadForGet(
            """{"document":"abc","percentage":0.4}""",
            EpochSeconds.ofPositive(1700000000L)!!
        )
        assertEquals(1700000000L, JSONObject(enriched).getLong("timestamp"))

        // Existing timestamp is preserved, not overwritten
        val preserved = KosyncProtocol.enrichQueuedPayloadForGet(
            """{"document":"abc","percentage":0.4,"timestamp":12345}""",
            EpochSeconds.ofPositive(1700000000L)!!
        )
        assertEquals(12345L, JSONObject(preserved).getLong("timestamp"))

        // Malformed body returned unchanged without throwing
        assertEquals("not-json", KosyncProtocol.enrichQueuedPayloadForGet("not-json", EpochSeconds.ofPositive(1L)!!))

        val ack = KosyncProtocol.formatPutAck(BookHash.parse("abc")!!, EpochSeconds.ofPositive(99L)!!)
        assertEquals("abc", JSONObject(ack).getString("document"))
        assertEquals(99L, JSONObject(ack).getLong("timestamp"))

        assertTrue(KosyncProtocol.isRetryableUpstreamStatus(429))
        assertTrue(KosyncProtocol.isRetryableUpstreamStatus(500))
        assertTrue(KosyncProtocol.isRetryableUpstreamStatus(503))
        assertFalse(KosyncProtocol.isRetryableUpstreamStatus(401))
        assertTrue(KosyncProtocol.isAuthRejectedStatus(401))
        assertTrue(KosyncProtocol.isAuthRejectedStatus(403))
        assertFalse(KosyncProtocol.isAuthRejectedStatus(404))
    }

    @Test
    fun routeMatchingExtractsDocumentRejectsTraversalAndBuildsCanonicalPaths() {
        assertTrue(KosyncProtocol.isPutProgressPath("/syncs/progress"))
        assertTrue(KosyncProtocol.isPutProgressPath("/syncs/progress/"))
        assertTrue(KosyncProtocol.isPutProgressPath("/api/koreader/syncs/progress"))
        assertFalse(KosyncProtocol.isPutProgressPath("/syncs/progress/abc123"))

        assertEquals(
            "59d481d168cca6267322f150c5f6a2a3",
            KosyncProtocol.extractDocumentFromGetProgressPath("/syncs/progress/59D481D168CCA6267322F150C5F6A2A3")!!.value
        )
        assertEquals(
            "59D481D168CCA6267322F150C5F6A2A3",
            KosyncProtocol.extractWireDocumentFromGetProgressPath("/api/koreader/syncs/progress/59D481D168CCA6267322F150C5F6A2A3")!!.raw
        )
        assertEquals(
            "/syncs/progress/abc123",
            KosyncProtocol.buildGetProgressPath(WireBookHash.parse("abc123")!!)
        )

        assertNull(KosyncProtocol.extractDocumentFromGetProgressPath("/syncs/progress"))
        assertNull(KosyncProtocol.extractDocumentFromGetProgressPath("/syncs/progress/.."))
        assertNull(KosyncProtocol.extractDocumentFromGetProgressPath("/syncs/progress/."))
        assertNull(KosyncProtocol.extractDocumentFromGetProgressPath("/syncs/progress/a/b"))
        assertNull(KosyncProtocol.extractDocumentFromGetProgressPath("/syncs/progress/..%2fadmin"))

        assertTrue(KosyncProtocol.isHealthcheckRoute("/healthcheck"))
        assertTrue(KosyncProtocol.isHealthcheckRoute("/api/koreader/healthcheck"))
        assertEquals("""{"state":"OK"}""", KosyncProtocol.localHealthcheckBody())

        assertEquals(
            "https://books.example.com/api/koreader/syncs/progress",
            KosyncProtocol.buildUpstreamUrl(BaseUrl.parseOrNull("https://books.example.com/api/koreader/")!!, "/syncs/progress")
        )
    }

    @Test
    fun normalizeBaseUrlStripsPastedKosyncEndpointsWithoutRewritingServerPaths() {
        assertEquals("https://sync.koreader.rocks", KosyncProtocol.normalizeBaseUrl("https://sync.koreader.rocks/"))
        assertEquals("https://sync.koreader.rocks", KosyncProtocol.normalizeBaseUrl("  https://sync.koreader.rocks/users/auth?foo=1#bar  "))
        assertEquals("https://host.example/api/koreader", KosyncProtocol.normalizeBaseUrl("https://host.example/api/koreader/users/auth/"))
        assertEquals("https://host.example/api/koreader", KosyncProtocol.normalizeBaseUrl("https://host.example/api/koreader/users/create"))
        assertEquals("https://host.example/api/koreader", KosyncProtocol.normalizeBaseUrl("https://host.example/api/koreader/syncs/progress"))
        assertEquals(
            "https://host.example/api/koreader",
            KosyncProtocol.normalizeBaseUrl("https://host.example/api/koreader/syncs/progress/59d481d168cca6267322f150c5f6a2a3")
        )
        assertEquals("https://host.example", KosyncProtocol.normalizeBaseUrl("https://host.example/healthcheck"))
        assertEquals("", KosyncProtocol.normalizeBaseUrl("   "))

        assertEquals("https://host.example/custom-sync", KosyncProtocol.normalizeBaseUrl("https://host.example/custom-sync/"))
        assertEquals("https://host.example/api/kosync", KosyncProtocol.normalizeBaseUrl("https://host.example/api/kosync/"))
        assertEquals("https://host.example/api/v1", KosyncProtocol.normalizeBaseUrl("https://host.example/api/v1"))
        assertEquals("https://host.example/my-users/auth", KosyncProtocol.normalizeBaseUrl("https://host.example/my-users/auth"))
    }

    @Test
    fun generatedProductionContractContainsZeroServerBrandConstants() {
        val forbiddenNameTokens = listOf("grimmory", "bookorbit", "booklore", "route_prefix", "html_title")
        val forbiddenValueTokens = listOf("grimmory", "bookorbit", "booklore", "/api/koreader", "/api/v1/koreader")

        for (field in GeneratedKosyncContract::class.java.declaredFields) {
            if (field.name == "INSTANCE") continue
            val nameLower = field.name.lowercase()
            for (token in forbiddenNameTokens) {
                assertFalse(
                    "GeneratedKosyncContract must remain server-brand-free; found field ${field.name}",
                    nameLower.contains(token)
                )
            }
            val value = field.get(null)?.toString()?.lowercase().orEmpty()
            for (token in forbiddenValueTokens) {
                assertFalse(
                    "GeneratedKosyncContract.${field.name} must not encode server brand '$token' (value=$value)",
                    value.contains(token)
                )
            }
        }
    }

    @Test
    fun parseProgressPayloadIgnoresMetadataAndArbitraryUnknownFieldsWithoutSideEffects() {
        val raw = """{"document":"59d481d168cca6267322f150c5f6a2a3","progress":"/body/DocFragment[4]/body/p[9]/text().0","percentage":0.425,"device":"Boox Reader","device_id":"dev-1","metadata":{"filename":"Dune (1965).epub","title":"Dune","authors":"Frank Herbert"},"custom_extra":{"nested":[1,2.5,null],"flag":true,"path":"a/b/c"}}"""
        val parsed = KosyncProtocol.parseProgressPayload(raw)
        assertNotNull(parsed)
        assertEquals("59d481d168cca6267322f150c5f6a2a3", parsed!!.document.value)
        assertEquals(0.425, parsed.percentage!!.value, 1e-9)
        assertEquals("/body/DocFragment[4]/body/p[9]/text().0", parsed.progress)
        assertEquals("Boox Reader", parsed.device)
        assertEquals("dev-1", parsed.deviceId!!.value)
        assertNull(parsed.timestamp)
    }

    @Test
    fun enrichQueuedPayloadForGetPreservesMetadataAndUnknownFieldsByteForByte() {
        // 1. Standard PUT without timestamp: splices "timestamp" before closing '}'
        //    without re-serializing ANY existing bytes (preserving key order,
        //    unescaped '/', trailing decimal zero '0.50', UTF-8, metadata, and unknown fields).
        val noTs = """{"document":"59d481d168cca6267322f150c5f6a2a3","progress":"/body/p[12]/text().0","percentage":0.50,"device":"Boox","device_id":"d1","metadata":{"filename":"Café/村上春樹.epub","title":"Kafka on the Shore","authors":"Haruki Murakami"},"unknown_obj":{"k":"a/b/c","nums":[1,2.50,null],"ok":true},"unknown_scalar":"v1"}"""
        val enriched = KosyncProtocol.enrichQueuedPayloadForGet(noTs, EpochSeconds.ofPositive(1_790_005_000L)!!)
        assertEquals(
            noTs.removeSuffix("}") + ""","timestamp":1790005000}""",
            enriched
        )
        val parsed = JSONObject(enriched)
        assertEquals(1_790_005_000L, parsed.getLong("timestamp"))
        assertEquals("Café/村上春樹.epub", parsed.getJSONObject("metadata").getString("filename"))
        assertEquals("Kafka on the Shore", parsed.getJSONObject("metadata").getString("title"))
        assertEquals("Haruki Murakami", parsed.getJSONObject("metadata").getString("authors"))
        assertEquals("a/b/c", parsed.getJSONObject("unknown_obj").getString("k"))
        assertEquals("v1", parsed.getString("unknown_scalar"))

        // 2. PUT that already carries a non-null timestamp: returned 100% verbatim (zero re-serialization).
        val withTs = """{"z_custom":"keep-order","timestamp":1700000123,"document":"abc","progress":"/body/p[1]","percentage":0.50,"metadata":{"title":"Dune"}}"""
        assertEquals(withTs, KosyncProtocol.enrichQueuedPayloadForGet(withTs, EpochSeconds.ofPositive(1_790_005_000L)!!))

        // 3. PUT with explicit "timestamp": null replaces timestamp in-place without duplicate keys,
        //    still retaining metadata and all unknown fields.
        val nullTs = """{"document":"abc","percentage":0.5,"timestamp":null,"metadata":{"filename":"Dune.epub"},"extra":[1,2]}"""
        val enrichedNullTs = KosyncProtocol.enrichQueuedPayloadForGet(nullTs, EpochSeconds.ofPositive(1_790_005_000L)!!)
        val parsedNullTs = JSONObject(enrichedNullTs)
        assertEquals(1_790_005_000L, parsedNullTs.getLong("timestamp"))
        assertEquals("Dune.epub", parsedNullTs.getJSONObject("metadata").getString("filename"))
        assertEquals(2, parsedNullTs.getJSONArray("extra").length())

        // 4. Empty JSON object and invalid JSON handled cleanly.
        assertEquals("""{"timestamp":1790005000}""", KosyncProtocol.enrichQueuedPayloadForGet("{}", EpochSeconds.ofPositive(1_790_005_000L)!!))
        assertEquals("not-json", KosyncProtocol.enrichQueuedPayloadForGet("not-json", EpochSeconds.ofPositive(1_790_005_000L)!!))
    }
}
