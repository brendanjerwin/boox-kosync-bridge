package com.booxkosync.bridge.kosync

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test

class KosyncProtocolTest {

    @Test
    fun parseProgressPayloadHandlesStandardPutBody() {
        val json = """
            {
              "document": "59D481D168CCA6267322F150C5F6A2A3",
              "progress": "/body/DocFragment[11]/body/div/p[7]/text().123",
              "percentage": 0.4213,
              "device": "BOOX Go 7 (Kobalt)",
              "device_id": "1A2B3C4D5E6F",
              "timestamp": 1790006348
            }
        """.trimIndent()

        val payload = KosyncProtocol.parseProgressPayload(json)
        assertNotNull(payload)
        assertEquals("59d481d168cca6267322f150c5f6a2a3", payload!!.document)
        assertEquals(0.4213, payload.percentage!!, 1e-6)
        assertEquals(1790006348L, payload.timestampSeconds)
        assertEquals("BOOX Go 7 (Kobalt)", payload.device)
    }

    @Test
    fun parseProgressPayloadHandlesGrimmoryNullProgressWithPercentage() {
        val json = """{"document":"abc123","progress":null,"percentage":0.55,"timestamp":1700000000}"""
        val payload = KosyncProtocol.parseProgressPayload(json)
        assertNotNull(payload)
        assertNull(payload!!.progress)
        assertEquals(0.55, payload.percentage!!, 1e-6)
    }

    @Test
    fun parseProgressPayloadReturnsNullForEmptyAbsentResponses() {
        assertNull(KosyncProtocol.parseProgressPayload("{}"))
        assertNull(KosyncProtocol.parseProgressPayload("[]"))
        assertNull(KosyncProtocol.parseProgressPayload(""))
        assertNull(KosyncProtocol.parseProgressPayload("not json"))
    }

    @Test
    fun mapPercentageToOnyxCoversReadingFinishedAndZero() {
        assertNull(KosyncProtocol.mapPercentageToOnyx(null, 1700000000L, nowMs = 999L))
        assertNull(KosyncProtocol.mapPercentageToOnyx(0.0, 1700000000L, nowMs = 999L))

        val tiny = KosyncProtocol.mapPercentageToOnyx(0.002, 1700000000L, nowMs = 999L)!!
        assertEquals(KosyncProtocol.STATUS_READING, tiny.readingStatus)
        assertEquals("1/100", tiny.progressText)
        assertEquals(1700000000_000L, tiny.lastAccessMs)

        val mid = KosyncProtocol.mapPercentageToOnyx(0.426, null, nowMs = 12345L)!!
        assertEquals(KosyncProtocol.STATUS_READING, mid.readingStatus)
        assertEquals("43/100", mid.progressText)
        assertEquals(12345L, mid.lastAccessMs)

        val nearEnd = KosyncProtocol.mapPercentageToOnyx(0.994, 1700000001L)!!
        assertEquals(KosyncProtocol.STATUS_READING, nearEnd.readingStatus)
        assertEquals("99/100", nearEnd.progressText)

        val finished = KosyncProtocol.mapPercentageToOnyx(0.995, 1700000002L)!!
        assertEquals(KosyncProtocol.STATUS_FINISHED, finished.readingStatus)
        assertEquals("1/1", finished.progressText)
    }

    @Test
    fun authResponseValidationSupportsReferenceAndGrimmory() {
        assertTrue(KosyncProtocol.isAuthResponseValid(200, """{"authorized":"OK"}""", "reader-user"))
        assertTrue(KosyncProtocol.isAuthResponseValid(200, """{"username":"reader-user"}""", "reader-user"))
        assertFalse(KosyncProtocol.isAuthResponseValid(200, """{"username":"other"}""", "reader-user"))
        assertFalse(KosyncProtocol.isAuthResponseValid(401, """{"authorized":"OK"}""", "reader-user"))
    }

    @Test
    fun routeMatchingExtractsDocumentRejectsTraversalAndBuildsCanonicalPaths() {
        assertTrue(KosyncProtocol.isPutProgressPath("/syncs/progress"))
        assertTrue(KosyncProtocol.isPutProgressPath("/syncs/progress/"))
        assertTrue(KosyncProtocol.isPutProgressPath("/api/koreader/syncs/progress"))
        assertFalse(KosyncProtocol.isPutProgressPath("/syncs/progress/abc123"))

        assertEquals(
            "59d481d168cca6267322f150c5f6a2a3",
            KosyncProtocol.extractDocumentFromGetProgressPath("/syncs/progress/59D481D168CCA6267322F150C5F6A2A3")
        )
        assertEquals(
            "59D481D168CCA6267322F150C5F6A2A3",
            KosyncProtocol.extractRawDocumentFromGetProgressPath("/api/koreader/syncs/progress/59D481D168CCA6267322F150C5F6A2A3")
        )
        assertEquals(
            "/syncs/progress/abc123",
            KosyncProtocol.buildGetProgressPath("abc123")
        )

        // Reject missing segment, nested slashes, traversal, and invalid characters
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
            KosyncProtocol.buildUpstreamUrl("https://books.example.com/api/koreader/", "/syncs/progress")
        )
    }
}
