package com.booxkosync.bridge.kosync

import org.json.JSONArray
import org.json.JSONObject
import kotlin.math.roundToInt

/**
 * Standard KOSync wire protocol helpers and percentage-to-Onyx mapping.
 */
object KosyncProtocol {

    const val HEADER_AUTH_USER = "x-auth-user"
    const val HEADER_AUTH_KEY = "x-auth-key"
    const val HEADER_ACCEPT = "Accept"
    const val ACCEPT_V1 = "application/vnd.koreader.v1+json"
    const val CONTENT_TYPE_JSON = "application/json; charset=utf-8"

    const val DEFAULT_FINISH_THRESHOLD = 0.995
    const val STATUS_UNOPENED = 0
    const val STATUS_READING = 1
    const val STATUS_FINISHED = 2

    data class ProgressPayload(
        val document: String,
        val progress: String?,
        val percentage: Double?,
        val device: String?,
        val deviceId: String?,
        val timestampSeconds: Long?
    )

    data class OnyxProgressMapping(
        val readingStatus: Int,
        val progressText: String,
        val lastAccessMs: Long
    )

    /**
     * Parses a KOSync progress JSON body (from PUT /syncs/progress or GET /syncs/progress/:doc).
     * Returns null for empty bodies, empty objects `{}`, arrays `[]`, or malformed JSON.
     */
    fun parseProgressPayload(jsonText: String, fallbackDocument: String? = null): ProgressPayload? {
        val trimmed = jsonText.trim()
        if (trimmed.isEmpty() || trimmed == "{}" || trimmed.startsWith("[")) {
            return null
        }

        val obj = try {
            JSONObject(trimmed)
        } catch (_: Exception) {
            return null
        }

        val rawDoc = if (!obj.isNull("document")) obj.optString("document", "") else ""
        val document = rawDoc.trim().ifEmpty { fallbackDocument?.trim().orEmpty() }.lowercase()
        if (document.isEmpty()) {
            return null
        }

        val percentage: Double? = if (!obj.isNull("percentage") && obj.has("percentage")) {
            val raw = obj.opt("percentage")
            val parsed = when (raw) {
                is Number -> raw.toDouble()
                is String -> raw.toDoubleOrNull()
                else -> null
            }
            parsed?.takeIf { it.isFinite() && it >= 0.0 && it <= 1.0 }
        } else {
            null
        }

        val progress = if (!obj.isNull("progress") && obj.has("progress")) {
            obj.optString("progress").takeIf { it.isNotEmpty() }
        } else {
            null
        }

        val device = if (!obj.isNull("device") && obj.has("device")) {
            obj.optString("device").takeIf { it.isNotEmpty() }
        } else {
            null
        }

        val deviceId = if (!obj.isNull("device_id") && obj.has("device_id")) {
            obj.optString("device_id").takeIf { it.isNotEmpty() }
        } else {
            null
        }

        val timestampSeconds: Long? = if (!obj.isNull("timestamp") && obj.has("timestamp")) {
            val raw = obj.opt("timestamp")
            val parsed = when (raw) {
                is Number -> raw.toLong()
                is String -> raw.toLongOrNull()
                else -> null
            }
            parsed?.takeIf { it > 0L }
        } else {
            null
        }

        return ProgressPayload(
            document = document,
            progress = progress,
            percentage = percentage,
            device = device,
            deviceId = deviceId,
            timestampSeconds = timestampSeconds
        )
    }

    /**
     * Maps KOSync fractional progress (0.0..1.0) and optional epoch-second timestamp
     * into Onyx Metadata columns (readingStatus, progress, lastAccess ms).
     *
     * Returns null when percentage is missing, invalid, or <= 0.0 (avoiding wiping Onyx rows).
     */
    fun mapPercentageToOnyx(
        percentage: Double?,
        timestampSeconds: Long?,
        nowMs: Long = System.currentTimeMillis(),
        finishThreshold: Double = DEFAULT_FINISH_THRESHOLD
    ): OnyxProgressMapping? {
        if (percentage == null || !percentage.isFinite() || percentage <= 0.0) {
            return null
        }

        val clamped = percentage.coerceAtMost(1.0)
        val lastAccessMs = if (timestampSeconds != null && timestampSeconds > 0L) {
            timestampSeconds * 1000L
        } else {
            nowMs
        }

        return if (clamped >= finishThreshold) {
            OnyxProgressMapping(
                readingStatus = STATUS_FINISHED,
                progressText = "1/1",
                lastAccessMs = lastAccessMs
            )
        } else {
            val pctInt = (clamped * 100.0).roundToInt().coerceIn(1, 99)
            OnyxProgressMapping(
                readingStatus = STATUS_READING,
                progressText = "$pctInt/100",
                lastAccessMs = lastAccessMs
            )
        }
    }

    fun normalizeBaseUrl(rawUrl: String): String = rawUrl.trim().trimEnd('/')

    fun buildUpstreamUrl(baseUrl: String, requestPathAndQuery: String): String {
        val cleanBase = normalizeBaseUrl(baseUrl)
        val cleanPath = if (requestPathAndQuery.startsWith("/")) {
            requestPathAndQuery
        } else {
            "/$requestPathAndQuery"
        }
        return "$cleanBase$cleanPath"
    }

    /**
     * Strips query string and normalizes trailing slash for route matching.
     */
    fun cleanRoutePath(pathAndQuery: String): String {
        val noQuery = pathAndQuery.substringBefore('?')
        return if (noQuery.length > 1) noQuery.trimEnd('/') else noQuery
    }

    fun isPutProgressPath(pathAndQuery: String): Boolean {
        val clean = cleanRoutePath(pathAndQuery)
        return clean == "/syncs/progress" || clean.endsWith("/syncs/progress")
    }

    fun extractDocumentFromGetProgressPath(pathAndQuery: String): String? {
        val clean = cleanRoutePath(pathAndQuery)
        val marker = "/syncs/progress/"
        val idx = clean.indexOf(marker)
        if (idx < 0) return null
        val doc = clean.substring(idx + marker.length)
        if (doc.isEmpty() || doc.contains('/')) return null
        return doc.lowercase()
    }

    /**
     * Verifies a GET /users/auth response against reference koreader-sync-server
     * ({"authorized":"OK"}) and Grimmory / kosync-dotnet ({"username":"..."}).
     */
    fun isAuthResponseValid(
        statusCode: Int,
        responseBody: String,
        expectedUsername: String? = null
    ): Boolean {
        if (statusCode != 200) return false
        val trimmed = responseBody.trim()
        if (trimmed.isEmpty() || trimmed.startsWith("[")) return false
        return try {
            val obj = JSONObject(trimmed)
            val authorized = if (!obj.isNull("authorized")) obj.optString("authorized", "") else ""
            if (authorized == "OK") return true
            val username = if (!obj.isNull("username")) obj.optString("username", "") else ""
            if (username.isNotEmpty()) {
                expectedUsername == null || username == expectedUsername
            } else {
                false
            }
        } catch (_: Exception) {
            false
        }
    }

    /**
     * Standard KOSync acknowledgement payload returned when a PUT /syncs/progress
     * has been accepted locally and durably queued for store-and-forward retry.
     */
    fun formatQueuedPutAck(document: String, timestampSeconds: Long): String {
        val obj = JSONObject()
        obj.put("document", document)
        obj.put("timestamp", timestampSeconds)
        return obj.toString()
    }

    /**
     * Synthesizes a KOSync GET /syncs/progress/:document response from a queued
     * PUT payload so a reader can recover its own latest offline progress.
     */
    fun enrichQueuedPayloadForGet(rawPutBody: String, createdAtMs: Long): String {
        return try {
            val obj = JSONObject(rawPutBody)
            if (!obj.has("timestamp") || obj.isNull("timestamp")) {
                obj.put("timestamp", createdAtMs / 1000L)
            }
            obj.toString()
        } catch (_: Exception) {
            rawPutBody
        }
    }

    fun formatPercentLabel(percentage: Double?): String {
        if (percentage == null || !percentage.isFinite()) return "?%"
        val pct = (percentage.coerceIn(0.0, 1.0) * 100.0).roundToInt()
        return "$pct%"
    }

    @Suppress("unused")
    private fun ensureJsonArrayImport() = JSONArray()
}
