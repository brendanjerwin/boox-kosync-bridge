package com.booxkosync.bridge.kosync

import com.booxkosync.bridge.domain.BaseUrl
import com.booxkosync.bridge.domain.BaseUrlParseResult
import com.booxkosync.bridge.domain.BookHash
import com.booxkosync.bridge.domain.DeviceId
import com.booxkosync.bridge.domain.EpochMillis
import com.booxkosync.bridge.domain.EpochSeconds
import com.booxkosync.bridge.domain.OnyxReadingStatus
import com.booxkosync.bridge.domain.ParsedTimestamp
import com.booxkosync.bridge.domain.ProgressFraction
import com.booxkosync.bridge.domain.ProgressSnapshot
import com.booxkosync.bridge.domain.WireBookHash
import org.json.JSONObject

/**
 * Standard KOSync wire protocol helpers and percentage-to-Onyx mapping.
 *
 * All counterparty wire constants (paths, headers, Accept value, auth/create/
 * healthcheck/no-progress body shapes, progress DTO field names) alias
 * [GeneratedKosyncContract], which is deterministically generated from pinned
 * Grimmory, KOReader, koreader-sync-server, and Kobalt sources
 * (`tools/generate_contract.py`).
 */
object KosyncProtocol {

    const val HEADER_AUTH_USER = GeneratedKosyncContract.HEADER_USER
    const val HEADER_AUTH_KEY = GeneratedKosyncContract.HEADER_KEY
    const val HEADER_ACCEPT = "Accept"
    const val ACCEPT_V1 = GeneratedKosyncContract.ACCEPT_V1
    const val CONTENT_TYPE_JSON = "application/json; charset=utf-8"

    private const val BOOK_HASH_PLACEHOLDER = "{bookHash}"

    /**
     * Builds a properly escaped `{"message": "..."}` JSON body via [JSONObject].
     * Single source of truth for local error/status JSON bodies (prevents
     * hand-concatenated JSON syntax errors on quotes, backslashes, or newlines).
     */
    fun jsonMessage(message: String): String =
        JSONObject().put("message", message).toString()

    /**
     * The single Accept-header rule for upstream requests: carry the local
     * client's Accept when it sent one, otherwise the KOSync v1 default.
     */
    fun acceptHeader(presented: String?): String =
        presented?.takeIf { it.isNotBlank() } ?: ACCEPT_V1

    /** Single classification rule for transient upstream HTTP statuses eligible for backoff retry. */
    fun isRetryableUpstreamStatus(statusCode: Int): Boolean =
        statusCode == 429 || statusCode >= 500

    /** Single classification rule for upstream credential/sync-enabled rejection statuses. */
    fun isAuthRejectedStatus(statusCode: Int): Boolean =
        statusCode == 401 || statusCode == 403

    /**
     * Success body for the LOCAL /users/auth endpoint.
     *
     * The proxy accepts ANY credentials from local clients (loopback 127.0.0.1
     * only, single-user device). Carries both reference (`{"authorized":"OK"}`)
     * and username (`{"username":...}`) shapes extracted into [GeneratedKosyncContract].
     * Never echoes configured upstream credentials.
     */
    fun localAuthSuccessBody(presentedUsername: String?): String {
        return JSONObject()
            .put(GeneratedKosyncContract.AUTH_OK_FIELD, GeneratedKosyncContract.AUTH_OK_VALUE)
            .put(GeneratedKosyncContract.AUTH_USER_FIELD, presentedUsername?.takeIf { it.isNotBlank() } ?: "")
            .toString()
    }

    /** Success body for the LOCAL /users/create endpoint (never forwarded upstream). */
    fun localCreateSuccessBody(username: String?): String {
        return JSONObject()
            .put(GeneratedKosyncContract.AUTH_USER_FIELD, username?.takeIf { it.isNotBlank() } ?: "")
            .toString()
    }

    /** Success body for the LOCAL /healthcheck endpoint. */
    fun localHealthcheckBody(): String {
        return JSONObject()
            .put(GeneratedKosyncContract.HEALTHCHECK_STATE_FIELD, GeneratedKosyncContract.HEALTHCHECK_STATE_VALUE)
            .toString()
    }

    /** True when a cleaned route path is the KOSync auth-check route. */
    fun isUsersAuthRoute(cleanPath: String): Boolean =
        cleanPath == GeneratedKosyncContract.AUTH_PATH ||
            cleanPath.endsWith(GeneratedKosyncContract.AUTH_PATH)

    /** True when a cleaned route path is the KOSync user-create route. */
    fun isUsersCreateRoute(cleanPath: String): Boolean =
        cleanPath == GeneratedKosyncContract.CREATE_PATH ||
            cleanPath.endsWith(GeneratedKosyncContract.CREATE_PATH)

    /** True when a cleaned route path is the KOSync healthcheck route. */
    fun isHealthcheckRoute(cleanPath: String): Boolean =
        cleanPath == GeneratedKosyncContract.HEALTHCHECK_PATH ||
            cleanPath.endsWith(GeneratedKosyncContract.HEALTHCHECK_PATH)

    data class ProgressPayload(
        val document: BookHash,
        val progress: String?,
        val percentage: ProgressFraction?,
        val device: String?,
        val deviceId: DeviceId?,
        val timestamp: EpochSeconds?,
        val parsedTimestamp: ParsedTimestamp =
            if (timestamp != null) ParsedTimestamp.Valid(timestamp) else ParsedTimestamp.Absent
    ) {
        fun toSnapshot(
            rawBody: String,
            timestampOverride: EpochSeconds? = timestamp
        ): ProgressSnapshot = ProgressSnapshot(
            document = document,
            progress = progress,
            percentage = percentage,
            timestamp = timestampOverride,
            rawBody = rawBody
        )
    }

    data class OnyxProgressMapping(
        val readingStatus: OnyxReadingStatus,
        val progressText: String,
        /** Authoritative event timestamp, or `null` when unknown (e.g. timestamp-less GET). Never fabricated. */
        val lastAccess: EpochMillis?
    )

    /**
     * Parses a KOSync progress JSON body (from `PUT /syncs/progress` or
     * `GET /syncs/progress/{bookHash}`).
     *
     * No silent defaults ("Defaults are never the right answer"): missing,
     * null, non-numeric, non-finite, or out-of-range percentages produce
     * `percentage = null` — NEVER `0.0`. Returns `null` for empty bodies,
     * empty objects (`{}` / [GeneratedKosyncContract.NO_PROGRESS_BODY]),
     * arrays `[]`, malformed JSON, or invalid/missing document hashes.
     */
    fun parseProgressPayload(jsonText: String, fallbackDocument: BookHash? = null): ProgressPayload? {
        val trimmed = jsonText.trim()
        if (trimmed.isEmpty() || trimmed == GeneratedKosyncContract.NO_PROGRESS_BODY || trimmed.startsWith("[")) {
            return null
        }

        val obj = try {
            JSONObject(trimmed)
        } catch (_: Exception) {
            return null
        }

        val rawDoc = obj.optNonEmptyString(GeneratedKosyncContract.FIELD_DOCUMENT)
        val document = BookHash.parse(rawDoc) ?: fallbackDocument ?: return null

        val percentage = obj.optFiniteDouble(GeneratedKosyncContract.FIELD_PERCENTAGE)
            ?.let { ProgressFraction.of(it) }
        val progress = obj.optNonEmptyString(GeneratedKosyncContract.FIELD_PROGRESS)
        val device = obj.optNonEmptyString(GeneratedKosyncContract.FIELD_DEVICE)
        val deviceId = DeviceId.ofOrNull(obj.optNonEmptyString(GeneratedKosyncContract.FIELD_DEVICE_ID))
        val parsedTimestamp = obj.parseTimestampField(GeneratedKosyncContract.FIELD_TIMESTAMP)
        val timestamp = (parsedTimestamp as? ParsedTimestamp.Valid)?.value

        return ProgressPayload(
            document = document,
            progress = progress,
            percentage = percentage,
            device = device,
            deviceId = deviceId,
            timestamp = timestamp,
            parsedTimestamp = parsedTimestamp
        )
    }

    /**
     * Maps a typed KOSync [ProgressFraction] and optional authoritative [lastAccess]
     * timestamp into Onyx Metadata columns (`readingStatus`, `progress`, `lastAccess`).
     *
     * Never fabricates a wall-clock timestamp internally: callers must explicitly pass
     * the authoritative event time (e.g., `payload.timestamp?.toMillis() ?: now` for a
     * live local PUT, or `payload.timestamp?.toMillis()` for a remote GET).
     *
     * Truncates fractions via [ProgressFraction.toTruncatedPercent] to match Kobalt's
     * reader display. Returns `null` when percentage is missing or non-positive.
     */
    fun mapPercentageToOnyx(
        percentage: ProgressFraction?,
        lastAccess: EpochMillis?,
        finishThreshold: ProgressFraction = ProgressFraction.DEFAULT_FINISH_THRESHOLD
    ): OnyxProgressMapping? {
        if (percentage == null || !percentage.isPositive) {
            return null
        }

        return if (percentage.isFinished(finishThreshold)) {
            OnyxProgressMapping(
                readingStatus = OnyxReadingStatus.FINISHED,
                progressText = "1/1",
                lastAccess = lastAccess
            )
        } else {
            OnyxProgressMapping(
                readingStatus = OnyxReadingStatus.READING,
                progressText = percentage.toTruncatedPercent().toOnyxReadingProgressText(),
                lastAccess = lastAccess
            )
        }
    }

    /**
     * Normalizes a user-supplied KOSync server base URL via [BaseUrl.parse].
     * Strictly protocol-generic; never rewrites arbitrary server paths or brands.
     */
    fun normalizeBaseUrl(rawUrl: String): String {
        return when (val parsed = BaseUrl.parse(rawUrl)) {
            is BaseUrlParseResult.Valid -> parsed.url.value
            is BaseUrlParseResult.Empty -> ""
            is BaseUrlParseResult.Invalid -> {
                val trimmed = rawUrl.trim().substringBefore('?').substringBefore('#').trimEnd('/')
                val schemeIdx = trimmed.indexOf("://")
                BaseUrl.stripPastedKosyncEndpoint(trimmed, schemeIdx)
            }
        }
    }

    fun buildUpstreamUrl(baseUrl: BaseUrl, requestPathAndQuery: String): String =
        baseUrl.resolve(requestPathAndQuery)

    /** Strips query string and normalizes trailing slash for route matching. */
    fun cleanRoutePath(pathAndQuery: String): String {
        val noQuery = pathAndQuery.substringBefore('?')
        return if (noQuery.length > 1) noQuery.trimEnd('/') else noQuery
    }

    fun isPutProgressPath(pathAndQuery: String): Boolean {
        val clean = cleanRoutePath(pathAndQuery)
        return clean == GeneratedKosyncContract.PROGRESS_PUT_PATH ||
            clean.endsWith(GeneratedKosyncContract.PROGRESS_PUT_PATH)
    }

    /**
     * Extracts a validated [WireBookHash] from a GET progress path matching
     * [GeneratedKosyncContract.PROGRESS_GET_PATH_TEMPLATE] (with optional base
     * prefix), rejecting path-traversal segments (`.` / `..`) and non-segment
     * characters while preserving original wire case.
     */
    fun extractWireDocumentFromGetProgressPath(pathAndQuery: String): WireBookHash? =
        BaseUrl.extractWireBookHashFromPath(cleanRoutePath(pathAndQuery))

    /** Lowercased [BookHash] extracted from a GET progress path, or null. */
    fun extractDocumentFromGetProgressPath(pathAndQuery: String): BookHash? =
        extractWireDocumentFromGetProgressPath(pathAndQuery)?.normalized

    /**
     * Builds the canonical upstream GET progress path directly from
     * [GeneratedKosyncContract.PROGRESS_GET_PATH_TEMPLATE]. Accepts only a
     * validated [WireBookHash], making traversal paths unconstructible.
     */
    fun buildGetProgressPath(document: WireBookHash): String =
        GeneratedKosyncContract.PROGRESS_GET_PATH_TEMPLATE
            .replace(BOOK_HASH_PLACEHOLDER, document.raw)

    /**
     * Verifies a GET /users/auth response against reference koreader-sync-server
     * (`{"authorized":"OK"}`) and Grimmory / kosync-dotnet (`{"username":"..."}`).
     */
    fun isAuthResponseValid(
        statusCode: Int,
        responseBody: String,
        expectedUsername: String
    ): Boolean {
        if (statusCode != 200) return false
        val trimmed = responseBody.trim()
        if (trimmed.isEmpty() || trimmed.startsWith("[")) return false
        return try {
            val obj = JSONObject(trimmed)
            val authorized = obj.optNonEmptyString(GeneratedKosyncContract.AUTH_OK_FIELD)
            if (authorized == GeneratedKosyncContract.AUTH_OK_VALUE) return true
            val username = obj.optNonEmptyString(GeneratedKosyncContract.AUTH_USER_FIELD)
            username != null && username == expectedUsername
        } catch (_: Exception) {
            false
        }
    }

    /**
     * Standard KOSync acknowledgement payload (`{"document":...,"timestamp":...}`)
     * accepted by KOReader, Kobalt Qt (`acknowledgesProgress`), and Kobalt Android
     * `KosyncWork` without error-looping.
     */
    fun formatPutAck(document: BookHash, timestamp: EpochSeconds): String {
        return JSONObject()
            .put(GeneratedKosyncContract.FIELD_DOCUMENT, document.value)
            .put(GeneratedKosyncContract.FIELD_TIMESTAMP, timestamp.value)
            .toString()
    }

    /**
     * Extracts a positive `"timestamp"` field from a KOSync PUT acknowledgement
     * JSON body (e.g. reference server's `{"document":...,"timestamp":1790007000}`).
     */
    fun extractResponseTimestamp(jsonText: String): EpochSeconds? {
        val trimmed = jsonText.trim()
        if (trimmed.isEmpty() || !trimmed.startsWith("{")) return null
        val obj = try {
            JSONObject(trimmed)
        } catch (_: Exception) {
            return null
        }
        return (obj.parseTimestampField(GeneratedKosyncContract.FIELD_TIMESTAMP) as? ParsedTimestamp.Valid)?.value
    }

    /**
     * Synthesizes a KOSync GET /syncs/progress/:document response from a queued
     * PUT payload so a reader can recover its own latest offline progress,
     * strictly preserving the record's original [originalTimestamp] (never
     * stamping a fresh wall-clock `now`).
     *
     * Byte-for-byte unknown-field preservation:
     * - If a valid positive `timestamp` is already present, returns [rawPutBody]
     *   completely verbatim without re-serialization.
     * - If `timestamp` is absent on a standard JSON object, splices
     *   `"timestamp":<epoch>` directly before the closing `}` after validating
     *   JSON structure, preserving every existing field (including `metadata`,
     *   arbitrary unknown fields, key order, numeric formatting, and unescaped
     *   `/` characters) byte-for-byte without `JSONObject.toString()` mangling.
     * - Falls back to `JSONObject.put` only when an explicit `"timestamp": null`
     *   must be replaced in-place (avoiding duplicate keys while still retaining
     *   all unknown keys).
     */
    fun enrichQueuedPayloadForGet(rawPutBody: String, originalTimestamp: EpochSeconds): String {
        return try {
            val tsKey = GeneratedKosyncContract.FIELD_TIMESTAMP
            val obj = JSONObject(rawPutBody)
            if (obj.parseTimestampField(tsKey) is ParsedTimestamp.Valid) {
                return rawPutBody
            }
            val tsValue = originalTimestamp.value
            if (!obj.has(tsKey)) {
                val closeIdx = rawPutBody.lastIndexOf('}')
                if (closeIdx >= 0 && rawPutBody.substring(closeIdx + 1).isBlank()) {
                    val prevNonWsIdx = (closeIdx - 1 downTo 0).firstOrNull { !rawPutBody[it].isWhitespace() }
                    val validSplice = if (obj.length() == 0) {
                        prevNonWsIdx != null && rawPutBody[prevNonWsIdx] == '{'
                    } else {
                        prevNonWsIdx != null && rawPutBody[prevNonWsIdx] != ','
                    }
                    if (validSplice) {
                        val prefix = if (obj.length() > 0) "," else ""
                        return buildString(rawPutBody.length + tsKey.length + 24) {
                            append(rawPutBody, 0, closeIdx)
                            append(prefix)
                            append('"').append(tsKey).append("\":").append(tsValue)
                            append(rawPutBody, closeIdx, rawPutBody.length)
                        }
                    }
                }
            }
            obj.put(tsKey, tsValue)
            obj.toString()
        } catch (_: Exception) {
            rawPutBody
        }
    }

    fun formatPercentLabel(percentage: ProgressFraction?): String =
        percentage?.toPercentLabel() ?: "?%"

    // -------------------------------------------------------------------------
    // Shared JSON field extraction helpers — NEVER default missing/invalid to 0
    // -------------------------------------------------------------------------

    private fun JSONObject.optNonEmptyString(key: String): String? {
        if (!has(key) || isNull(key)) return null
        val raw = opt(key)
        return (raw as? String)?.takeIf { it.isNotEmpty() }
    }

    private fun JSONObject.optFiniteDouble(key: String): Double? {
        if (!has(key) || isNull(key)) return null
        val parsed = when (val raw = opt(key)) {
            is Number -> raw.toDouble()
            is String -> raw.trim().toDoubleOrNull()
            else -> null
        }
        return parsed?.takeIf { it.isFinite() }
    }

    private fun JSONObject.parseTimestampField(key: String): ParsedTimestamp {
        if (!has(key)) return ParsedTimestamp.Absent
        if (isNull(key)) return ParsedTimestamp.Invalid("timestamp is null")
        val raw = opt(key)
        val parsed = when (raw) {
            is Number -> {
                val d = raw.toDouble()
                if (d.isFinite()) d.toLong() else null
            }
            is String -> raw.trim().toLongOrNull()
            else -> null
        } ?: return ParsedTimestamp.Invalid("timestamp '$raw' is not numeric")
        val valid = EpochSeconds.ofPositive(parsed)
            ?: return ParsedTimestamp.Invalid("timestamp $parsed must be a positive Unix epoch")
        return ParsedTimestamp.Valid(valid)
    }
}
