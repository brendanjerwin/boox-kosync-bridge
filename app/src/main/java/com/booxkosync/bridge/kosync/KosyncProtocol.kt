package com.booxkosync.bridge.kosync

import org.json.JSONObject
import kotlin.math.roundToInt

/**
 * Standard KOSync wire protocol helpers and percentage-to-Onyx mapping.
 *
 * All counterparty wire constants (paths, headers, Accept value, auth/create/
 * healthcheck body shapes, progress DTO field names) alias [GeneratedKosyncContract],
 * which is deterministically generated from pinned Grimmory, KOReader,
 * koreader-sync-server, and Kobalt sources (`tools/generate_contract.py`).
 */
object KosyncProtocol {

    const val HEADER_AUTH_USER = GeneratedKosyncContract.HEADER_USER
    const val HEADER_AUTH_KEY = GeneratedKosyncContract.HEADER_KEY
    const val HEADER_ACCEPT = "Accept"
    const val ACCEPT_V1 = GeneratedKosyncContract.ACCEPT_V1
    const val CONTENT_TYPE_JSON = "application/json; charset=utf-8"

    private const val BOOK_HASH_PLACEHOLDER = "{bookHash}"
    private val PROGRESS_GET_PREFIX: String =
        GeneratedKosyncContract.PROGRESS_GET_PATH_TEMPLATE.substringBefore(BOOK_HASH_PLACEHOLDER)
    private val PROGRESS_GET_SUFFIX: String =
        GeneratedKosyncContract.PROGRESS_GET_PATH_TEMPLATE.substringAfter(BOOK_HASH_PLACEHOLDER)

    // Safe single path segment for a KOSync document hash (rejects traversal,
    // slashes, query/fragment delimiters, whitespace, and control chars).
    private val SAFE_DOCUMENT_ID_REGEX = Regex("""^[A-Za-z0-9_.-]+$""")

    /**
     * The single Accept-header rule for upstream requests: carry the local
     * client's Accept when it sent one, otherwise the KOSync v1 default.
     * Every upstream path (Test, engine, flusher) resolves Accept here —
     * the transport deliberately does not guess (v0.1.0's forwarder had a
     * second, hand-written path-matching fallback for this).
     */
    fun acceptHeader(presented: String?): String {
        return presented?.takeIf { it.isNotBlank() } ?: ACCEPT_V1
    }

    /**
     * Success body for the LOCAL /users/auth endpoint.
     *
     * The proxy accepts ANY credentials from local clients (see the security
     * note on KosyncProxyEngine and LoopbackProxyServer): the listener binds
     * 127.0.0.1 only, on a single-user device, so the presented pair is never
     * validated and never forwarded upstream. The body carries both shapes
     * KOSync clients accept (extracted into [GeneratedKosyncContract]): the
     * reference server's `{"authorized":"OK"}` and Grimmory's `{"username":...}`.
     * Never echoes configured upstream credentials — only what the local
     * client presented (or empty string if omitted).
     */
    fun localAuthSuccessBody(presentedUsername: String?): String {
        val obj = JSONObject()
        obj.put(GeneratedKosyncContract.AUTH_OK_FIELD, GeneratedKosyncContract.AUTH_OK_VALUE)
        obj.put(GeneratedKosyncContract.AUTH_USER_FIELD, presentedUsername?.takeIf { it.isNotBlank() } ?: "")
        return obj.toString()
    }

    /**
     * Success body for the LOCAL /users/create endpoint (answered locally for
     * the same accept-any reason as /users/auth; nothing is created and
     * nothing is forwarded — Grimmory has registration disabled).
     */
    fun localCreateSuccessBody(username: String?): String {
        val obj = JSONObject()
        obj.put(GeneratedKosyncContract.AUTH_USER_FIELD, username?.takeIf { it.isNotBlank() } ?: "")
        return obj.toString()
    }

    /** Success body for the LOCAL /healthcheck endpoint. */
    fun localHealthcheckBody(): String {
        val obj = JSONObject()
        obj.put(
            GeneratedKosyncContract.HEALTHCHECK_STATE_FIELD,
            GeneratedKosyncContract.HEALTHCHECK_STATE_VALUE
        )
        return obj.toString()
    }

    /** True when a cleaned route path is the KOSync auth-check route. */
    fun isUsersAuthRoute(cleanPath: String): Boolean {
        return cleanPath == GeneratedKosyncContract.AUTH_PATH ||
            cleanPath.endsWith(GeneratedKosyncContract.AUTH_PATH)
    }

    /** True when a cleaned route path is the KOSync user-create route. */
    fun isUsersCreateRoute(cleanPath: String): Boolean {
        return cleanPath == GeneratedKosyncContract.CREATE_PATH ||
            cleanPath.endsWith(GeneratedKosyncContract.CREATE_PATH)
    }

    /** True when a cleaned route path is the KOSync healthcheck route. */
    fun isHealthcheckRoute(cleanPath: String): Boolean {
        return cleanPath == GeneratedKosyncContract.HEALTHCHECK_PATH ||
            cleanPath.endsWith(GeneratedKosyncContract.HEALTHCHECK_PATH)
    }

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

        val rawDoc = if (!obj.isNull(GeneratedKosyncContract.FIELD_DOCUMENT)) {
            obj.optString(GeneratedKosyncContract.FIELD_DOCUMENT, "")
        } else {
            ""
        }
        val document = rawDoc.trim().ifEmpty { fallbackDocument?.trim().orEmpty() }.lowercase()
        if (document.isEmpty()) {
            return null
        }

        val percentage: Double? = if (!obj.isNull(GeneratedKosyncContract.FIELD_PERCENTAGE) && obj.has(GeneratedKosyncContract.FIELD_PERCENTAGE)) {
            val raw = obj.opt(GeneratedKosyncContract.FIELD_PERCENTAGE)
            val parsed = when (raw) {
                is Number -> raw.toDouble()
                is String -> raw.toDoubleOrNull()
                else -> null
            }
            parsed?.takeIf { it.isFinite() && it >= 0.0 && it <= 1.0 }
        } else {
            null
        }

        val progress = if (!obj.isNull(GeneratedKosyncContract.FIELD_PROGRESS) && obj.has(GeneratedKosyncContract.FIELD_PROGRESS)) {
            obj.optString(GeneratedKosyncContract.FIELD_PROGRESS).takeIf { it.isNotEmpty() }
        } else {
            null
        }

        val device = if (!obj.isNull(GeneratedKosyncContract.FIELD_DEVICE) && obj.has(GeneratedKosyncContract.FIELD_DEVICE)) {
            obj.optString(GeneratedKosyncContract.FIELD_DEVICE).takeIf { it.isNotEmpty() }
        } else {
            null
        }

        val deviceId = if (!obj.isNull(GeneratedKosyncContract.FIELD_DEVICE_ID) && obj.has(GeneratedKosyncContract.FIELD_DEVICE_ID)) {
            obj.optString(GeneratedKosyncContract.FIELD_DEVICE_ID).takeIf { it.isNotEmpty() }
        } else {
            null
        }

        val timestampSeconds: Long? = if (!obj.isNull(GeneratedKosyncContract.FIELD_TIMESTAMP) && obj.has(GeneratedKosyncContract.FIELD_TIMESTAMP)) {
            val raw = obj.opt(GeneratedKosyncContract.FIELD_TIMESTAMP)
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

    private val DISCOVERY_TITLE_REGEX = Regex(
        """<title>\s*(${Regex.escape(GeneratedKosyncContract.GRIMMORY_HTML_TITLE)}|${Regex.escape(GeneratedKosyncContract.BOOKORBIT_HTML_TITLE)})\s*</title>""",
        RegexOption.IGNORE_CASE
    )

    private val KNOWN_API_DISCOVERY_SUFFIXES = listOf(
        GeneratedKosyncContract.ROUTE_PREFIX,
        GeneratedKosyncContract.BOOKORBIT_ROUTE_PREFIX,
        "/api/v1",
        "/api"
    )

    /**
     * Normalizes a user-supplied KOSync server base URL: trims whitespace and
     * trailing slashes, and strips any accidentally pasted KOSync endpoint
     * suffix (`/users/auth`, `/users/create`, `/syncs/progress`,
     * `/syncs/progress/<doc>`, `/healthcheck`).
     *
     * Remains 100% generic: never appends a server-specific prefix like
     * `/api/koreader` blindly.
     */
    fun normalizeBaseUrl(rawUrl: String): String {
        val trimmed = rawUrl.trim().substringBefore('?').substringBefore('#').trimEnd('/')
        if (trimmed.isEmpty()) return ""

        val schemeIdx = trimmed.indexOf("://")
        val pathStart = if (schemeIdx >= 0) trimmed.indexOf('/', schemeIdx + 3) else -1
        if (pathStart < 0) return trimmed

        val origin = trimmed.substring(0, pathStart)
        var path = trimmed.substring(pathStart)

        val exactEndpointSuffixes = listOf(
            GeneratedKosyncContract.AUTH_PATH,
            GeneratedKosyncContract.CREATE_PATH,
            GeneratedKosyncContract.PROGRESS_PUT_PATH,
            GeneratedKosyncContract.HEALTHCHECK_PATH
        )
        for (suffix in exactEndpointSuffixes) {
            if (path.endsWith(suffix)) {
                path = path.removeSuffix(suffix)
                return (origin + path).trimEnd('/')
            }
        }

        // Also strip pasted GET progress URLs like .../syncs/progress/<hash>
        val rawDoc = extractRawDocumentFromGetProgressPath(path)
        if (rawDoc != null) {
            val fullGetSuffix = buildGetProgressPath(rawDoc)
            if (path.endsWith(fullGetSuffix)) {
                path = path.removeSuffix(fullGetSuffix)
                return (origin + path).trimEnd('/')
            }
        }

        return trimmed
    }

    /**
     * Derives candidate same-origin web-root base URLs to probe during
     * credential-free endpoint discovery (mirroring Kobalt's `discoverServer`).
     *
     * Strips known API path suffixes (`/api/koreader`, `/api/v1/koreader`,
     * `/api/v1`, `/api`) so e.g. `https://host/api/v1` probes `https://host/`
     * and `https://host/books/api/v1` probes `https://host/books/` then
     * `https://host/`. Always preserves exact `scheme://host[:port]`.
     */
    fun discoveryRootCandidates(normalizedBaseUrl: String): List<String> {
        val clean = normalizeBaseUrl(normalizedBaseUrl)
        val schemeIdx = clean.indexOf("://")
        if (schemeIdx < 0) return emptyList()
        val pathStart = clean.indexOf('/', schemeIdx + 3)
        val origin = if (pathStart >= 0) clean.substring(0, pathStart) else clean
        var path = if (pathStart >= 0) clean.substring(pathStart) else ""

        for (suffix in KNOWN_API_DISCOVERY_SUFFIXES) {
            if (path.equals(suffix, ignoreCase = true) || path.endsWith(suffix, ignoreCase = true)) {
                path = path.substring(0, path.length - suffix.length)
                break
            }
        }

        val candidates = LinkedHashSet<String>()
        val strippedRoot = (origin + path).trimEnd('/')
        if (strippedRoot.isNotEmpty()) candidates.add(strippedRoot)
        candidates.add(origin)
        return candidates.toList()
    }

    /**
     * Parses a credential-free root HTML page for known KOSync-hosting server
     * `<title>` signatures (generated from Grimmory + Kobalt sources) and
     * returns the matching KOSync route prefix, or null for generic servers.
     */
    fun parseDiscoveredRoutePrefixFromHtml(html: String): String? {
        val brand = DISCOVERY_TITLE_REGEX.find(html)?.groupValues?.getOrNull(1) ?: return null
        return when {
            brand.equals(GeneratedKosyncContract.GRIMMORY_HTML_TITLE, ignoreCase = true) ->
                GeneratedKosyncContract.ROUTE_PREFIX
            brand.equals(GeneratedKosyncContract.BOOKORBIT_HTML_TITLE, ignoreCase = true) ->
                GeneratedKosyncContract.BOOKORBIT_ROUTE_PREFIX
            else -> null
        }
    }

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
        return clean == GeneratedKosyncContract.PROGRESS_PUT_PATH ||
            clean.endsWith(GeneratedKosyncContract.PROGRESS_PUT_PATH)
    }

    /**
     * Extracts the raw document ID segment from a GET progress path matching
     * [GeneratedKosyncContract.PROGRESS_GET_PATH_TEMPLATE] (with optional base
     * prefix), rejecting path-traversal segments (`.` / `..`) and non-segment
     * characters. Preserves original case for upstream wire reconstruction.
     */
    fun extractRawDocumentFromGetProgressPath(pathAndQuery: String): String? {
        val clean = cleanRoutePath(pathAndQuery)
        if (PROGRESS_GET_SUFFIX.isNotEmpty() && !clean.endsWith(PROGRESS_GET_SUFFIX)) {
            return null
        }
        val withoutSuffix = if (PROGRESS_GET_SUFFIX.isNotEmpty()) {
            clean.removeSuffix(PROGRESS_GET_SUFFIX)
        } else {
            clean
        }
        val idx = withoutSuffix.lastIndexOf(PROGRESS_GET_PREFIX)
        if (idx < 0) return null
        val doc = withoutSuffix.substring(idx + PROGRESS_GET_PREFIX.length)
        if (doc.isEmpty() || doc == "." || doc == ".." || !SAFE_DOCUMENT_ID_REGEX.matches(doc)) {
            return null
        }
        return doc
    }

    /** Lowercased document hash extracted from a GET progress path, or null. */
    fun extractDocumentFromGetProgressPath(pathAndQuery: String): String? {
        return extractRawDocumentFromGetProgressPath(pathAndQuery)?.lowercase()
    }

    /**
     * Builds the canonical upstream GET progress path directly from
     * [GeneratedKosyncContract.PROGRESS_GET_PATH_TEMPLATE].
     */
    fun buildGetProgressPath(document: String): String {
        return GeneratedKosyncContract.PROGRESS_GET_PATH_TEMPLATE
            .replace(BOOK_HASH_PLACEHOLDER, document)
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
            val okField = GeneratedKosyncContract.AUTH_OK_FIELD
            val authorized = if (!obj.isNull(okField)) obj.optString(okField, "") else ""
            if (authorized == GeneratedKosyncContract.AUTH_OK_VALUE) return true
            val userField = GeneratedKosyncContract.AUTH_USER_FIELD
            val username = if (!obj.isNull(userField)) obj.optString(userField, "") else ""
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
        obj.put(GeneratedKosyncContract.FIELD_DOCUMENT, document)
        obj.put(GeneratedKosyncContract.FIELD_TIMESTAMP, timestampSeconds)
        return obj.toString()
    }

    /**
     * Synthesizes a KOSync GET /syncs/progress/:document response from a queued
     * PUT payload so a reader can recover its own latest offline progress.
     */
    fun enrichQueuedPayloadForGet(rawPutBody: String, createdAtMs: Long): String {
        return try {
            val obj = JSONObject(rawPutBody)
            if (!obj.has(GeneratedKosyncContract.FIELD_TIMESTAMP) || obj.isNull(GeneratedKosyncContract.FIELD_TIMESTAMP)) {
                obj.put(GeneratedKosyncContract.FIELD_TIMESTAMP, createdAtMs / 1000L)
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
}
