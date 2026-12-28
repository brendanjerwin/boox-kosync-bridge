package com.booxkosync.bridge.domain

import com.booxkosync.bridge.hash.PartialMd5Hasher
import com.booxkosync.bridge.kosync.GeneratedKosyncContract
import java.math.BigDecimal
import kotlin.math.abs

/**
 * Validated, normalized (lowercase) KOSync document hash.
 *
 * Guaranteed to be a single safe URL path segment (`^[A-Za-z0-9_.-]+$`, never
 * `.` or `..`), making path traversal and blank/sentinel document IDs
 * unrepresentable wherever [BookHash] is required.
 */
@JvmInline
value class BookHash private constructor(val value: String) {
    fun shortLabel(): String = "${value.take(8)}…"

    override fun toString(): String = value

    companion object {
        internal val SAFE_SEGMENT_REGEX = Regex("""^[A-Za-z0-9_.-]+$""")

        fun parse(raw: String?): BookHash? {
            val trimmed = raw?.trim().orEmpty()
            if (trimmed.isEmpty() || trimmed == "." || trimmed == ".." || !SAFE_SEGMENT_REGEX.matches(trimmed)) {
                return null
            }
            return BookHash(trimmed.lowercase())
        }

        internal fun fromValidatedLowercase(lower: String): BookHash = BookHash(lower)
    }
}

/**
 * Validated KOSync document hash preserving original wire case for faithful
 * upstream path reconstruction while guaranteeing traversal safety at compile time.
 */
@JvmInline
value class WireBookHash private constructor(val raw: String) {
    val normalized: BookHash
        get() = BookHash.fromValidatedLowercase(raw.lowercase())

    override fun toString(): String = raw

    companion object {
        fun parse(raw: String?): WireBookHash? {
            val trimmed = raw?.trim().orEmpty()
            if (trimmed.isEmpty() || trimmed == "." || trimmed == ".." || !BookHash.SAFE_SEGMENT_REGEX.matches(trimmed)) {
                return null
            }
            return WireBookHash(trimmed)
        }
    }
}

/**
 * Whole percentage guaranteed in `[0, 100]`.
 *
 * Distinct from [ProgressFraction] (`[0.0, 1.0]`) so fraction-vs-percent
 * unit confusion is a compile-time error.
 */
@JvmInline
value class WholePercent private constructor(val value: Int) : Comparable<WholePercent> {
    fun toLabel(): String = "$value%"

    /** Onyx reading progress text `"N/100"` clamped to `1..99` for in-progress books. */
    fun toOnyxReadingProgressText(): String = "${value.coerceIn(1, 99)}/100"

    override fun compareTo(other: WholePercent): Int = value.compareTo(other.value)

    override fun toString(): String = toLabel()

    companion object {
        fun of(raw: Int): WholePercent? = if (raw in 0..100) WholePercent(raw) else null

        internal fun fromVerified(raw: Int): WholePercent {
            require(raw in 0..100) { "Percent out of range: $raw" }
            return WholePercent(raw)
        }
    }
}

/**
 * Reading progress fraction guaranteed finite and in `[0.0, 1.0]`.
 *
 * Missing, null, non-numeric, or out-of-range wire values NEVER silently
 * default to `0.0` — [of] returns `null` for any invalid input, and valid
 * regression protection is enforced via the persisted per-document forward-only
 * baseline in [com.booxkosync.bridge.queue.ProgressBaselineStore].
 *
 * Single conversion point to [WholePercent] via [toTruncatedPercent], matching
 * Kobalt's truncation convention (`document_navigator.cpp` + `reading_progress.cpp`).
 * Uses [BigDecimal.valueOf] decimal scaling so exact fractions like `0.29`,
 * `0.57`, and `0.58` (`29/50`) do not underflow by 1% due to IEEE-754 binary64
 * multiplication (`0.58 * 100.0 == 57.99999999999999`).
 */
@JvmInline
value class ProgressFraction private constructor(val value: Double) : Comparable<ProgressFraction> {
    val isPositive: Boolean get() = value > 0.0

    fun isFinished(threshold: ProgressFraction = DEFAULT_FINISH_THRESHOLD): Boolean =
        value >= threshold.value

    fun toTruncatedPercent(): WholePercent {
        if (value <= 0.0) return WholePercent.fromVerified(0)
        val truncated = BigDecimal.valueOf(value).movePointRight(2).toInt()
        return WholePercent.fromVerified(truncated)
    }

    fun toPercentLabel(): String = toTruncatedPercent().toLabel()

    override fun compareTo(other: ProgressFraction): Int = value.compareTo(other.value)

    override fun toString(): String = value.toString()

    companion object {
        val ZERO = ProgressFraction(0.0)
        val FULL = ProgressFraction(1.0)
        val DEFAULT_FINISH_THRESHOLD = ProgressFraction(0.995)

        /**
         * Returns a [ProgressFraction] iff [raw] is finite and in `[0.0, 1.0]`.
         * Returns `null` for `< 0.0`, `> 1.0`, `NaN`, or `Infinity`.
         */
        fun of(raw: Double): ProgressFraction? {
            if (!raw.isFinite() || raw < 0.0 || raw > 1.0) return null
            return if (raw == 0.0) ZERO else ProgressFraction(raw)
        }
    }
}

/**
 * Onyx stock Books library `readingStatus` column codes (`0 = unopened, 1 = reading, 2 = finished`).
 */
enum class OnyxReadingStatus(val code: Int) {
    UNOPENED(0),
    READING(1),
    FINISHED(2);

    companion object {
        fun fromCode(code: Int): OnyxReadingStatus? =
            entries.firstOrNull { it.code == code }
    }
}

/**
 * Positive Unix epoch timestamp in whole seconds (KOSync wire unit).
 * Distinct from [EpochMillis] so seconds-vs-milliseconds confusion is a compile error.
 */
@JvmInline
value class EpochSeconds private constructor(val value: Long) : Comparable<EpochSeconds> {
    fun toMillis(): EpochMillis = EpochMillis(value * 1_000L)

    override fun compareTo(other: EpochSeconds): Int = value.compareTo(other.value)

    override fun toString(): String = value.toString()

    companion object {
        fun ofPositive(raw: Long): EpochSeconds? = if (raw > 0L) EpochSeconds(raw) else null

        internal fun ofUnchecked(raw: Long): EpochSeconds = EpochSeconds(raw)
    }
}

/**
 * Unix epoch timestamp in milliseconds (Android / Onyx `lastAccess` / SQLite unit).
 * Distinct from [EpochSeconds] so seconds-vs-milliseconds confusion is a compile error.
 */
@JvmInline
value class EpochMillis(val value: Long) : Comparable<EpochMillis> {
    fun toSeconds(): EpochSeconds = EpochSeconds.ofUnchecked(value / 1_000L)

    fun isWithin(other: EpochMillis, toleranceMs: Long): Boolean =
        abs(value - other.value) <= toleranceMs

    override fun compareTo(other: EpochMillis): Int = value.compareTo(other.value)

    override fun toString(): String = value.toString()

    companion object {
        val ZERO = EpochMillis(0L)

        fun now(): EpochMillis = EpochMillis(System.currentTimeMillis())
    }
}

/**
 * Non-blank KOSync device identifier (`device_id` wire field).
 */
@JvmInline
value class DeviceId private constructor(val value: String) {
    override fun toString(): String = value

    companion object {
        fun ofOrNull(raw: String?): DeviceId? {
            val trimmed = raw?.trim().orEmpty()
            return if (trimmed.isNotEmpty()) DeviceId(trimmed) else null
        }
    }
}

/**
 * Validated 32-character lowercase hex MD5 KOSync authentication key (`x-auth-key`).
 *
 * Makes passing a plaintext password where an MD5 key is expected a compile-time
 * error, and redacts itself in [toString] so accidental string interpolation in
 * logs or diagnostics can never leak the key.
 */
@JvmInline
value class KosyncAuthKey private constructor(val hex: String) {
    override fun toString(): String = "KosyncAuthKey(***)"

    companion object {
        private val HEX_32_REGEX = Regex("""^[0-9a-fA-F]{32}$""")

        fun fromPlaintextPassword(password: String): KosyncAuthKey =
            KosyncAuthKey(PartialMd5Hasher.md5Hex(password))

        fun parseHex(raw: String?): KosyncAuthKey? {
            val trimmed = raw?.trim().orEmpty()
            return if (HEX_32_REGEX.matches(trimmed)) {
                KosyncAuthKey(trimmed.lowercase())
            } else {
                null
            }
        }
    }
}

/**
 * Validated TCP port for the local loopback proxy listener.
 */
@JvmInline
value class ListenPort private constructor(val value: Int) {
    override fun toString(): String = value.toString()

    companion object {
        const val MIN_USER_PORT = 1024
        const val MAX_USER_PORT = 65535
        val DEFAULT = ListenPort(8080)

        fun parseUserPort(raw: Int): ListenPort? =
            if (raw in MIN_USER_PORT..MAX_USER_PORT) ListenPort(raw) else null

        fun parseUserPort(raw: String): ListenPort? =
            raw.trim().toIntOrNull()?.let { parseUserPort(it) }

        /** Explicit ephemeral port `0` for OS-assigned loopback test bindings. */
        fun ephemeral(): ListenPort = ListenPort(0)
    }
}

/**
 * Validated `(host, port)` TCP endpoint derived from a [BaseUrl].
 *
 * Explicit ports are validated strictly in `1..65535` (no silent fallback to
 * 80/443 on malformed ports); omitted ports resolve to the RFC 9110 standard
 * scheme port (`80` for `http`, `443` for `https`).
 */
data class ServerEndpoint(
    val host: String,
    val port: Int
) {
    init {
        require(host.isNotBlank()) { "Endpoint host must not be blank" }
        require(port in 1..65535) { "Endpoint port out of range: $port" }
    }

    override fun toString(): String = if (host.contains(':')) "[$host]:$port" else "$host:$port"
}

sealed class BaseUrlParseResult {
    data object Empty : BaseUrlParseResult()
    data class Invalid(val reason: String) : BaseUrlParseResult()
    data class Valid(
        val url: BaseUrl,
        /** True only when protocol-level normalization stripped a pasted endpoint suffix or query/fragment. */
        val wasNormalized: Boolean
    ) : BaseUrlParseResult()
}

/**
 * Normalized, scheme-validated upstream KOSync server base URL.
 *
 * Strictly server-brand-agnostic: strips only whitespace, query/fragment,
 * trailing slashes, and accidentally pasted KOSync protocol endpoint suffixes
 * (`/users/auth`, `/users/create`, `/syncs/progress`, `/syncs/progress/<doc>`,
 * `/healthcheck`). Never rewrites arbitrary server paths or probes brands.
 */
@JvmInline
value class BaseUrl private constructor(val value: String) {
    val isCleartextHttp: Boolean
        get() = value.startsWith("http://", ignoreCase = true)

    val endpoint: ServerEndpoint
        get() = parseEndpoint(value)
            ?: error("Invariant violated: BaseUrl '$value' has no valid ServerEndpoint")

    fun resolve(pathAndQuery: String): String {
        val cleanPath = if (pathAndQuery.startsWith("/")) pathAndQuery else "/$pathAndQuery"
        return "$value$cleanPath"
    }

    override fun toString(): String = value

    companion object {
        private const val BOOK_HASH_PLACEHOLDER = "{bookHash}"
        private const val DEFAULT_HTTP_PORT = 80
        private const val DEFAULT_HTTPS_PORT = 443
        private val PROGRESS_GET_PREFIX: String =
            GeneratedKosyncContract.PROGRESS_GET_PATH_TEMPLATE.substringBefore(BOOK_HASH_PLACEHOLDER)
        private val PROGRESS_GET_SUFFIX: String =
            GeneratedKosyncContract.PROGRESS_GET_PATH_TEMPLATE.substringAfter(BOOK_HASH_PLACEHOLDER)

        private val EXACT_ENDPOINT_SUFFIXES = listOf(
            GeneratedKosyncContract.AUTH_PATH,
            GeneratedKosyncContract.CREATE_PATH,
            GeneratedKosyncContract.PROGRESS_PUT_PATH,
            GeneratedKosyncContract.HEALTHCHECK_PATH
        )

        fun parse(raw: String): BaseUrlParseResult {
            val rawTrimmed = raw.trim()
            if (rawTrimmed.isEmpty()) return BaseUrlParseResult.Empty

            if (!rawTrimmed.startsWith("http://", ignoreCase = true) &&
                !rawTrimmed.startsWith("https://", ignoreCase = true)
            ) {
                return BaseUrlParseResult.Invalid("Upstream URL must start with https:// or http://")
            }

            val stripped = rawTrimmed.substringBefore('?').substringBefore('#').trimEnd('/')
            if (stripped.any { it.isWhitespace() }) {
                return BaseUrlParseResult.Invalid("Upstream URL must not contain whitespace")
            }

            val schemeIdx = stripped.indexOf("://")
            if (schemeIdx < 0) {
                return BaseUrlParseResult.Invalid("Upstream URL must include a host name")
            }
            val authorityEnd = stripped.indexOf('/', schemeIdx + 3).let { if (it < 0) stripped.length else it }
            val authority = stripped.substring(schemeIdx + 3, authorityEnd)
            val endpointError = validateAuthority(
                authority = authority,
                isHttp = stripped.startsWith("http://", ignoreCase = true)
            )
            if (endpointError != null) {
                return BaseUrlParseResult.Invalid(endpointError)
            }

            val normalized = stripPastedKosyncEndpoint(stripped, schemeIdx)
            val rawWithoutTrailingSlash = rawTrimmed.trimEnd('/')
            return BaseUrlParseResult.Valid(
                url = BaseUrl(normalized),
                wasNormalized = normalized != rawWithoutTrailingSlash
            )
        }

        internal fun parseEndpoint(url: String): ServerEndpoint? {
            val isHttp = url.startsWith("http://", ignoreCase = true)
            val isHttps = url.startsWith("https://", ignoreCase = true)
            if (!isHttp && !isHttps) return null
            val schemeIdx = url.indexOf("://")
            if (schemeIdx < 0) return null
            val authorityEnd = url.indexOf('/', schemeIdx + 3).let { if (it < 0) url.length else it }
            val authority = url.substring(schemeIdx + 3, authorityEnd)
            return parseAuthority(authority, isHttp)
        }

        private fun validateAuthority(authority: String, isHttp: Boolean): String? {
            if (authority.isEmpty() || authority.startsWith(":")) {
                return "Upstream URL must include a host name"
            }
            if (authority.contains('@')) {
                return "Upstream URL must not embed credentials in authority"
            }
            if (parseAuthority(authority, isHttp) == null) {
                return "Upstream URL has an invalid host or port (port must be 1–65535)"
            }
            return null
        }

        private fun parseAuthority(authority: String, isHttp: Boolean): ServerEndpoint? {
            if (authority.isEmpty() || authority.contains('@')) return null
            val defaultPort = if (isHttp) DEFAULT_HTTP_PORT else DEFAULT_HTTPS_PORT

            if (authority.startsWith("[")) {
                val closeIdx = authority.indexOf(']')
                if (closeIdx <= 1) return null
                val host = authority.substring(1, closeIdx)
                if (host.isBlank()) return null
                val rest = authority.substring(closeIdx + 1)
                val port = when {
                    rest.isEmpty() -> defaultPort
                    rest.startsWith(":") -> parseExplicitPort(rest.substring(1)) ?: return null
                    else -> return null
                }
                return ServerEndpoint(host, port)
            }

            val colonIdx = authority.indexOf(':')
            if (colonIdx < 0) {
                return ServerEndpoint(authority, defaultPort)
            }
            // Reject multiple colons outside brackets (unbracketed IPv6 or malformed authority).
            if (authority.indexOf(':', colonIdx + 1) >= 0) return null
            val host = authority.substring(0, colonIdx)
            if (host.isBlank()) return null
            val port = parseExplicitPort(authority.substring(colonIdx + 1)) ?: return null
            return ServerEndpoint(host, port)
        }

        private fun parseExplicitPort(raw: String): Int? {
            if (raw.isEmpty() || raw.length > 5 || !raw.all { it in '0'..'9' }) return null
            if (raw.length > 1 && raw[0] == '0') return null
            val parsed = raw.toIntOrNull() ?: return null
            return if (parsed in 1..65535) parsed else null
        }

        fun parseOrNull(raw: String?): BaseUrl? {
            if (raw.isNullOrBlank()) return null
            return (parse(raw) as? BaseUrlParseResult.Valid)?.url
        }

        internal fun stripPastedKosyncEndpoint(trimmedUrl: String, schemeIdx: Int): String {
            val pathStart = if (schemeIdx >= 0) trimmedUrl.indexOf('/', schemeIdx + 3) else -1
            if (pathStart < 0) return trimmedUrl

            val origin = trimmedUrl.substring(0, pathStart)
            var path = trimmedUrl.substring(pathStart)

            for (suffix in EXACT_ENDPOINT_SUFFIXES) {
                if (path.endsWith(suffix)) {
                    path = path.removeSuffix(suffix)
                    return (origin + path).trimEnd('/')
                }
            }

            // Strip pasted GET progress URLs like .../syncs/progress/<hash>
            val doc = extractWireBookHashFromPath(path)
            if (doc != null) {
                val fullGetSuffix = GeneratedKosyncContract.PROGRESS_GET_PATH_TEMPLATE
                    .replace(BOOK_HASH_PLACEHOLDER, doc.raw)
                if (path.endsWith(fullGetSuffix)) {
                    path = path.removeSuffix(fullGetSuffix)
                    return (origin + path).trimEnd('/')
                }
            }

            return trimmedUrl
        }

        internal fun extractWireBookHashFromPath(cleanPath: String): WireBookHash? {
            if (PROGRESS_GET_SUFFIX.isNotEmpty() && !cleanPath.endsWith(PROGRESS_GET_SUFFIX)) {
                return null
            }
            val withoutSuffix = if (PROGRESS_GET_SUFFIX.isNotEmpty()) {
                cleanPath.removeSuffix(PROGRESS_GET_SUFFIX)
            } else {
                cleanPath
            }
            val idx = withoutSuffix.lastIndexOf(PROGRESS_GET_PREFIX)
            if (idx < 0) return null
            val candidate = withoutSuffix.substring(idx + PROGRESS_GET_PREFIX.length)
            return WireBookHash.parse(candidate)
        }
    }
}

/**
 * Shared HTTP reason phrases used by both the local loopback HTTP wire codec
 * and the OkHttp upstream client (single source of truth).
 */
object HttpStatus {
    fun reasonPhrase(code: Int): String = when (code) {
        200 -> "OK"
        201 -> "Created"
        204 -> "No Content"
        301 -> "Moved Permanently"
        302 -> "Found"
        400 -> "Bad Request"
        401 -> "Unauthorized"
        403 -> "Forbidden"
        404 -> "Not Found"
        405 -> "Method Not Allowed"
        412 -> "Precondition Failed"
        413 -> "Payload Too Large"
        422 -> "Unprocessable Entity"
        429 -> "Too Many Requests"
        500 -> "Internal Server Error"
        502 -> "Bad Gateway"
        503 -> "Service Unavailable"
        504 -> "Gateway Timeout"
        else -> "Status"
    }
}
