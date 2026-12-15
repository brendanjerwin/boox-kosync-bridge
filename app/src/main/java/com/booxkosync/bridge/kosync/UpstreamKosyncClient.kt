package com.booxkosync.bridge.kosync

import com.booxkosync.bridge.data.BridgeConfig
import com.booxkosync.bridge.data.BridgeConfigProvider
import okhttp3.ConnectionPool
import okhttp3.MediaType.Companion.toMediaTypeOrNull
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import java.io.IOException
import java.util.concurrent.TimeUnit

/**
 * Typed outbound KOSync request.
 *
 * Deliberately carries NO generic header map and NO credential fields.
 * Callers can specify only the HTTP method, canonical KOSync path, Accept
 * value, Content-Type, and optional body. Upstream authentication is applied
 * exclusively inside [OkHttpUpstreamForwarder] from its [BridgeConfigProvider].
 *
 * This makes the v0.1.0 Bug 2 class — local client credentials crossing the
 * trust boundary to upstream — unexpressible in the type system: sync paths
 * (proxy engine, queue flusher) cannot pass presented credentials or arbitrary
 * headers to [UpstreamForwarder.forward]. See POSTMORTEM.md.
 */
data class UpstreamRequest(
    val method: String,
    val pathAndQuery: String,
    val accept: String = KosyncProtocol.ACCEPT_V1,
    val contentType: String? = null,
    val body: ByteArray? = null
)

sealed class UpstreamOutcome {
    data class HttpResponse(
        val statusCode: Int,
        val statusMessage: String,
        val contentType: String?,
        val headers: List<Pair<String, String>>,
        val body: ByteArray
    ) : UpstreamOutcome()

    data class NetworkError(
        val message: String,
        val cause: Throwable? = null
    ) : UpstreamOutcome()
}

sealed class AuthTestResult {
    data class Success(
        val detail: String,
        /** Non-null when normalization or discovery resolved a different canonical base URL. */
        val resolvedBaseUrl: String? = null
    ) : AuthTestResult()

    data class Failure(
        val message: String,
        /** Non-null when discovery identified a different canonical base URL on the same origin. */
        val suggestedBaseUrl: String? = null
    ) : AuthTestResult()
}

interface UpstreamForwarder {
    fun forward(request: UpstreamRequest): UpstreamOutcome
}

/**
 * File-private wire credentials type.
 *
 * Because this class is `private` to `UpstreamKosyncClient.kt`, no sync path
 * anywhere in the app can instantiate ad-hoc credentials or invoke the
 * transport with presented headers. Sync traffic obtains credentials solely
 * inside [OkHttpUpstreamForwarder.forward] from [BridgeConfigProvider]; the
 * settings Test button uses [OkHttpUpstreamForwarder.verifyCredentials], which
 * calls the exact same private [execute] request builder for GET /users/auth
 * only.
 */
private class WireCredentials private constructor(
    val username: String,
    val authKey: String
) {
    companion object {
        fun fromConfig(config: BridgeConfig): WireCredentials? {
            return if (config.username.isNotBlank() && config.authKey.isNotBlank()) {
                WireCredentials(config.username, config.authKey)
            } else {
                null
            }
        }

        fun forAuthTest(username: String, authKey: String): WireCredentials? {
            return if (username.isNotBlank() && authKey.isNotBlank()) {
                WireCredentials(username, authKey)
            } else {
                null
            }
        }
    }
}

/**
 * OkHttp-backed upstream KOSync transport.
 *
 * Structural guarantees (see POSTMORTEM.md):
 * - Reads upstream base URL and credentials exclusively from [configProvider]
 *   on every [forward] call — callers cannot inject credentials or arbitrary
 *   headers into [UpstreamRequest].
 * - [verifyCredentials] routes through the exact same private [execute] helper
 *   as [forward], so the Test button and sync paths cannot diverge on URL
 *   joining, generated auth header names, Accept header, or redirect policy.
 * - Never follows HTTP redirects (prevents credential leakage to redirect targets).
 * - Short idle connection pool TTL so sockets close promptly after a sync burst.
 */
class OkHttpUpstreamForwarder(
    private val configProvider: BridgeConfigProvider,
    private val client: OkHttpClient = defaultClient()
) : UpstreamForwarder {

    override fun forward(request: UpstreamRequest): UpstreamOutcome {
        val config = configProvider.getConfig()
        return execute(
            client = client,
            baseUrl = config.upstreamUrl,
            request = request,
            auth = WireCredentials.fromConfig(config)
        )
    }

    companion object {
        private val HOP_BY_HOP_RESPONSE_HEADERS = setOf(
            "connection",
            "keep-alive",
            "proxy-authenticate",
            "proxy-authorization",
            "te",
            "trailers",
            "transfer-encoding",
            "upgrade",
            "content-length"
        )

        private const val DISCOVERY_TIMEOUT_MS = 1_500L
        private const val MAX_DISCOVERY_BYTES = 128 * 1024L

        /**
         * Credential-free, same-origin KOSync endpoint discovery (mirroring
         * Kobalt's `Transport::discoverServer`).
         *
         * Probes `<root>/` with `Accept: text/html`, NO auth headers, NO cookies,
         * NO redirects, a 1.5s timeout, and a 128 KiB read cap. If the page
         * identifies a known KOSync host (e.g. `<title>Grimmory</title>` →
         * `/api/koreader`, `<title>BookOrbit</title>` → `/api/v1/koreader`),
         * returns the resolved same-origin base URL; otherwise returns null so
         * generic KOSync servers are left untouched.
         */
        fun discoverKosyncEndpoint(
            enteredUrl: String,
            client: OkHttpClient = defaultClient()
        ): String? {
            val normalized = KosyncProtocol.normalizeBaseUrl(enteredUrl)
            if (normalized.isEmpty()) return null

            // Official reference server needs no HTML probe.
            val lower = normalized.lowercase()
            if (lower == "https://sync.koreader.rocks" || lower == "https://sync.koreader.rocks:443") {
                return null
            }

            val probeClient = client.newBuilder()
                .followRedirects(false)
                .followSslRedirects(false)
                .connectTimeout(DISCOVERY_TIMEOUT_MS, TimeUnit.MILLISECONDS)
                .readTimeout(DISCOVERY_TIMEOUT_MS, TimeUnit.MILLISECONDS)
                .writeTimeout(DISCOVERY_TIMEOUT_MS, TimeUnit.MILLISECONDS)
                .build()

            for (root in KosyncProtocol.discoveryRootCandidates(normalized)) {
                val probeUrl = "$root/"
                val request = try {
                    Request.Builder()
                        .url(probeUrl)
                        .get()
                        .header("Accept", "text/html")
                        .build()
                } catch (_: IllegalArgumentException) {
                    continue
                }

                val html = try {
                    probeClient.newCall(request).execute().use { response ->
                        if (response.code != 200) return@use null
                        val source = response.body?.source() ?: return@use null
                        source.request(MAX_DISCOVERY_BYTES)
                        val bytes = source.buffer.clone().readByteArray(
                            minOf(source.buffer.size, MAX_DISCOVERY_BYTES)
                        )
                        bytes.toString(Charsets.UTF_8)
                    }
                } catch (_: Exception) {
                    null
                } ?: continue

                val prefix = KosyncProtocol.parseDiscoveredRoutePrefixFromHtml(html)
                if (prefix != null) {
                    return KosyncProtocol.normalizeBaseUrl("$root$prefix")
                }
            }
            return null
        }

        /**
         * Verifies candidate upstream URL + KOSync credentials via GET /users/auth.
         *
         * Routes through the exact same private [execute] builder used by
         * [OkHttpUpstreamForwarder.forward] so Test and sync paths cannot
         * diverge.
         *
         * If the direct GET `<normalized>/users/auth` does not return a valid
         * KOSync auth response (for example, the user entered a server root
         * hitting an SPA HTML fallback, or `/api/v1` hitting Grimmory's JWT
         * filter and getting a deceptive 401), performs credential-free
         * same-origin endpoint discovery via [discoverKosyncEndpoint] and
         * retries once at the discovered KOSync endpoint on the same origin.
         */
        fun verifyCredentials(
            baseUrl: String,
            username: String,
            authKey: String,
            client: OkHttpClient = defaultClient()
        ): AuthTestResult {
            if (baseUrl.isBlank()) return AuthTestResult.Failure("Upstream URL is empty")
            if (username.isBlank()) return AuthTestResult.Failure("Username is empty")
            if (authKey.isBlank()) return AuthTestResult.Failure("KOReader-sync password is not set")

            val credentials = WireCredentials.forAuthTest(username, authKey)
                ?: return AuthTestResult.Failure("Username and KOReader-sync password are required")

            val rawTrimmed = baseUrl.trim().trimEnd('/')
            val normalized = KosyncProtocol.normalizeBaseUrl(baseUrl)
            val normalizedChanged = normalized.isNotEmpty() && normalized != rawTrimmed

            val initialOutcome = executeAuthCheck(client, normalized, credentials)
            if (isValidAuthOutcome(initialOutcome, username)) {
                return AuthTestResult.Success(
                    detail = if (normalizedChanged) {
                        "Authenticated (HTTP 200) — normalized endpoint to $normalized"
                    } else {
                        "Authenticated (HTTP 200)"
                    },
                    resolvedBaseUrl = normalized.takeIf { normalizedChanged }
                )
            }

            // Direct auth did not succeed (e.g. SPA HTML on server root, 404/405,
            // or deceptive 401 on a non-KOSync /api/v1 JWT route). Never probe on
            // redirects (3xx) or transient server errors (5xx/429).
            if (initialOutcome is UpstreamOutcome.HttpResponse &&
                shouldAttemptEndpointDiscovery(initialOutcome.statusCode)
            ) {
                val discovered = discoverKosyncEndpoint(normalized, client)
                if (discovered != null && discovered != normalized) {
                    val retryOutcome = executeAuthCheck(client, discovered, credentials)
                    if (isValidAuthOutcome(retryOutcome, username)) {
                        return AuthTestResult.Success(
                            detail = "Authenticated (HTTP 200) — resolved endpoint to $discovered",
                            resolvedBaseUrl = discovered
                        )
                    }
                    val failureMsg = formatAuthFailure(discovered, username, retryOutcome)
                    return AuthTestResult.Failure(
                        message = "Resolved KOSync endpoint from $normalized to $discovered, then: $failureMsg",
                        suggestedBaseUrl = discovered
                    )
                }
            }

            return AuthTestResult.Failure(
                message = formatAuthFailure(normalized, username, initialOutcome),
                suggestedBaseUrl = normalized.takeIf { normalizedChanged }
            )
        }

        private fun executeAuthCheck(
            client: OkHttpClient,
            baseUrl: String,
            credentials: WireCredentials
        ): UpstreamOutcome = execute(
            client = client,
            baseUrl = baseUrl,
            request = UpstreamRequest(
                method = "GET",
                pathAndQuery = GeneratedKosyncContract.AUTH_PATH,
                accept = KosyncProtocol.acceptHeader(null)
            ),
            auth = credentials
        )

        private fun shouldAttemptEndpointDiscovery(statusCode: Int): Boolean {
            return statusCode == 200 || statusCode == 401 || statusCode == 404 || statusCode == 405
        }

        private fun isValidAuthOutcome(outcome: UpstreamOutcome, username: String): Boolean {
            if (outcome !is UpstreamOutcome.HttpResponse) return false
            val bodyText = outcome.body.toString(Charsets.UTF_8)
            return KosyncProtocol.isAuthResponseValid(outcome.statusCode, bodyText, username)
        }

        private fun formatAuthFailure(
            baseUrl: String,
            username: String,
            outcome: UpstreamOutcome
        ): String {
            // Full URL actually hit — included in failure messages so a 401 or
            // misconfigured path is immediately diagnosable on-device. The auth
            // key is never included in any message.
            val fullUrl = try {
                KosyncProtocol.buildUpstreamUrl(
                    KosyncProtocol.normalizeBaseUrl(baseUrl),
                    GeneratedKosyncContract.AUTH_PATH
                )
            } catch (_: Exception) {
                "$baseUrl${GeneratedKosyncContract.AUTH_PATH}"
            }

            return when (outcome) {
                is UpstreamOutcome.NetworkError -> "Network error: ${outcome.message}"
                is UpstreamOutcome.HttpResponse -> {
                    val bodyText = outcome.body.toString(Charsets.UTF_8)
                    val trimmedBody = bodyText.trim()
                    val bodySnippet = trimmedBody.take(160).ifEmpty { "(empty)" }
                    val looksLikeHtml = outcome.contentType?.contains("text/html", ignoreCase = true) == true ||
                        trimmedBody.startsWith("<!doctype html", ignoreCase = true) ||
                        trimmedBody.startsWith("<html", ignoreCase = true)

                    when {
                        outcome.statusCode == 200 && looksLikeHtml ->
                            "HTTP 200 returned HTML instead of KOSync JSON from GET $fullUrl — " +
                                "this looks like a web UI root rather than a KOSync API endpoint " +
                                "(e.g. append ${GeneratedKosyncContract.ROUTE_PREFIX} for Grimmory)"
                        outcome.statusCode == 401 -> {
                            val wrongApiHint = if (
                                fullUrl.contains("/api/v1/", ignoreCase = true) &&
                                !fullUrl.endsWith("${GeneratedKosyncContract.BOOKORBIT_ROUTE_PREFIX}${GeneratedKosyncContract.AUTH_PATH}", ignoreCase = true)
                            ) {
                                " Note: /api/v1 is usually a REST API prefix, not KOSync " +
                                    "(Grimmory uses ${GeneratedKosyncContract.ROUTE_PREFIX})."
                            } else {
                                ""
                            }
                            "Unauthorized (HTTP 401) from GET $fullUrl as user '$username' — " +
                                "the server rejected this username / KOReader-sync password pair.$wrongApiHint " +
                                "Server response: $bodySnippet"
                        }
                        outcome.statusCode == 403 ->
                            "Forbidden (HTTP 403) from GET $fullUrl — KOSync may be disabled for this user"
                        outcome.statusCode in 300..399 ->
                            "HTTP ${outcome.statusCode} redirect rejected — use the final HTTPS base URL"
                        outcome.statusCode == 404 ->
                            "HTTP 404 from GET $fullUrl — check base URL path " +
                                "(e.g. ${GeneratedKosyncContract.ROUTE_PREFIX} for Grimmory)"
                        outcome.statusCode == 412 ->
                            "HTTP 412 Precondition Failed — server rejected Accept header"
                        else ->
                            "Unexpected HTTP ${outcome.statusCode} from GET $fullUrl: ${bodySnippet.take(120)}"
                    }
                }
            }
        }

        private fun execute(
            client: OkHttpClient,
            baseUrl: String,
            request: UpstreamRequest,
            auth: WireCredentials?
        ): UpstreamOutcome {
            val cleanBase = KosyncProtocol.normalizeBaseUrl(baseUrl)
            if (cleanBase.isEmpty()) {
                return UpstreamOutcome.NetworkError("Upstream KOSync URL is not configured")
            }

            val fullUrl = try {
                KosyncProtocol.buildUpstreamUrl(cleanBase, request.pathAndQuery)
            } catch (e: Exception) {
                return UpstreamOutcome.NetworkError("Invalid upstream URL: ${e.message}", e)
            }

            val builder = try {
                Request.Builder().url(fullUrl)
            } catch (e: IllegalArgumentException) {
                return UpstreamOutcome.NetworkError("Malformed upstream URL '$fullUrl': ${e.message}", e)
            }

            builder.header(
                KosyncProtocol.HEADER_ACCEPT,
                KosyncProtocol.acceptHeader(request.accept)
            )

            // The ONLY place in the entire app where upstream auth headers are
            // written onto an outbound HTTP request.
            if (auth != null) {
                builder.header(GeneratedKosyncContract.HEADER_USER, auth.username)
                builder.header(GeneratedKosyncContract.HEADER_KEY, auth.authKey)
            }

            val method = request.method.uppercase()
            val resolvedContentType = request.contentType?.takeIf { it.isNotBlank() }
                ?: KosyncProtocol.CONTENT_TYPE_JSON
            val requestBody = when (method) {
                "PUT", "POST", "PATCH" -> {
                    val mediaType = resolvedContentType.toMediaTypeOrNull()
                    (request.body ?: ByteArray(0)).toRequestBody(mediaType)
                }
                "DELETE" -> {
                    if (request.body != null && request.body.isNotEmpty()) {
                        val mediaType = resolvedContentType.toMediaTypeOrNull()
                        request.body.toRequestBody(mediaType)
                    } else {
                        null
                    }
                }
                else -> null
            }

            builder.method(method, requestBody)

            return try {
                client.newCall(builder.build()).execute().use { response ->
                    val bodyBytes = response.body?.bytes() ?: ByteArray(0)
                    val outHeaders = mutableListOf<Pair<String, String>>()
                    for (i in 0 until response.headers.size) {
                        val name = response.headers.name(i)
                        if (name.lowercase() in HOP_BY_HOP_RESPONSE_HEADERS) continue
                        outHeaders.add(name to response.headers.value(i))
                    }
                    UpstreamOutcome.HttpResponse(
                        statusCode = response.code,
                        statusMessage = response.message.ifBlank { defaultReasonPhrase(response.code) },
                        contentType = response.header("Content-Type"),
                        headers = outHeaders,
                        body = bodyBytes
                    )
                }
            } catch (e: IOException) {
                UpstreamOutcome.NetworkError(e.message ?: e.javaClass.simpleName, e)
            } catch (e: Exception) {
                UpstreamOutcome.NetworkError(e.message ?: e.javaClass.simpleName, e)
            }
        }

        fun defaultClient(): OkHttpClient = OkHttpClient.Builder()
            .followRedirects(false)
            .followSslRedirects(false)
            .connectTimeout(10, TimeUnit.SECONDS)
            .readTimeout(15, TimeUnit.SECONDS)
            .writeTimeout(15, TimeUnit.SECONDS)
            .connectionPool(ConnectionPool(2, 30, TimeUnit.SECONDS))
            .build()

        fun defaultReasonPhrase(code: Int): String = when (code) {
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
            429 -> "Too Many Requests"
            500 -> "Internal Server Error"
            502 -> "Bad Gateway"
            503 -> "Service Unavailable"
            504 -> "Gateway Timeout"
            else -> "Status"
        }
    }
}
