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
        /** Non-null only when protocol-level normalization stripped a pasted KOSync endpoint suffix. */
        val normalizedBaseUrl: String? = null
    ) : AuthTestResult()

    data class Failure(
        val message: String,
        /** Non-null only when protocol-level normalization stripped a pasted KOSync endpoint suffix. */
        val normalizedBaseUrl: String? = null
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

        /**
         * Verifies candidate upstream URL + KOSync credentials via a single
         * `GET <normalizedBaseUrl>/users/auth` request.
         *
         * Routes through the exact same private [execute] builder used by
         * [OkHttpUpstreamForwarder.forward] so Test and sync paths cannot
         * diverge. Strictly generic: performs zero server-brand discovery
         * probes and never rewrites arbitrary base URLs (only strips pasted
         * KOSync protocol endpoint suffixes via [KosyncProtocol.normalizeBaseUrl]).
         * Failures always include the exact URL hit, status code, and a response
         * snippet (never the auth key) so a wrong base URL is self-evident.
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

            val outcome = execute(
                client = client,
                baseUrl = normalized,
                request = UpstreamRequest(
                    method = "GET",
                    pathAndQuery = GeneratedKosyncContract.AUTH_PATH,
                    accept = KosyncProtocol.acceptHeader(null)
                ),
                auth = credentials
            )

            if (outcome is UpstreamOutcome.HttpResponse &&
                KosyncProtocol.isAuthResponseValid(
                    outcome.statusCode,
                    outcome.body.toString(Charsets.UTF_8),
                    username
                )
            ) {
                return AuthTestResult.Success(
                    detail = if (normalizedChanged) {
                        "Authenticated (HTTP 200) — normalized base URL to $normalized"
                    } else {
                        "Authenticated (HTTP 200)"
                    },
                    normalizedBaseUrl = normalized.takeIf { normalizedChanged }
                )
            }

            return AuthTestResult.Failure(
                message = formatAuthFailure(normalized, username, outcome),
                normalizedBaseUrl = normalized.takeIf { normalizedChanged }
            )
        }

        private fun formatAuthFailure(
            baseUrl: String,
            username: String,
            outcome: UpstreamOutcome
        ): String {
            // Full URL actually hit — included in failure messages so a wrong
            // base URL or rejected credential pair is self-evident on-device.
            // The auth key is never included in any message.
            val fullUrl = try {
                KosyncProtocol.buildUpstreamUrl(
                    KosyncProtocol.normalizeBaseUrl(baseUrl),
                    GeneratedKosyncContract.AUTH_PATH
                )
            } catch (_: Exception) {
                "$baseUrl${GeneratedKosyncContract.AUTH_PATH}"
            }

            return when (outcome) {
                is UpstreamOutcome.NetworkError -> "Network error on GET $fullUrl: ${outcome.message}"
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
                                "check the configured base URL path. Response: $bodySnippet"
                        outcome.statusCode == 401 ->
                            "Unauthorized (HTTP 401) from GET $fullUrl as user '$username' — " +
                                "server rejected the credentials or endpoint path. " +
                                "Server response: $bodySnippet"
                        outcome.statusCode == 403 ->
                            "Forbidden (HTTP 403) from GET $fullUrl — KOSync may be disabled for this user. " +
                                "Server response: $bodySnippet"
                        outcome.statusCode in 300..399 ->
                            "HTTP ${outcome.statusCode} redirect rejected from GET $fullUrl — " +
                                "use the final HTTPS base URL"
                        outcome.statusCode == 404 ->
                            "HTTP 404 Not Found from GET $fullUrl — check the configured base URL path. " +
                                "Server response: $bodySnippet"
                        outcome.statusCode == 412 ->
                            "HTTP 412 Precondition Failed from GET $fullUrl — server rejected Accept header. " +
                                "Server response: $bodySnippet"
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
