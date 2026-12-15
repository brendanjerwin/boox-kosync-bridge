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
    data class Success(val detail: String) : AuthTestResult()
    data class Failure(val message: String) : AuthTestResult()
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
         * Verifies candidate upstream URL + KOSync credentials via GET /users/auth.
         *
         * Routes through the exact same private [execute] builder used by
         * [OkHttpUpstreamForwarder.forward] so Test and sync paths cannot
         * diverge. Note: Test validates the pair currently entered in the
         * settings fields (before Save) so the owner can check credentials
         * prior to persisting them; sync always reads the saved pair from
         * [BridgeConfigProvider].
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

            val outcome = execute(
                client = client,
                baseUrl = baseUrl,
                request = UpstreamRequest(
                    method = "GET",
                    pathAndQuery = GeneratedKosyncContract.AUTH_PATH,
                    accept = KosyncProtocol.acceptHeader(null)
                ),
                auth = credentials
            )

            // Full URL actually hit — included in failure messages so a 401 is
            // diagnosable on-device (v0.1.0 discarded it along with the body).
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
                is UpstreamOutcome.NetworkError -> AuthTestResult.Failure("Network error: ${outcome.message}")
                is UpstreamOutcome.HttpResponse -> {
                    val bodyText = outcome.body.toString(Charsets.UTF_8)
                    val bodySnippet = bodyText.trim().take(160).ifEmpty { "(empty)" }
                    when {
                        KosyncProtocol.isAuthResponseValid(outcome.statusCode, bodyText, username) ->
                            AuthTestResult.Success("Authenticated (HTTP 200)")
                        outcome.statusCode == 401 ->
                            AuthTestResult.Failure(
                                "Unauthorized (HTTP 401) from GET $fullUrl as user '$username' — " +
                                    "the server rejected this username / KOReader-sync password pair. " +
                                    "Server response: $bodySnippet"
                            )
                        outcome.statusCode == 403 ->
                            AuthTestResult.Failure(
                                "Forbidden (HTTP 403) from GET $fullUrl — KOSync may be disabled for this user"
                            )
                        outcome.statusCode in 300..399 ->
                            AuthTestResult.Failure(
                                "HTTP ${outcome.statusCode} redirect rejected — use the final HTTPS base URL"
                            )
                        outcome.statusCode == 404 ->
                            AuthTestResult.Failure(
                                "HTTP 404 from GET $fullUrl — check base URL path " +
                                    "(e.g. ${GeneratedKosyncContract.ROUTE_PREFIX} for Grimmory)"
                            )
                        outcome.statusCode == 412 ->
                            AuthTestResult.Failure("HTTP 412 Precondition Failed — server rejected Accept header")
                        else ->
                            AuthTestResult.Failure("Unexpected HTTP ${outcome.statusCode}: ${bodySnippet.take(120)}")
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
