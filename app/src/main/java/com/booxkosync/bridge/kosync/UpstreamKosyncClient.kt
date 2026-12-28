package com.booxkosync.bridge.kosync

import com.booxkosync.bridge.data.BridgeConfig
import com.booxkosync.bridge.data.BridgeConfigProvider
import com.booxkosync.bridge.domain.BaseUrl
import com.booxkosync.bridge.domain.BaseUrlParseResult
import com.booxkosync.bridge.domain.EnsureTailnetOutcome
import com.booxkosync.bridge.domain.HttpStatus
import com.booxkosync.bridge.domain.KosyncAuthKey
import com.booxkosync.bridge.domain.TailnetConnectionEnsurer
import okhttp3.ConnectionPool
import okhttp3.MediaType.Companion.toMediaTypeOrNull
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import java.io.Closeable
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
    val accept: String,
    val contentType: String? = null,
    val body: ByteArray? = null
) {
    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is UpstreamRequest) return false
        return method == other.method &&
            pathAndQuery == other.pathAndQuery &&
            accept == other.accept &&
            contentType == other.contentType &&
            body.contentEquals(other.body)
    }

    override fun hashCode(): Int {
        var result = method.hashCode()
        result = 31 * result + pathAndQuery.hashCode()
        result = 31 * result + accept.hashCode()
        result = 31 * result + (contentType?.hashCode() ?: 0)
        result = 31 * result + (body?.contentHashCode() ?: 0)
        return result
    }
}

sealed class UpstreamOutcome {
    data class HttpResponse(
        val statusCode: Int,
        val statusMessage: String,
        val contentType: String?,
        val headers: List<Pair<String, String>>,
        val body: ByteArray
    ) : UpstreamOutcome() {
        override fun equals(other: Any?): Boolean {
            if (this === other) return true
            if (other !is HttpResponse) return false
            return statusCode == other.statusCode &&
                statusMessage == other.statusMessage &&
                contentType == other.contentType &&
                headers == other.headers &&
                body.contentEquals(other.body)
        }

        override fun hashCode(): Int {
            var result = statusCode
            result = 31 * result + statusMessage.hashCode()
            result = 31 * result + (contentType?.hashCode() ?: 0)
            result = 31 * result + headers.hashCode()
            result = 31 * result + body.contentHashCode()
            return result
        }
    }

    data class NetworkError(
        val message: String,
        val cause: Throwable? = null
    ) : UpstreamOutcome()
}

sealed class AuthTestResult {
    data class Success(
        val detail: String,
        /** Non-null only when protocol-level normalization stripped a pasted KOSync endpoint suffix. */
        val normalizedBaseUrl: BaseUrl? = null
    ) : AuthTestResult()

    data class Failure(
        val message: String,
        /** Non-null only when protocol-level normalization stripped a pasted KOSync endpoint suffix. */
        val normalizedBaseUrl: BaseUrl? = null
    ) : AuthTestResult()
}

interface UpstreamForwarder {
    fun forward(request: UpstreamRequest): UpstreamOutcome
}

/**
 * File-private wire credentials type.
 *
 * Because this class is `private` to `UpstreamKosyncClient.kt` and requires a
 * validated [KosyncAuthKey], no sync path anywhere in the app can instantiate
 * ad-hoc credentials, pass presented headers, or pass a plaintext password
 * where an MD5 key is required.
 */
private class WireCredentials private constructor(
    val username: String,
    val authKey: KosyncAuthKey
) {
    companion object {
        fun fromConfig(config: BridgeConfig): WireCredentials? {
            val key = config.authKey ?: return null
            return if (config.username.isNotBlank()) WireCredentials(config.username, key) else null
        }

        fun forAuthTest(username: String, authKey: KosyncAuthKey?): WireCredentials? {
            if (authKey == null || username.isBlank()) return null
            return WireCredentials(username, authKey)
        }
    }
}

/**
 * OkHttp-backed upstream KOSync transport.
 *
 * Structural guarantees (see POSTMORTEM.md):
 * - Reads upstream [BaseUrl] and [KosyncAuthKey] exclusively from [configProvider]
 *   on every [forward] call — callers cannot inject credentials or arbitrary
 *   headers into [UpstreamRequest].
 * - [verifyCredentials] routes through the exact same private [execute] helper
 *   as [forward], so the Test button and sync paths cannot diverge on URL
 *   joining, generated auth header names, Accept header, or redirect policy.
 * - Never follows HTTP redirects (prevents credential leakage to redirect targets).
 * - Implements [Closeable] so owners (service / WorkManager worker) cleanly
 *   evict idle connections and shut down the OkHttp dispatcher executor.
 */
class OkHttpUpstreamForwarder(
    private val configProvider: BridgeConfigProvider,
    private val tailnetEnsurer: TailnetConnectionEnsurer,
    client: OkHttpClient? = null
) : UpstreamForwarder, Closeable {

    private val ownsClient: Boolean = client == null
    private val client: OkHttpClient = client ?: defaultClient()

    override fun forward(request: UpstreamRequest): UpstreamOutcome {
        val config = configProvider.getConfig()
        val baseUrl = config.upstreamUrl
            ?: return UpstreamOutcome.NetworkError("Upstream KOSync URL is not configured")
        return execute(
            client = client,
            baseUrl = baseUrl,
            request = request,
            auth = WireCredentials.fromConfig(config),
            tailnetEnsurer = tailnetEnsurer
        )
    }

    override fun close() {
        if (ownsClient) {
            shutdownClient(client)
        }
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
         * Verifies candidate upstream URL + typed [KosyncAuthKey] via a single
         * `GET <normalizedBaseUrl>/users/auth` request.
         *
         * Routes through the exact same private [execute] builder used by
         * [OkHttpUpstreamForwarder.forward] so Test and sync paths cannot
         * diverge. Strictly generic: performs zero server-brand discovery
         * probes and never rewrites arbitrary base URLs (only strips pasted
         * KOSync protocol endpoint suffixes via [BaseUrl.parse]).
         */
        fun verifyCredentials(
            baseUrl: String,
            username: String,
            authKey: KosyncAuthKey?,
            tailnetEnsurer: TailnetConnectionEnsurer,
            client: OkHttpClient? = null
        ): AuthTestResult {
            val parsedUrl = when (val parsed = BaseUrl.parse(baseUrl)) {
                is BaseUrlParseResult.Empty -> return AuthTestResult.Failure("Upstream URL is empty")
                is BaseUrlParseResult.Invalid -> return AuthTestResult.Failure(parsed.reason)
                is BaseUrlParseResult.Valid -> parsed
            }
            val cleanUser = username.trim()
            if (cleanUser.isEmpty()) return AuthTestResult.Failure("Username is empty")
            if (authKey == null) return AuthTestResult.Failure("KOReader-sync password is not set")

            val credentials = WireCredentials.forAuthTest(cleanUser, authKey)
                ?: return AuthTestResult.Failure("Username and KOReader-sync password are required")

            val normalized = parsedUrl.url
            val normalizedChanged = parsedUrl.wasNormalized

            val ownsTransientClient = client == null
            val activeClient = client ?: defaultClient()
            val outcome = try {
                execute(
                    client = activeClient,
                    baseUrl = normalized,
                    request = UpstreamRequest(
                        method = "GET",
                        pathAndQuery = GeneratedKosyncContract.AUTH_PATH,
                        accept = KosyncProtocol.acceptHeader(null)
                    ),
                    auth = credentials,
                    tailnetEnsurer = tailnetEnsurer
                )
            } finally {
                if (ownsTransientClient) {
                    shutdownClient(activeClient)
                }
            }

            if (outcome is UpstreamOutcome.HttpResponse &&
                KosyncProtocol.isAuthResponseValid(
                    outcome.statusCode,
                    outcome.body.toString(Charsets.UTF_8),
                    cleanUser
                )
            ) {
                return AuthTestResult.Success(
                    detail = if (normalizedChanged) {
                        "Authenticated (HTTP 200) — normalized base URL to ${normalized.value}"
                    } else {
                        "Authenticated (HTTP 200)"
                    },
                    normalizedBaseUrl = normalized.takeIf { normalizedChanged }
                )
            }

            return AuthTestResult.Failure(
                message = formatAuthFailure(normalized, cleanUser, outcome),
                normalizedBaseUrl = normalized.takeIf { normalizedChanged }
            )
        }

        private fun formatAuthFailure(
            baseUrl: BaseUrl,
            username: String,
            outcome: UpstreamOutcome
        ): String {
            val fullUrl = KosyncProtocol.buildUpstreamUrl(baseUrl, GeneratedKosyncContract.AUTH_PATH)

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
            baseUrl: BaseUrl,
            request: UpstreamRequest,
            auth: WireCredentials?,
            tailnetEnsurer: TailnetConnectionEnsurer
        ): UpstreamOutcome {
            when (val tailnet = tailnetEnsurer.ensureConnection(baseUrl)) {
                EnsureTailnetOutcome.NotTailnet,
                EnsureTailnetOutcome.AlreadyConnected -> Unit
                is EnsureTailnetOutcome.Connected -> {
                    // Evict any idle sockets pooled before tunnel bring-up so OkHttp dials fresh.
                    runCatching { client.connectionPool.evictAll() }
                }
                is EnsureTailnetOutcome.TailscaleUnavailable -> {
                    return UpstreamOutcome.NetworkError(tailnet.reason)
                }
                is EnsureTailnetOutcome.TimedOut -> {
                    return UpstreamOutcome.NetworkError(
                        "Tailnet server ${tailnet.endpoint} unreachable after " +
                            "${tailnet.attempts} attempt(s) (${tailnet.elapsedMs}ms): ${tailnet.lastError}"
                    )
                }
                is EnsureTailnetOutcome.Interrupted -> {
                    return UpstreamOutcome.NetworkError(
                        "Interrupted while waiting for tailnet server ${tailnet.endpoint}"
                    )
                }
            }

            val fullUrl = KosyncProtocol.buildUpstreamUrl(baseUrl, request.pathAndQuery)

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
                builder.header(GeneratedKosyncContract.HEADER_KEY, auth.authKey.hex)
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
                        statusMessage = response.message.ifBlank { HttpStatus.reasonPhrase(response.code) },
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
            .connectionPool(ConnectionPool(2, 10, TimeUnit.SECONDS))
            .build()

        internal fun shutdownClient(client: OkHttpClient) {
            runCatching { client.connectionPool.evictAll() }
            runCatching { client.dispatcher.executorService.shutdown() }
        }
    }
}
