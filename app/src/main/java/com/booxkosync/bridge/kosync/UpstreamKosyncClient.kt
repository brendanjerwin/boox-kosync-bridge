package com.booxkosync.bridge.kosync

import okhttp3.ConnectionPool
import okhttp3.MediaType.Companion.toMediaTypeOrNull
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import java.io.IOException
import java.util.concurrent.TimeUnit

data class UpstreamRequest(
    val method: String,
    val pathAndQuery: String,
    val headers: Map<String, String>,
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
    fun forward(baseUrl: String, request: UpstreamRequest): UpstreamOutcome
}

/**
 * OkHttp-backed upstream KOSync forwarder.
 *
 * - Never follows HTTP redirects (prevents x-auth-user / x-auth-key leakage).
 * - Forwards x-auth-user, x-auth-key, and Accept headers unchanged.
 * - Uses a short idle pool TTL so idle connections close quickly after a sync burst.
 */
class OkHttpUpstreamForwarder(
    private val client: OkHttpClient = defaultClient()
) : UpstreamForwarder {

    override fun forward(baseUrl: String, request: UpstreamRequest): UpstreamOutcome {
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

        var hasAccept = false
        var contentType: String? = null

        for ((rawName, value) in request.headers) {
            val lower = rawName.lowercase()
            if (lower in HOP_BY_HOP_REQUEST_HEADERS) continue
            if (lower == "accept") hasAccept = true
            if (lower == "content-type") {
                contentType = value
                continue
            }
            // Forward x-auth-user, x-auth-key, Accept, User-Agent, etc. verbatim.
            builder.addHeader(rawName, value)
        }

        if (!hasAccept && isKosyncEndpoint(request.pathAndQuery)) {
            builder.addHeader(KosyncProtocol.HEADER_ACCEPT, KosyncProtocol.ACCEPT_V1)
        }

        val method = request.method.uppercase()
        val requestBody = when (method) {
            "PUT", "POST", "PATCH" -> {
                val mediaType = (contentType ?: KosyncProtocol.CONTENT_TYPE_JSON).toMediaTypeOrNull()
                (request.body ?: ByteArray(0)).toRequestBody(mediaType)
            }
            "DELETE" -> {
                if (request.body != null && request.body.isNotEmpty()) {
                    val mediaType = (contentType ?: KosyncProtocol.CONTENT_TYPE_JSON).toMediaTypeOrNull()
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

    /**
     * Verifies upstream URL + KOSync credentials via GET /users/auth.
     */
    fun verifyCredentials(baseUrl: String, username: String, authKey: String): AuthTestResult {
        if (baseUrl.isBlank()) return AuthTestResult.Failure("Upstream URL is empty")
        if (username.isBlank()) return AuthTestResult.Failure("Username is empty")
        if (authKey.isBlank()) return AuthTestResult.Failure("KOReader-sync password is not set")

        val outcome = forward(
            baseUrl = baseUrl,
            request = UpstreamRequest(
                method = "GET",
                pathAndQuery = "/users/auth",
                headers = mapOf(
                    KosyncProtocol.HEADER_ACCEPT to KosyncProtocol.ACCEPT_V1,
                    KosyncProtocol.HEADER_AUTH_USER to username,
                    KosyncProtocol.HEADER_AUTH_KEY to authKey
                )
            )
        )

        return when (outcome) {
            is UpstreamOutcome.NetworkError -> AuthTestResult.Failure("Network error: ${outcome.message}")
            is UpstreamOutcome.HttpResponse -> {
                val bodyText = outcome.body.toString(Charsets.UTF_8)
                when {
                    KosyncProtocol.isAuthResponseValid(outcome.statusCode, bodyText, username) ->
                        AuthTestResult.Success("Authenticated (HTTP 200)")
                    outcome.statusCode == 401 ->
                        AuthTestResult.Failure("Unauthorized (HTTP 401) — check username and KOReader-sync password")
                    outcome.statusCode == 403 ->
                        AuthTestResult.Failure("Forbidden (HTTP 403) — KOSync may be disabled for this user")
                    outcome.statusCode in 300..399 ->
                        AuthTestResult.Failure("HTTP ${outcome.statusCode} redirect rejected — use the final HTTPS base URL")
                    outcome.statusCode == 404 ->
                        AuthTestResult.Failure("HTTP 404 — check base URL path (e.g. /api/koreader for Grimmory)")
                    outcome.statusCode == 412 ->
                        AuthTestResult.Failure("HTTP 412 Precondition Failed — server rejected Accept header")
                    else ->
                        AuthTestResult.Failure("Unexpected HTTP ${outcome.statusCode}: ${bodyText.take(120)}")
                }
            }
        }
    }

    companion object {
        private val HOP_BY_HOP_REQUEST_HEADERS = setOf(
            "host",
            "connection",
            "keep-alive",
            "proxy-authenticate",
            "proxy-authorization",
            "te",
            "trailers",
            "transfer-encoding",
            "upgrade",
            "content-length",
            "expect"
        )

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

        fun defaultClient(): OkHttpClient = OkHttpClient.Builder()
            .followRedirects(false)
            .followSslRedirects(false)
            .connectTimeout(10, TimeUnit.SECONDS)
            .readTimeout(15, TimeUnit.SECONDS)
            .writeTimeout(15, TimeUnit.SECONDS)
            .connectionPool(ConnectionPool(2, 30, TimeUnit.SECONDS))
            .build()

        private fun isKosyncEndpoint(pathAndQuery: String): Boolean {
            val clean = KosyncProtocol.cleanRoutePath(pathAndQuery)
            return clean.startsWith("/users/") || clean.startsWith("/syncs/") || clean == "/healthcheck"
        }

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
