package com.booxkosync.bridge.proxy

import com.booxkosync.bridge.data.BridgeConfig
import com.booxkosync.bridge.data.BridgeConfigProvider
import com.booxkosync.bridge.data.SyncStatusRecorder
import com.booxkosync.bridge.kosync.KosyncProtocol
import com.booxkosync.bridge.kosync.UpstreamForwarder
import com.booxkosync.bridge.kosync.UpstreamOutcome
import com.booxkosync.bridge.kosync.UpstreamRequest
import com.booxkosync.bridge.onyx.OnyxLibrarySink
import com.booxkosync.bridge.onyx.OnyxWriteResult
import com.booxkosync.bridge.queue.FlushOutcome
import com.booxkosync.bridge.queue.RetryScheduler
import com.booxkosync.bridge.queue.UpdateQueueStore
import com.booxkosync.bridge.queue.UpstreamQueueFlusher

/**
 * Core KOSync proxy request handler.
 *
 * On each reader progress sync:
 * 1. Writes reading percentage/status into the stock Boox Onyx library database immediately.
 * 2. Forwards the KOSync request (with x-auth-user / x-auth-key unchanged) to upstream.
 * 3. If upstream is unreachable (network error / 429 / 5xx), stores the update durably in
 *    the store-and-forward queue and schedules WorkManager backoff retry so progress is never dropped.
 */
class KosyncProxyEngine(
    private val configProvider: BridgeConfigProvider,
    private val statusRecorder: SyncStatusRecorder,
    private val onyxSink: OnyxLibrarySink,
    private val queueStore: UpdateQueueStore,
    private val forwarder: UpstreamForwarder,
    private val retryScheduler: RetryScheduler,
    private val onQueueChanged: () -> Unit = {},
    private val clockMs: () -> Long = { System.currentTimeMillis() }
) {

    fun handle(request: LocalHttpRequest): LocalHttpResponse {
        val method = request.method.uppercase()
        val target = request.target

        return when {
            method == "PUT" && KosyncProtocol.isPutProgressPath(target) ->
                handlePutProgress(request)

            method == "GET" && KosyncProtocol.extractDocumentFromGetProgressPath(target) != null ->
                handleGetProgress(request, KosyncProtocol.extractDocumentFromGetProgressPath(target)!!)

            else ->
                handlePassthrough(request)
        }
    }

    private fun handlePutProgress(request: LocalHttpRequest): LocalHttpResponse {
        val nowMs = clockMs()
        val bodyText = request.body.toString(Charsets.UTF_8)
        val payload = KosyncProtocol.parseProgressPayload(bodyText)

        // 1. Write progress locally to Onyx Books Library immediately (works even offline).
        val onyxResult = if (payload != null) {
            onyxSink.applyProgress(payload, protectNewerLocal = false)
        } else {
            OnyxWriteResult.Ignored("No parseable progress payload")
        }

        val config = configProvider.getConfig()
        val outboundHeaders = buildForwardHeaders(request, config)
        val docId = payload?.document ?: "unknown"
        val pctLabel = KosyncProtocol.formatPercentLabel(payload?.percentage)
        val bookLabel = formatBookLabel(onyxResult, docId)
        val onyxNote = formatOnyxNote(onyxResult)

        // 2. If upstream URL is not yet configured, queue durably so progress is never dropped.
        if (!config.hasUpstreamUrl) {
            val err = "Upstream URL not configured — queued locally"
            return enqueueAndAck(
                docId = docId,
                request = request,
                outboundHeaders = outboundHeaders,
                percentage = payload?.percentage,
                nowMs = nowMs,
                summary = "$pctLabel • $bookLabel (Queued; $onyxNote)",
                error = err
            )
        }

        // 3. Forward directly to upstream on this reader-triggered wake.
        val outcome = forwarder.forward(
            baseUrl = config.upstreamUrl,
            request = UpstreamRequest(
                method = "PUT",
                pathAndQuery = request.target,
                headers = outboundHeaders,
                body = request.body
            )
        )

        return when (outcome) {
            is UpstreamOutcome.HttpResponse -> {
                when {
                    outcome.statusCode in 200..299 -> {
                        val authUser = outboundHeaders[KosyncProtocol.HEADER_AUTH_USER]
                        // Drop any stale queued entry for this same document before draining others
                        if (payload != null) {
                            queueStore.removeByDocument(payload.document, authUser)
                        }
                        // Piggyback drain of any previously queued offline updates on this same wake
                        var piggybackError: String? = null
                        if (queueStore.count() > 0) {
                            when (val flushOutcome = UpstreamQueueFlusher(
                                configProvider = configProvider,
                                statusRecorder = statusRecorder,
                                queueStore = queueStore,
                                forwarder = forwarder,
                                clockMs = clockMs
                            ).flushAll()) {
                                is FlushOutcome.RetryableFailure -> {
                                    piggybackError = flushOutcome.error
                                    retryScheduler.scheduleRetry()
                                }
                                is FlushOutcome.NonRetryableFailure -> {
                                    piggybackError = flushOutcome.error
                                }
                                is FlushOutcome.AllFlushed -> Unit
                            }
                        }
                        val remaining = queueStore.count()
                        val summary = "$pctLabel • $bookLabel (Upstream OK; $onyxNote)"
                        if (piggybackError != null) {
                            statusRecorder.recordQueued(nowMs, summary, remaining, piggybackError)
                        } else {
                            statusRecorder.recordForwarded(nowMs, summary, remaining)
                        }
                        onQueueChanged()
                        LocalHttpResponse.fromUpstream(outcome)
                    }

                    outcome.statusCode == 429 || outcome.statusCode >= 500 -> {
                        val err = "Upstream HTTP ${outcome.statusCode} — queued for backoff retry"
                        enqueueAndAck(
                            docId = docId,
                            request = request,
                            outboundHeaders = outboundHeaders,
                            percentage = payload?.percentage,
                            nowMs = nowMs,
                            summary = "$pctLabel • $bookLabel (Queued; $onyxNote)",
                            error = err
                        )
                    }

                    else -> {
                        // Non-transient client/auth error (e.g. 401/403/404/412): propagate verbatim
                        val err = "Upstream HTTP ${outcome.statusCode} on PUT /syncs/progress ($onyxNote)"
                        statusRecorder.recordError(err, queueStore.count())
                        LocalHttpResponse.fromUpstream(outcome)
                    }
                }
            }

            is UpstreamOutcome.NetworkError -> {
                val err = "Upstream unreachable (${outcome.message}) — queued for retry"
                enqueueAndAck(
                    docId = docId,
                    request = request,
                    outboundHeaders = outboundHeaders,
                    percentage = payload?.percentage,
                    nowMs = nowMs,
                    summary = "$pctLabel • $bookLabel (Queued; $onyxNote)",
                    error = err
                )
            }
        }
    }

    private fun handleGetProgress(request: LocalHttpRequest, documentHash: String): LocalHttpResponse {
        val nowMs = clockMs()
        val config = configProvider.getConfig()
        val outboundHeaders = buildForwardHeaders(request, config)
        val authUser = outboundHeaders[KosyncProtocol.HEADER_AUTH_USER]

        if (!config.hasUpstreamUrl) {
            val queued = queueStore.findLatestForDocument(documentHash, authUser)
            if (queued != null) {
                return LocalHttpResponse.json(
                    statusCode = 200,
                    jsonBody = KosyncProtocol.enrichQueuedPayloadForGet(queued.requestBody, queued.createdAtMs),
                    extraHeaders = listOf("X-Boox-KOSync-From-Queue" to "true")
                )
            }
            val err = "Upstream KOSync URL not configured"
            statusRecorder.recordError(err, queueStore.count())
            return LocalHttpResponse.json(502, """{"message":"Upstream KOSync URL not configured"}""")
        }

        val outcome = forwarder.forward(
            baseUrl = config.upstreamUrl,
            request = UpstreamRequest(
                method = "GET",
                pathAndQuery = request.target,
                headers = outboundHeaders,
                body = null
            )
        )

        return when (outcome) {
            is UpstreamOutcome.HttpResponse -> {
                if (outcome.statusCode == 200) {
                    val bodyText = outcome.body.toString(Charsets.UTF_8)
                    val payload = KosyncProtocol.parseProgressPayload(bodyText, fallbackDocument = documentHash)
                    if (payload?.percentage != null && payload.percentage > 0.0) {
                        val onyxResult = onyxSink.applyProgress(payload, protectNewerLocal = true)
                        if (onyxResult is OnyxWriteResult.Updated) {
                            val pct = KosyncProtocol.formatPercentLabel(payload.percentage)
                            statusRecorder.recordForwarded(
                                timestampMs = nowMs,
                                summary = "Pulled $pct • ${onyxResult.bookTitle} (Onyx updated)",
                                queuedCount = queueStore.count()
                            )
                        }
                    }
                } else if (outcome.statusCode == 401 || outcome.statusCode == 403 || outcome.statusCode == 412) {
                    statusRecorder.recordError(
                        "Upstream HTTP ${outcome.statusCode} on GET /syncs/progress",
                        queueStore.count()
                    )
                }
                LocalHttpResponse.fromUpstream(outcome)
            }

            is UpstreamOutcome.NetworkError -> {
                // Offline fallback: return latest locally queued update for this book if present
                val queued = queueStore.findLatestForDocument(documentHash, authUser)
                if (queued != null) {
                    return LocalHttpResponse.json(
                        statusCode = 200,
                        jsonBody = KosyncProtocol.enrichQueuedPayloadForGet(queued.requestBody, queued.createdAtMs),
                        extraHeaders = listOf("X-Boox-KOSync-From-Queue" to "true")
                    )
                }
                statusRecorder.recordError(
                    "Upstream unreachable on GET progress: ${outcome.message}",
                    queueStore.count()
                )
                LocalHttpResponse.json(502, """{"message":"Upstream KOSync server unreachable"}""")
            }
        }
    }

    private fun handlePassthrough(request: LocalHttpRequest): LocalHttpResponse {
        val config = configProvider.getConfig()
        val cleanPath = KosyncProtocol.cleanRoutePath(request.target)

        if (!config.hasUpstreamUrl) {
            if (request.method.equals("GET", ignoreCase = true) && cleanPath == "/healthcheck") {
                return LocalHttpResponse.json(200, """{"state":"OK"}""")
            }
            statusRecorder.recordError("Upstream KOSync URL not configured", queueStore.count())
            return LocalHttpResponse.json(502, """{"message":"Upstream KOSync URL not configured"}""")
        }

        val outboundHeaders = buildForwardHeaders(request, config)
        val outcome = forwarder.forward(
            baseUrl = config.upstreamUrl,
            request = UpstreamRequest(
                method = request.method,
                pathAndQuery = request.target,
                headers = outboundHeaders,
                body = request.body.takeIf { it.isNotEmpty() }
            )
        )

        return when (outcome) {
            is UpstreamOutcome.HttpResponse -> {
                if (outcome.statusCode == 401 || outcome.statusCode == 403 || outcome.statusCode == 412) {
                    statusRecorder.recordError(
                        "Upstream HTTP ${outcome.statusCode} on ${request.method} $cleanPath",
                        queueStore.count()
                    )
                }
                LocalHttpResponse.fromUpstream(outcome)
            }

            is UpstreamOutcome.NetworkError -> {
                statusRecorder.recordError(
                    "Upstream unreachable on ${request.method} $cleanPath: ${outcome.message}",
                    queueStore.count()
                )
                LocalHttpResponse.json(502, """{"message":"Upstream KOSync server unreachable"}""")
            }
        }
    }

    private fun enqueueAndAck(
        docId: String,
        request: LocalHttpRequest,
        outboundHeaders: Map<String, String>,
        percentage: Double?,
        nowMs: Long,
        summary: String,
        error: String
    ): LocalHttpResponse {
        val queuedCount = queueStore.enqueueOrReplace(
            document = docId,
            requestPath = request.target,
            requestBody = request.body.toString(Charsets.UTF_8),
            authUser = outboundHeaders[KosyncProtocol.HEADER_AUTH_USER],
            authKey = outboundHeaders[KosyncProtocol.HEADER_AUTH_KEY],
            acceptHeader = outboundHeaders[KosyncProtocol.HEADER_ACCEPT],
            contentType = outboundHeaders["Content-Type"],
            percentage = percentage,
            createdAtMs = nowMs,
            initialError = error
        )
        retryScheduler.scheduleRetry()
        statusRecorder.recordQueued(nowMs, summary, queuedCount, error)
        onQueueChanged()

        return LocalHttpResponse.json(
            statusCode = 200,
            jsonBody = KosyncProtocol.formatQueuedPutAck(docId, nowMs / 1000L),
            extraHeaders = listOf("X-Boox-KOSync-Queued" to "true")
        )
    }

    /**
     * Preserves incoming x-auth-user / x-auth-key headers unchanged per KOSync proxy contract.
     * Falls back to configured credentials only when the reader omitted auth headers.
     */
    private fun buildForwardHeaders(
        request: LocalHttpRequest,
        config: BridgeConfig
    ): Map<String, String> {
        val out = LinkedHashMap<String, String>()
        var hasUser = false
        var hasKey = false

        for ((name, value) in request.headers) {
            when {
                name.equals(KosyncProtocol.HEADER_AUTH_USER, ignoreCase = true) -> {
                    out[KosyncProtocol.HEADER_AUTH_USER] = value
                    hasUser = value.isNotBlank()
                }
                name.equals(KosyncProtocol.HEADER_AUTH_KEY, ignoreCase = true) -> {
                    out[KosyncProtocol.HEADER_AUTH_KEY] = value
                    hasKey = value.isNotBlank()
                }
                name.equals(KosyncProtocol.HEADER_ACCEPT, ignoreCase = true) -> {
                    out[KosyncProtocol.HEADER_ACCEPT] = value
                }
                name.equals("Content-Type", ignoreCase = true) -> {
                    out["Content-Type"] = value
                }
                else -> out[name] = value
            }
        }

        if (!hasUser && config.username.isNotBlank()) {
            out[KosyncProtocol.HEADER_AUTH_USER] = config.username
        }
        if (!hasKey && config.authKey.isNotBlank()) {
            out[KosyncProtocol.HEADER_AUTH_KEY] = config.authKey
        }
        return out
    }

    private fun formatBookLabel(onyxResult: OnyxWriteResult, docId: String): String {
        return when (onyxResult) {
            is OnyxWriteResult.Updated -> onyxResult.bookTitle
            is OnyxWriteResult.Unchanged -> onyxResult.bookTitle
            is OnyxWriteResult.SkippedLocalNewer -> onyxResult.bookTitle
            else -> "${docId.take(8)}…"
        }
    }

    private fun formatOnyxNote(onyxResult: OnyxWriteResult): String {
        return when (onyxResult) {
            is OnyxWriteResult.Updated -> "Onyx ${onyxResult.progressText}"
            is OnyxWriteResult.Unchanged -> "Onyx up to date"
            is OnyxWriteResult.SkippedLocalNewer -> "Onyx kept newer local"
            is OnyxWriteResult.NotFoundInOnyx -> "not indexed in Onyx"
            is OnyxWriteResult.PermissionMissing -> "need All Files Access"
            is OnyxWriteResult.ProviderUnavailable -> "Onyx unavailable"
            is OnyxWriteResult.Ignored -> "Onyx skipped"
        }
    }
}
