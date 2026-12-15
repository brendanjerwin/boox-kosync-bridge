package com.booxkosync.bridge.proxy

import com.booxkosync.bridge.data.BridgeConfigProvider
import com.booxkosync.bridge.data.SyncStatusRecorder
import com.booxkosync.bridge.kosync.GeneratedKosyncContract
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
 * Implements a closed 5-endpoint KOSync surface (no generic passthrough):
 * - `GET /users/auth` — answered locally with success for ANY credentials.
 * - `POST /users/create` — answered locally with 201 for ANY credentials.
 * - `GET /healthcheck` — answered locally with `{"state":"OK"}`.
 * - `PUT /syncs/progress` — writes Onyx library DB + forwards upstream using
 *   canonical generated path & bridge-configured credentials; queues on
 *   offline / 429 / 5xx / 401 / 403.
 * - `GET /syncs/progress/{bookHash}` — forwards upstream using canonical
 *   generated path & bridge-configured credentials + updates Onyx; falls back
 *   to queued copy or local 502 on offline / 401 / 403 / unconfigured.
 * - Everything else (including `DELETE /users/me`, `PUT /users/password`,
 *   discovery probes, or path traversal) is refused locally with 404 and
 *   never reaches the upstream server.
 *
 * SECURITY MODEL — read before "fixing" the accept-any behaviour:
 * The listener binds 127.0.0.1 only (see LoopbackProxyServer) on a
 * single-user device. Local KOSync clients (Kobalt, KOReader) may present
 * ANY username/password: the proxy never validates presented credentials,
 * never forwards them upstream (the typed [UpstreamRequest] and
 * [UpstreamForwarder] interface make passing presented credentials a compile
 * error), and never leaks configured upstream credentials back to local
 * callers. Do not widen the bind address — loopback-only is what makes
 * accept-any safe.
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
        val cleanPath = KosyncProtocol.cleanRoutePath(target)

        return when {
            // Local auth endpoints are answered HERE, never proxied: any
            // presented credentials succeed (see the security model above).
            // In v0.1.0 these fell through to passthrough and the local
            // client's random credentials were forwarded upstream. See POSTMORTEM.md.
            method == "GET" && KosyncProtocol.isUsersAuthRoute(cleanPath) ->
                handleLocalAuth(request)

            method == "POST" && KosyncProtocol.isUsersCreateRoute(cleanPath) ->
                handleLocalCreate(request)

            // Healthcheck is a local liveness probe: answered locally, always,
            // regardless of upstream configuration.
            method == "GET" && KosyncProtocol.isHealthcheckRoute(cleanPath) ->
                LocalHttpResponse.json(200, KosyncProtocol.localHealthcheckBody())

            method == "PUT" && KosyncProtocol.isPutProgressPath(target) ->
                handlePutProgress(request)

            method == "GET" && KosyncProtocol.extractRawDocumentFromGetProgressPath(target) != null ->
                handleGetProgress(request, KosyncProtocol.extractRawDocumentFromGetProgressPath(target)!!)

            // Closed route surface: no generic passthrough exists. Unrecognized
            // methods/paths (including account-mutating routes like DELETE /users/me,
            // PUT /users/password, discovery probes, or traversal paths) are
            // refused locally and can never wield the bridge's upstream credentials.
            else ->
                LocalHttpResponse.json(404, """{"message":"Not a KOSync endpoint"}""")
        }
    }

    /**
     * GET /users/auth — answered locally with success for ANY presented
     * credentials. Nothing is validated, nothing is sent upstream, and
     * configured upstream credentials are never accessed or echoed.
     */
    private fun handleLocalAuth(request: LocalHttpRequest): LocalHttpResponse {
        val presentedUser = request.header(KosyncProtocol.HEADER_AUTH_USER)
        return LocalHttpResponse.json(
            statusCode = 200,
            jsonBody = KosyncProtocol.localAuthSuccessBody(presentedUser)
        )
    }

    /**
     * POST /users/create — answered locally with 201 for the same accept-any
     * reason. Nothing is created, nothing is sent upstream (Grimmory has
     * registration disabled), and configured credentials are never accessed.
     */
    private fun handleLocalCreate(request: LocalHttpRequest): LocalHttpResponse {
        val bodyUser = try {
            org.json.JSONObject(request.body.toString(Charsets.UTF_8))
                .optString(GeneratedKosyncContract.AUTH_USER_FIELD, "")
        } catch (_: Exception) {
            ""
        }
        val username = bodyUser.ifBlank {
            request.header(KosyncProtocol.HEADER_AUTH_USER)
        }
        return LocalHttpResponse.json(
            statusCode = GeneratedKosyncContract.CREATE_SUCCESS_STATUS,
            jsonBody = KosyncProtocol.localCreateSuccessBody(username)
        )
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
        val accept = KosyncProtocol.acceptHeader(request.header(KosyncProtocol.HEADER_ACCEPT))
        val contentType = request.header("Content-Type")
        val docId = payload?.document ?: "unknown"
        val pctLabel = KosyncProtocol.formatPercentLabel(payload?.percentage)
        val bookLabel = formatBookLabel(onyxResult, docId)
        val onyxNote = formatOnyxNote(onyxResult)

        // 2. If upstream URL is not yet configured, queue durably so progress is never dropped.
        if (!config.hasUpstreamUrl) {
            val err = "Upstream URL not configured — queued locally"
            return enqueueAndAck(
                docId = docId,
                requestBody = bodyText,
                acceptHeader = accept,
                contentType = contentType,
                percentage = payload?.percentage,
                nowMs = nowMs,
                summary = "$pctLabel • $bookLabel (Queued; $onyxNote)",
                error = err
            )
        }

        // 3. Forward directly to upstream on this reader-triggered wake, using
        //    ONLY the canonical generated PUT path. Upstream credentials are
        //    applied exclusively inside the transport from BridgeConfigProvider.
        val outcome = forwarder.forward(
            UpstreamRequest(
                method = "PUT",
                pathAndQuery = GeneratedKosyncContract.PROGRESS_PUT_PATH,
                accept = accept,
                contentType = contentType,
                body = request.body
            )
        )

        return when (outcome) {
            is UpstreamOutcome.HttpResponse -> {
                when {
                    outcome.statusCode in 200..299 -> {
                        // Drop any stale queued entry for this same document before draining others
                        if (payload != null) {
                            queueStore.removeByDocument(payload.document)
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
                            requestBody = bodyText,
                            acceptHeader = accept,
                            contentType = contentType,
                            percentage = payload?.percentage,
                            nowMs = nowMs,
                            summary = "$pctLabel • $bookLabel (Queued; $onyxNote)",
                            error = err
                        )
                    }

                    outcome.statusCode == 401 || outcome.statusCode == 403 -> {
                        // The upstream rejected the BRIDGE's configured
                        // credentials — the local reader did nothing wrong
                        // and must never see this as its own auth failure.
                        // Queue the progress (never drop it), ack locally,
                        // and surface the real problem in the sync status
                        // where the owner will see it. See POSTMORTEM.md.
                        val err = "Upstream HTTP ${outcome.statusCode} with the bridge's configured " +
                            "credentials — progress queued locally; check the upstream " +
                            "username / KOReader-sync password in Bridge settings"
                        enqueueAndAck(
                            docId = docId,
                            requestBody = bodyText,
                            acceptHeader = accept,
                            contentType = contentType,
                            percentage = payload?.percentage,
                            nowMs = nowMs,
                            summary = "$pctLabel • $bookLabel (Queued; $onyxNote)",
                            error = err
                        )
                    }

                    else -> {
                        // Other non-transient errors (e.g. 404/412): propagate verbatim
                        val err = "Upstream HTTP ${outcome.statusCode} on PUT " +
                            "${GeneratedKosyncContract.PROGRESS_PUT_PATH} ($onyxNote)"
                        statusRecorder.recordError(err, queueStore.count())
                        LocalHttpResponse.fromUpstream(outcome)
                    }
                }
            }

            is UpstreamOutcome.NetworkError -> {
                val err = "Upstream unreachable (${outcome.message}) — queued for retry"
                enqueueAndAck(
                    docId = docId,
                    requestBody = bodyText,
                    acceptHeader = accept,
                    contentType = contentType,
                    percentage = payload?.percentage,
                    nowMs = nowMs,
                    summary = "$pctLabel • $bookLabel (Queued; $onyxNote)",
                    error = err
                )
            }
        }
    }

    private fun handleGetProgress(request: LocalHttpRequest, rawDocumentHash: String): LocalHttpResponse {
        val nowMs = clockMs()
        val documentHash = rawDocumentHash.lowercase()
        val config = configProvider.getConfig()
        val accept = KosyncProtocol.acceptHeader(request.header(KosyncProtocol.HEADER_ACCEPT))

        if (!config.hasUpstreamUrl) {
            val queued = queueStore.findLatestForDocument(documentHash)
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
            UpstreamRequest(
                method = "GET",
                pathAndQuery = KosyncProtocol.buildGetProgressPath(rawDocumentHash),
                accept = accept,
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
                        "Upstream HTTP ${outcome.statusCode} on GET " +
                            "${GeneratedKosyncContract.PROGRESS_GET_PATH_TEMPLATE} with configured credentials",
                        queueStore.count()
                    )
                    // Same rule as PUT: a rejection of the bridge's configured
                    // credentials is the bridge's problem, not the reader's.
                    // If we hold a queued copy of this book's progress, serve
                    // it; otherwise answer with a local 502 (which Kobalt and
                    // KOReader treat as a server/network error, never as a
                    // local reader auth failure).
                    if (outcome.statusCode == 401 || outcome.statusCode == 403) {
                        val queued = queueStore.findLatestForDocument(documentHash)
                        if (queued != null) {
                            return LocalHttpResponse.json(
                                statusCode = 200,
                                jsonBody = KosyncProtocol.enrichQueuedPayloadForGet(queued.requestBody, queued.createdAtMs),
                                extraHeaders = listOf("X-Boox-KOSync-From-Queue" to "true")
                            )
                        }
                        return LocalHttpResponse.json(
                            502,
                            """{"message":"Upstream rejected the bridge's configured credentials — see Bridge sync status"}"""
                        )
                    }
                }
                LocalHttpResponse.fromUpstream(outcome)
            }

            is UpstreamOutcome.NetworkError -> {
                // Offline fallback: return latest locally queued update for this book if present
                val queued = queueStore.findLatestForDocument(documentHash)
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

    private fun enqueueAndAck(
        docId: String,
        requestBody: String,
        acceptHeader: String,
        contentType: String?,
        percentage: Double?,
        nowMs: Long,
        summary: String,
        error: String
    ): LocalHttpResponse {
        val queuedCount = queueStore.enqueueOrReplace(
            document = docId,
            requestBody = requestBody,
            acceptHeader = acceptHeader,
            contentType = contentType,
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
