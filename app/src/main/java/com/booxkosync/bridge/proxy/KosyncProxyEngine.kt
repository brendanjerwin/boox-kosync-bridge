package com.booxkosync.bridge.proxy

import com.booxkosync.bridge.data.BridgeConfigProvider
import com.booxkosync.bridge.data.SyncStatusRecorder
import com.booxkosync.bridge.domain.BookHash
import com.booxkosync.bridge.domain.EpochMillis
import com.booxkosync.bridge.domain.ProgressFraction
import com.booxkosync.bridge.domain.WireBookHash
import com.booxkosync.bridge.kosync.GeneratedKosyncContract
import com.booxkosync.bridge.kosync.KosyncProtocol
import com.booxkosync.bridge.kosync.UpstreamForwarder
import com.booxkosync.bridge.kosync.UpstreamOutcome
import com.booxkosync.bridge.kosync.UpstreamRequest
import com.booxkosync.bridge.onyx.OnyxLibrarySink
import com.booxkosync.bridge.onyx.OnyxWriteResult
import com.booxkosync.bridge.queue.FlushOutcome
import com.booxkosync.bridge.queue.ProgressBaselineStore
import com.booxkosync.bridge.queue.RetryScheduler
import com.booxkosync.bridge.queue.UpdateQueueStore
import com.booxkosync.bridge.queue.UpstreamQueueFlusher
import org.json.JSONObject
import java.util.concurrent.locks.ReentrantLock

/**
 * Core KOSync proxy request handler.
 *
 * Implements a closed 5-endpoint KOSync surface (no generic passthrough):
 * - `GET /users/auth` — answered locally with success for ANY credentials.
 * - `POST /users/create` — answered locally with 201 for ANY credentials.
 * - `GET /healthcheck` — answered locally with `{"state":"OK"}`.
 * - `PUT /syncs/progress` — enforces the per-document forward-only baseline
 *   (dropping any regression below the persisted baseline without forwarding,
 *   queueing, or writing Onyx, while acking safely so the reader does not
 *   error-loop); for non-regressing updates, writes Onyx library DB + forwards
 *   upstream using canonical generated path & bridge-configured credentials
 *   (advancing the persisted baseline on 2xx); queues on offline/429/5xx/401/403.
 * - `GET /syncs/progress/{bookHash}` — forwards upstream using canonical
 *   generated path & bridge-configured credentials, advances persisted baseline
 *   and updates Onyx on 200; falls back to queued copy (never below baseline)
 *   or local 502 on offline/401/403/unconfigured.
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
    private val baselineStore: ProgressBaselineStore,
    private val onQueueChanged: (Int) -> Unit = {},
    private val clock: () -> EpochMillis = { EpochMillis.now() },
    private val flushLock: ReentrantLock = UpstreamQueueFlusher.SHARED_FLUSH_LOCK
) {

    fun handle(request: LocalHttpRequest): LocalHttpResponse {
        val method = request.method.uppercase()
        val target = request.target
        val cleanPath = KosyncProtocol.cleanRoutePath(target)

        return when {
            method == "GET" && KosyncProtocol.isUsersAuthRoute(cleanPath) ->
                handleLocalAuth(request)

            method == "POST" && KosyncProtocol.isUsersCreateRoute(cleanPath) ->
                handleLocalCreate(request)

            method == "GET" && KosyncProtocol.isHealthcheckRoute(cleanPath) ->
                LocalHttpResponse.json(200, KosyncProtocol.localHealthcheckBody())

            method == "PUT" && KosyncProtocol.isPutProgressPath(target) ->
                handlePutProgress(request)

            method == "GET" -> {
                val wireDoc = KosyncProtocol.extractWireDocumentFromGetProgressPath(target)
                if (wireDoc != null) {
                    handleGetProgress(request, wireDoc)
                } else {
                    LocalHttpResponse.json(404, KosyncProtocol.jsonMessage("Not a KOSync endpoint"))
                }
            }

            else ->
                LocalHttpResponse.json(404, KosyncProtocol.jsonMessage("Not a KOSync endpoint"))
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
     * reason. Nothing is created, nothing is sent upstream, and configured
     * credentials are never accessed.
     */
    private fun handleLocalCreate(request: LocalHttpRequest): LocalHttpResponse {
        val bodyUser = try {
            val obj = JSONObject(request.body.toString(Charsets.UTF_8))
            val field = GeneratedKosyncContract.AUTH_USER_FIELD
            if (obj.has(field) && !obj.isNull(field)) (obj.opt(field) as? String)?.takeIf { it.isNotBlank() } else null
        } catch (_: Exception) {
            null
        }
        val username = bodyUser ?: request.header(KosyncProtocol.HEADER_AUTH_USER)
        return LocalHttpResponse.json(
            statusCode = GeneratedKosyncContract.CREATE_SUCCESS_STATUS,
            jsonBody = KosyncProtocol.localCreateSuccessBody(username)
        )
    }

    private fun handlePutProgress(request: LocalHttpRequest): LocalHttpResponse {
        val now = clock()
        val bodyText = request.body.toString(Charsets.UTF_8)
        val payload = KosyncProtocol.parseProgressPayload(bodyText)

        // Forward-only regression guard (see REVIEW.md F-00):
        // Never allow a PUT whose percentage is below the persisted per-document
        // baseline (most recent pulled or forwarded progress) to cross the proxy.
        // Drop it, record visibly with both percentages, and return a contract-safe
        // 200 {"document":...,"timestamp":...} ack so the reader never error-loops.
        if (payload != null && payload.percentage != null) {
            val baseline = baselineStore.getBaseline(payload.document)
            if (baseline != null && payload.percentage < baseline) {
                val err = "Dropped progress regression (${payload.document.shortLabel()}): " +
                    "${payload.percentage.toPercentLabel()} < baseline ${baseline.toPercentLabel()}"
                statusRecorder.recordError(err, queueStore.count())
                return LocalHttpResponse.json(
                    statusCode = 200,
                    jsonBody = KosyncProtocol.formatPutAck(payload.document, now.toSeconds()),
                    extraHeaders = listOf("X-Boox-KOSync-Dropped" to "regression")
                )
            }
        }

        // 1. Write progress locally to Onyx Books Library immediately (works even offline).
        val onyxResult = if (payload != null) {
            onyxSink.applyProgress(payload, protectNewerLocal = false)
        } else {
            OnyxWriteResult.Ignored("No parseable progress payload")
        }

        val config = configProvider.getConfig()
        val accept = KosyncProtocol.acceptHeader(request.header(KosyncProtocol.HEADER_ACCEPT))
        val contentType = request.header("Content-Type")
        val docHash = payload?.document
        val pctLabel = KosyncProtocol.formatPercentLabel(payload?.percentage)
        val bookLabel = formatBookLabel(onyxResult, docHash)
        val onyxNote = formatOnyxNote(onyxResult)

        fun queuePut(error: String): LocalHttpResponse {
            return enqueueAndAck(
                document = docHash,
                requestBody = bodyText,
                acceptHeader = accept,
                contentType = contentType,
                percentage = payload?.percentage,
                now = now,
                summary = "$pctLabel • $bookLabel (Queued; $onyxNote)",
                error = error
            )
        }

        // 2. If upstream URL is not yet configured, queue durably so progress is never dropped.
        if (!config.hasUpstreamUrl) {
            return queuePut("Upstream URL not configured — queued locally")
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
                        // Advance persisted per-document forward-only baseline on successful PUT.
                        if (payload?.percentage != null) {
                            baselineStore.recordForwardProgress(payload.document, payload.percentage, now)
                        }
                        // Drop any stale queued entry for this same document before draining others.
                        if (docHash != null) {
                            queueStore.removeByDocument(docHash)
                        }
                        // Piggyback drain of previously queued offline updates (non-blocking if
                        // WorkManager is already actively draining the queue).
                        var piggybackError: String? = null
                        var remaining = queueStore.count()
                        if (remaining > 0) {
                            when (val flushOutcome = UpstreamQueueFlusher(
                                configProvider = configProvider,
                                statusRecorder = statusRecorder,
                                queueStore = queueStore,
                                forwarder = forwarder,
                                baselineStore = baselineStore,
                                clock = clock,
                                flushLock = flushLock
                            ).flushAll(skipIfBusy = true)) {
                                is FlushOutcome.RetryableFailure -> {
                                    piggybackError = flushOutcome.error
                                    retryScheduler.scheduleRetry()
                                }
                                is FlushOutcome.NonRetryableFailure -> {
                                    piggybackError = flushOutcome.error
                                }
                                is FlushOutcome.AllFlushed,
                                is FlushOutcome.AlreadyInProgress -> Unit
                            }
                            remaining = queueStore.count()
                        }
                        val summary = "$pctLabel • $bookLabel (Upstream OK; $onyxNote)"
                        if (piggybackError != null) {
                            statusRecorder.recordQueued(now, summary, remaining, piggybackError)
                        } else {
                            statusRecorder.recordForwarded(now, summary, remaining)
                        }
                        onQueueChanged(remaining)
                        LocalHttpResponse.fromUpstream(outcome)
                    }

                    KosyncProtocol.isRetryableUpstreamStatus(outcome.statusCode) ->
                        queuePut("Upstream HTTP ${outcome.statusCode} — queued for backoff retry")

                    KosyncProtocol.isAuthRejectedStatus(outcome.statusCode) ->
                        queuePut(
                            "Upstream HTTP ${outcome.statusCode} with the bridge's configured " +
                                "credentials — progress queued locally; check the upstream " +
                                "username / KOReader-sync password in Bridge settings"
                        )

                    else -> {
                        val err = "Upstream HTTP ${outcome.statusCode} on PUT " +
                            "${GeneratedKosyncContract.PROGRESS_PUT_PATH} ($onyxNote)"
                        statusRecorder.recordError(err, queueStore.count())
                        LocalHttpResponse.fromUpstream(outcome)
                    }
                }
            }

            is UpstreamOutcome.NetworkError ->
                queuePut("Upstream unreachable (${outcome.message}) — queued for retry")
        }
    }

    private fun handleGetProgress(request: LocalHttpRequest, wireDoc: WireBookHash): LocalHttpResponse {
        val now = clock()
        val documentHash = wireDoc.normalized
        val config = configProvider.getConfig()
        val accept = KosyncProtocol.acceptHeader(request.header(KosyncProtocol.HEADER_ACCEPT))

        if (!config.hasUpstreamUrl) {
            queuedGetFallbackResponse(documentHash)?.let { return it }
            val err = "Upstream KOSync URL not configured"
            statusRecorder.recordError(err, queueStore.count())
            return LocalHttpResponse.json(502, KosyncProtocol.jsonMessage(err))
        }

        val outcome = forwarder.forward(
            UpstreamRequest(
                method = "GET",
                pathAndQuery = KosyncProtocol.buildGetProgressPath(wireDoc),
                accept = accept,
                body = null
            )
        )

        return when (outcome) {
            is UpstreamOutcome.HttpResponse -> {
                if (outcome.statusCode == 200) {
                    val bodyText = outcome.body.toString(Charsets.UTF_8)
                    val payload = KosyncProtocol.parseProgressPayload(bodyText, fallbackDocument = documentHash)
                    if (payload?.percentage != null) {
                        // Record pulled progress in the persisted forward-only baseline.
                        baselineStore.recordForwardProgress(documentHash, payload.percentage, now)
                        if (payload.percentage.isPositive) {
                            val onyxResult = onyxSink.applyProgress(payload, protectNewerLocal = true)
                            if (onyxResult is OnyxWriteResult.Updated) {
                                val pct = KosyncProtocol.formatPercentLabel(payload.percentage)
                                statusRecorder.recordForwarded(
                                    timestamp = now,
                                    summary = "Pulled $pct • ${onyxResult.bookTitle} (Onyx updated)",
                                    queuedCount = queueStore.count()
                                )
                            }
                        }
                    }
                } else if (KosyncProtocol.isAuthRejectedStatus(outcome.statusCode) || outcome.statusCode == 412) {
                    statusRecorder.recordError(
                        "Upstream HTTP ${outcome.statusCode} on GET " +
                            "${GeneratedKosyncContract.PROGRESS_GET_PATH_TEMPLATE} with configured credentials",
                        queueStore.count()
                    )
                    if (KosyncProtocol.isAuthRejectedStatus(outcome.statusCode)) {
                        queuedGetFallbackResponse(documentHash)?.let { return it }
                        return LocalHttpResponse.json(
                            502,
                            KosyncProtocol.jsonMessage(
                                "Upstream rejected the bridge's configured credentials — see Bridge sync status"
                            )
                        )
                    }
                }
                LocalHttpResponse.fromUpstream(outcome)
            }

            is UpstreamOutcome.NetworkError -> {
                queuedGetFallbackResponse(documentHash)?.let { return it }
                statusRecorder.recordError(
                    "Upstream unreachable on GET progress: ${outcome.message}",
                    queueStore.count()
                )
                LocalHttpResponse.json(502, KosyncProtocol.jsonMessage("Upstream KOSync server unreachable"))
            }
        }
    }

    private fun queuedGetFallbackResponse(documentHash: BookHash): LocalHttpResponse? {
        val queued = queueStore.findLatestForDocument(documentHash) ?: return null
        val baseline = baselineStore.getBaseline(documentHash)
        val queuedPct = queued.percentage
            ?: KosyncProtocol.parseProgressPayload(queued.requestBody, fallbackDocument = documentHash)?.percentage
        // Never serve a queued body whose percentage is below the persisted baseline.
        if (baseline != null && (queuedPct == null || queuedPct < baseline)) {
            val remaining = queueStore.remove(queued.id)
            statusRecorder.recordError(
                "Dropped queued GET fallback regression (${documentHash.shortLabel()}): " +
                    "${KosyncProtocol.formatPercentLabel(queuedPct)} < baseline ${baseline.toPercentLabel()}",
                remaining
            )
            return null
        }
        return LocalHttpResponse.json(
            statusCode = 200,
            jsonBody = KosyncProtocol.enrichQueuedPayloadForGet(queued.requestBody, queued.createdAt),
            extraHeaders = listOf("X-Boox-KOSync-From-Queue" to "true")
        )
    }

    private fun enqueueAndAck(
        document: BookHash?,
        requestBody: String,
        acceptHeader: String,
        contentType: String?,
        percentage: ProgressFraction?,
        now: EpochMillis,
        summary: String,
        error: String
    ): LocalHttpResponse {
        val queuedCount = queueStore.enqueueOrReplace(
            document = document,
            requestBody = requestBody,
            acceptHeader = acceptHeader,
            contentType = contentType,
            percentage = percentage,
            createdAt = now,
            initialError = error
        )
        retryScheduler.scheduleRetry()
        statusRecorder.recordQueued(now, summary, queuedCount, error)
        onQueueChanged(queuedCount)

        val ackBody = if (document != null) {
            KosyncProtocol.formatPutAck(document, now.toSeconds())
        } else {
            KosyncProtocol.jsonMessage("Queued")
        }
        return LocalHttpResponse.json(
            statusCode = 200,
            jsonBody = ackBody,
            extraHeaders = listOf("X-Boox-KOSync-Queued" to "true")
        )
    }

    private fun formatBookLabel(onyxResult: OnyxWriteResult, docHash: BookHash?): String {
        return when (onyxResult) {
            is OnyxWriteResult.Updated -> onyxResult.bookTitle
            is OnyxWriteResult.Unchanged -> onyxResult.bookTitle
            is OnyxWriteResult.SkippedLocalNewer -> onyxResult.bookTitle
            else -> docHash?.shortLabel() ?: "unknown"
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
