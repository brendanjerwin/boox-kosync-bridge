package com.booxkosync.bridge.proxy

import com.booxkosync.bridge.data.BridgeConfigProvider
import com.booxkosync.bridge.data.SyncStatusRecorder
import com.booxkosync.bridge.domain.BookHash
import com.booxkosync.bridge.domain.EpochMillis
import com.booxkosync.bridge.domain.EpochSeconds
import com.booxkosync.bridge.domain.IncomingTimestampResolution
import com.booxkosync.bridge.domain.LocalProgressFingerprint
import com.booxkosync.bridge.domain.ProgressConflictResolver
import com.booxkosync.bridge.domain.ProgressFraction
import com.booxkosync.bridge.domain.ProgressSnapshot
import com.booxkosync.bridge.domain.ProgressSyncStateStore
import com.booxkosync.bridge.domain.PullMergeDecision
import com.booxkosync.bridge.domain.PushConflictDecision
import com.booxkosync.bridge.domain.WireBookHash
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
import org.json.JSONObject
import java.util.concurrent.locks.ReentrantLock

/**
 * Core KOSync proxy request handler.
 *
 * Implements a closed 5-endpoint KOSync surface (no generic passthrough):
 * - `GET /users/auth` — answered locally with success for ANY credentials.
 * - `POST /users/create` — answered locally with 201 for ANY credentials.
 * - `GET /healthcheck` — answered locally with `{"state":"OK"}`.
 * - `PUT /syncs/progress` — enforces newest-timestamp-wins conflict resolution
 *   via pure domain [ProgressConflictResolver] (never attaching fresh timestamps
 *   to stale or re-sent local progress, never using percentage comparisons, and
 *   treating missing/invalid timestamps as explicit errors); writes Onyx library
 *   DB + forwards upstream using canonical generated path & bridge-configured
 *   credentials; queues with original event timestamp on offline/429/5xx/401/403.
 * - `GET /syncs/progress/{bookHash}` — forwards upstream using canonical
 *   generated path & bridge-configured credentials, merges upstream vs any
 *   locally queued update strictly by newest timestamp via
 *   [ProgressConflictResolver.resolvePull] (purging stale queued rows when
 *   remote wins, serving newer local queued rows with original timestamp intact,
 *   and updating Onyx by KOSync timestamp rather than file-open `lastAccess`).
 * - Everything else is refused locally with 404 and never reaches upstream.
 *
 * SECURITY MODEL — read before "fixing" the accept-any behaviour:
 * The listener binds 127.0.0.1 only (see LoopbackProxyServer) on a
 * single-user device. Local KOSync clients (Kobalt, KOReader) may present
 * ANY username/password: the proxy never validates presented credentials,
 * never forwards them upstream, and never leaks configured upstream credentials
 * back to local callers. Do not widen the bind address.
 */
class KosyncProxyEngine(
    private val configProvider: BridgeConfigProvider,
    private val statusRecorder: SyncStatusRecorder,
    private val onyxSink: OnyxLibrarySink,
    private val queueStore: UpdateQueueStore,
    private val forwarder: UpstreamForwarder,
    private val retryScheduler: RetryScheduler,
    private val syncStateStore: ProgressSyncStateStore,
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

    private fun handleLocalAuth(request: LocalHttpRequest): LocalHttpResponse {
        val presentedUser = request.header(KosyncProtocol.HEADER_AUTH_USER)
        return LocalHttpResponse.json(
            statusCode = 200,
            jsonBody = KosyncProtocol.localAuthSuccessBody(presentedUser)
        )
    }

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
        val nowSeconds = EpochSeconds.ofPositive(now.toSeconds().value)
        val bodyText = request.body.toString(Charsets.UTF_8)
        val payload = KosyncProtocol.parseProgressPayload(bodyText)

        val config = configProvider.getConfig()
        val accept = KosyncProtocol.acceptHeader(request.header(KosyncProtocol.HEADER_ACCEPT))
        val contentType = request.header("Content-Type")
        val docHash = payload?.document

        val existingState = docHash?.let { syncStateStore.getState(it) }
        val resolvedTimestamp: IncomingTimestampResolution.Resolved? = if (payload != null) {
            when (
                val tsResolution = ProgressConflictResolver.resolveIncomingPutTimestamp(
                    document = payload.document,
                    parsedTimestamp = payload.parsedTimestamp,
                    progress = payload.progress,
                    percentage = payload.percentage,
                    lastLocal = existingState?.lastLocal,
                    liveReceiveTime = nowSeconds
                )
            ) {
                is IncomingTimestampResolution.MissingOrInvalid -> {
                    statusRecorder.recordError(tsResolution.detail, queueStore.count())
                    return LocalHttpResponse.json(400, KosyncProtocol.jsonMessage(tsResolution.detail))
                }
                is IncomingTimestampResolution.Resolved -> tsResolution
            }
        } else {
            null
        }

        val candidateTs = resolvedTimestamp?.timestamp
        val candidateSnapshot = if (payload != null) {
            payload.toSnapshot(rawBody = bodyText, timestampOverride = candidateTs)
        } else {
            null
        }

        // 1. Check against persisted remote state using pure domain newest-timestamp-wins.
        if (candidateSnapshot != null && existingState?.lastRemote != null) {
            when (val localCheck = ProgressConflictResolver.resolvePush(candidateSnapshot, existingState.lastRemote)) {
                is PushConflictDecision.MissingTimestamp -> {
                    statusRecorder.recordError(localCheck.detail, queueStore.count())
                    return LocalHttpResponse.json(400, KosyncProtocol.jsonMessage(localCheck.detail))
                }
                is PushConflictDecision.KeepRemote -> {
                    return rejectStalePut(localCheck.remote, candidateSnapshot, null)
                }
                is PushConflictDecision.PushLocal -> Unit
            }
        }

        // 2. For pre-timestamped or re-sent local state, verify upstream's current record
        //    BEFORE pushing so an unseen newer server record (e.g., book finished elsewhere)
        //    can NEVER be clobbered by stale local data stamped with server `now`.
        var preflightUnreachableError: String? = null
        if (candidateSnapshot != null &&
            resolvedTimestamp?.isOriginalOrReplayed == true &&
            config.hasUpstreamUrl
        ) {
            val wireDoc = WireBookHash.parse(candidateSnapshot.document.value)
            if (wireDoc != null) {
                val preflightOutcome = forwarder.forward(
                    UpstreamRequest(
                        method = "GET",
                        pathAndQuery = KosyncProtocol.buildGetProgressPath(wireDoc),
                        accept = accept,
                        body = null
                    )
                )
                when (preflightOutcome) {
                    is UpstreamOutcome.HttpResponse -> when {
                        preflightOutcome.statusCode == 200 -> {
                            val remoteBody = preflightOutcome.body.toString(Charsets.UTF_8)
                            val remotePayload = KosyncProtocol.parseProgressPayload(
                                remoteBody,
                                fallbackDocument = candidateSnapshot.document
                            )
                            val remoteSnap = remotePayload?.toSnapshot(remoteBody)
                            when (val decision = ProgressConflictResolver.resolvePush(candidateSnapshot, remoteSnap)) {
                                is PushConflictDecision.MissingTimestamp -> {
                                    statusRecorder.recordError(decision.detail, queueStore.count())
                                    return LocalHttpResponse.json(502, KosyncProtocol.jsonMessage(decision.detail))
                                }
                                is PushConflictDecision.KeepRemote -> {
                                    return rejectStalePut(decision.remote, candidateSnapshot, remotePayload)
                                }
                                is PushConflictDecision.PushLocal -> Unit
                            }
                        }
                        preflightOutcome.statusCode == 404 -> Unit
                        KosyncProtocol.isRetryableUpstreamStatus(preflightOutcome.statusCode) -> {
                            preflightUnreachableError =
                                "Upstream HTTP ${preflightOutcome.statusCode} checking remote state — queued for backoff retry"
                        }
                        KosyncProtocol.isAuthRejectedStatus(preflightOutcome.statusCode) -> {
                            preflightUnreachableError =
                                "Upstream HTTP ${preflightOutcome.statusCode} with the bridge's configured " +
                                    "credentials — progress queued locally; check the upstream " +
                                    "username / KOReader-sync password in Bridge settings"
                        }
                        else -> {
                            val err = "Upstream HTTP ${preflightOutcome.statusCode} checking remote state before PUT"
                            statusRecorder.recordError(err, queueStore.count())
                            return LocalHttpResponse.fromUpstream(preflightOutcome)
                        }
                    }

                    is UpstreamOutcome.NetworkError -> {
                        preflightUnreachableError =
                            "Upstream unreachable (${preflightOutcome.message}) — queued for retry"
                    }
                }
            }
        }

        // 3. Apply progress locally to Onyx Books Library (comparing KOSync timestamps ONLY)
        //    and persist local fingerprint with its original timestamp.
        val priorSyncedTs = existingState?.latestSyncedTimestamp
        val onyxResult = if (payload != null && candidateTs != null) {
            val resolvedPayload = payload.copy(timestamp = candidateTs)
            syncStateStore.recordLocal(
                payload.document,
                LocalProgressFingerprint(
                    progress = payload.progress,
                    percentage = payload.percentage,
                    timestamp = candidateTs
                )
            )
            onyxSink.applyProgress(resolvedPayload, lastSyncedTimestamp = priorSyncedTs)
        } else {
            OnyxWriteResult.Ignored("No parseable progress payload")
        }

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
                eventTimestamp = candidateTs,
                now = now,
                summary = "$pctLabel • $bookLabel (Queued; $onyxNote)",
                error = error
            )
        }

        if (preflightUnreachableError != null) {
            return queuePut(preflightUnreachableError)
        }

        // 4. If upstream URL is not yet configured, queue durably preserving original timestamp.
        if (!config.hasUpstreamUrl) {
            return queuePut("Upstream URL not configured — queued locally")
        }

        // 5. Forward directly to upstream on this reader-triggered wake, using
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
                        if (payload != null && candidateTs != null) {
                            val serverTs = KosyncProtocol.extractResponseTimestamp(
                                outcome.body.toString(Charsets.UTF_8)
                            ) ?: candidateTs
                            syncStateStore.recordRemote(
                                ProgressSnapshot(
                                    document = payload.document,
                                    progress = payload.progress,
                                    percentage = payload.percentage,
                                    timestamp = serverTs,
                                    rawBody = bodyText
                                )
                            )
                        }
                        // Drop any older queued entry for this same document before draining others.
                        if (docHash != null) {
                            queueStore.removeByDocument(docHash)
                        }
                        // Piggyback drain of previously queued offline updates (non-blocking if
                        // WorkManager is already actively draining the queue).
                        var piggybackError: String? = null
                        var remaining = queueStore.count()
                        if (remaining > 0) {
                            when (
                                val flushOutcome = UpstreamQueueFlusher(
                                    configProvider = configProvider,
                                    statusRecorder = statusRecorder,
                                    queueStore = queueStore,
                                    forwarder = forwarder,
                                    syncStateStore = syncStateStore,
                                    onyxSink = onyxSink,
                                    clock = clock,
                                    flushLock = flushLock
                                ).flushAll(skipIfBusy = true)
                            ) {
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

    private fun rejectStalePut(
        remote: ProgressSnapshot,
        rejectedCandidate: ProgressSnapshot,
        remotePayload: KosyncProtocol.ProgressPayload?
    ): LocalHttpResponse {
        val doc = remote.document
        val priorSyncedTs = syncStateStore.getState(doc)?.latestSyncedTimestamp
        syncStateStore.recordRemote(remote)
        // Purge any queued stale entry for this document too.
        val remaining = queueStore.removeByDocument(doc)
        onQueueChanged(remaining)
        // Keep Onyx Library aligned with the newer remote progress.
        val payloadToApply = remotePayload
            ?: KosyncProtocol.parseProgressPayload(remote.rawBody, fallbackDocument = doc)
                ?.copy(timestamp = remote.timestamp)
        if (payloadToApply != null && payloadToApply.percentage?.isPositive == true) {
            onyxSink.applyProgress(payloadToApply, lastSyncedTimestamp = priorSyncedTs)
        }

        val err = "Blocked stale progress push (${doc.shortLabel()}): " +
            "${KosyncProtocol.formatPercentLabel(rejectedCandidate.percentage)} (ts=${rejectedCandidate.timestamp}) " +
            "<= server ${KosyncProtocol.formatPercentLabel(remote.percentage)} (ts=${remote.timestamp})"
        statusRecorder.recordError(err, remaining)
        val ackTs = requireNotNull(remote.timestamp)
        return LocalHttpResponse.json(
            statusCode = 200,
            jsonBody = KosyncProtocol.formatPutAck(doc, ackTs),
            extraHeaders = listOf("X-Boox-KOSync-Dropped" to "stale")
        )
    }

    private fun handleGetProgress(request: LocalHttpRequest, wireDoc: WireBookHash): LocalHttpResponse {
        val now = clock()
        val documentHash = wireDoc.normalized
        val config = configProvider.getConfig()
        val accept = KosyncProtocol.acceptHeader(request.header(KosyncProtocol.HEADER_ACCEPT))

        if (!config.hasUpstreamUrl) {
            resolveOfflineGetFallback(documentHash)?.let { return it }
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
                    val remotePayload = KosyncProtocol.parseProgressPayload(bodyText, fallbackDocument = documentHash)
                    val remoteSnapshot = remotePayload?.toSnapshot(bodyText)
                    val queuedSnapshot = queuedSnapshotFor(documentHash)

                    when (val decision = ProgressConflictResolver.resolvePull(remoteSnapshot, queuedSnapshot)) {
                        PullMergeDecision.NoProgress ->
                            LocalHttpResponse.fromUpstream(outcome)

                        is PullMergeDecision.MissingTimestamp -> {
                            statusRecorder.recordError(decision.detail, queueStore.count())
                            LocalHttpResponse.json(502, KosyncProtocol.jsonMessage(decision.detail))
                        }

                        is PullMergeDecision.UseRemote -> {
                            if (decision.staleLocalToDiscard != null) {
                                val remaining = queueStore.removeByDocument(documentHash)
                                onQueueChanged(remaining)
                            }
                            applyWinningRemoteOnGet(documentHash, decision.winner, remotePayload, now)
                            LocalHttpResponse.fromUpstream(outcome)
                        }

                        is PullMergeDecision.UseLocal -> {
                            decision.supersededRemote?.let { syncStateStore.recordRemote(it) }
                            retryScheduler.scheduleRetry()
                            val localTs = requireNotNull(decision.winner.timestamp)
                            LocalHttpResponse.json(
                                statusCode = 200,
                                jsonBody = KosyncProtocol.enrichQueuedPayloadForGet(decision.winner.rawBody, localTs),
                                extraHeaders = listOf("X-Boox-KOSync-From-Queue" to "true")
                            )
                        }
                    }
                } else if (outcome.statusCode == 404) {
                    // Server reports no progress yet — if we have a valid timestamped local queued
                    // record, serve it with its original timestamp intact.
                    val queuedSnapshot = queuedSnapshotFor(documentHash)
                    when (val decision = ProgressConflictResolver.resolvePull(remote = null, local = queuedSnapshot)) {
                        is PullMergeDecision.UseLocal -> {
                            retryScheduler.scheduleRetry()
                            val localTs = requireNotNull(decision.winner.timestamp)
                            LocalHttpResponse.json(
                                statusCode = 200,
                                jsonBody = KosyncProtocol.enrichQueuedPayloadForGet(decision.winner.rawBody, localTs),
                                extraHeaders = listOf("X-Boox-KOSync-From-Queue" to "true")
                            )
                        }
                        is PullMergeDecision.MissingTimestamp -> {
                            statusRecorder.recordError(decision.detail, queueStore.count())
                            LocalHttpResponse.json(502, KosyncProtocol.jsonMessage(decision.detail))
                        }
                        else -> LocalHttpResponse.fromUpstream(outcome)
                    }
                } else if (KosyncProtocol.isAuthRejectedStatus(outcome.statusCode) || outcome.statusCode == 412) {
                    statusRecorder.recordError(
                        "Upstream HTTP ${outcome.statusCode} on GET " +
                            "${GeneratedKosyncContract.PROGRESS_GET_PATH_TEMPLATE} with configured credentials",
                        queueStore.count()
                    )
                    if (KosyncProtocol.isAuthRejectedStatus(outcome.statusCode)) {
                        resolveOfflineGetFallback(documentHash)?.let { return it }
                        return LocalHttpResponse.json(
                            502,
                            KosyncProtocol.jsonMessage(
                                "Upstream rejected the bridge's configured credentials — see Bridge sync status"
                            )
                        )
                    }
                    LocalHttpResponse.fromUpstream(outcome)
                } else {
                    LocalHttpResponse.fromUpstream(outcome)
                }
            }

            is UpstreamOutcome.NetworkError -> {
                resolveOfflineGetFallback(documentHash)?.let { return it }
                statusRecorder.recordError(
                    "Upstream unreachable on GET progress: ${outcome.message}",
                    queueStore.count()
                )
                LocalHttpResponse.json(502, KosyncProtocol.jsonMessage("Upstream KOSync server unreachable"))
            }
        }
    }

    private fun applyWinningRemoteOnGet(
        documentHash: BookHash,
        winner: ProgressSnapshot,
        remotePayload: KosyncProtocol.ProgressPayload?,
        now: EpochMillis
    ) {
        val priorSyncedTs = syncStateStore.getState(documentHash)?.latestSyncedTimestamp
        syncStateStore.recordRemote(winner)
        val payload = remotePayload?.copy(timestamp = winner.timestamp) ?: return
        if (payload.percentage?.isPositive == true) {
            val onyxResult = onyxSink.applyProgress(payload, lastSyncedTimestamp = priorSyncedTs)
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

    private fun queuedSnapshotFor(documentHash: BookHash): ProgressSnapshot? {
        val queued = queueStore.findLatestForDocument(documentHash) ?: return null
        val parsed = KosyncProtocol.parseProgressPayload(queued.requestBody, fallbackDocument = documentHash)
        return ProgressSnapshot(
            document = documentHash,
            progress = parsed?.progress,
            percentage = queued.percentage ?: parsed?.percentage,
            timestamp = queued.eventTimestamp,
            rawBody = queued.requestBody
        )
    }

    private fun resolveOfflineGetFallback(documentHash: BookHash): LocalHttpResponse? {
        val queued = queueStore.findLatestForDocument(documentHash) ?: return null
        val parsed = KosyncProtocol.parseProgressPayload(queued.requestBody, fallbackDocument = documentHash)
        val queuedSnap = ProgressSnapshot(
            document = documentHash,
            progress = parsed?.progress,
            percentage = queued.percentage ?: parsed?.percentage,
            timestamp = queued.eventTimestamp,
            rawBody = queued.requestBody
        )
        val knownRemote = syncStateStore.getState(documentHash)?.lastRemote

        return when (val decision = ProgressConflictResolver.resolvePull(remote = knownRemote, local = queuedSnap)) {
            is PullMergeDecision.UseLocal -> {
                val originalTs = requireNotNull(decision.winner.timestamp)
                LocalHttpResponse.json(
                    statusCode = 200,
                    jsonBody = KosyncProtocol.enrichQueuedPayloadForGet(decision.winner.rawBody, originalTs),
                    extraHeaders = listOf("X-Boox-KOSync-From-Queue" to "true")
                )
            }
            is PullMergeDecision.UseRemote -> {
                // Queued update is older than or equal to already-synced remote state: purge stale queue.
                val remaining = queueStore.remove(queued.id)
                onQueueChanged(remaining)
                statusRecorder.recordError(
                    "Dropped stale queued GET fallback (${documentHash.shortLabel()}): " +
                        "ts=${queuedSnap.timestamp} <= synced ts=${decision.winner.timestamp}",
                    remaining
                )
                null
            }
            is PullMergeDecision.MissingTimestamp -> {
                statusRecorder.recordError(decision.detail, queueStore.count())
                null
            }
            PullMergeDecision.NoProgress -> null
        }
    }

    private fun enqueueAndAck(
        document: BookHash?,
        requestBody: String,
        acceptHeader: String,
        contentType: String?,
        percentage: ProgressFraction?,
        eventTimestamp: EpochSeconds?,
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
            eventTimestamp = eventTimestamp,
            createdAt = now,
            initialError = error
        )
        retryScheduler.scheduleRetry()
        statusRecorder.recordQueued(now, summary, queuedCount, error)
        onQueueChanged(queuedCount)

        val ackBody = if (document != null && eventTimestamp != null) {
            KosyncProtocol.formatPutAck(document, eventTimestamp)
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
            is OnyxWriteResult.SkippedLocalNewer -> "Onyx kept newer synced progress"
            is OnyxWriteResult.NotFoundInOnyx -> "not indexed in Onyx"
            is OnyxWriteResult.PermissionMissing -> "need All Files Access"
            is OnyxWriteResult.ProviderUnavailable -> "Onyx unavailable"
            is OnyxWriteResult.Ignored -> "Onyx skipped"
        }
    }
}
