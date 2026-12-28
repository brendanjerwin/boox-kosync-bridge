package com.booxkosync.bridge.queue

import com.booxkosync.bridge.data.BridgeConfigProvider
import com.booxkosync.bridge.data.SyncStatusRecorder
import com.booxkosync.bridge.domain.BookHash
import com.booxkosync.bridge.domain.EpochMillis
import com.booxkosync.bridge.domain.LocalProgressFingerprint
import com.booxkosync.bridge.domain.ProgressConflictResolver
import com.booxkosync.bridge.domain.ProgressSnapshot
import com.booxkosync.bridge.domain.ProgressSyncStateStore
import com.booxkosync.bridge.domain.PushConflictDecision
import com.booxkosync.bridge.domain.WireBookHash
import com.booxkosync.bridge.kosync.GeneratedKosyncContract
import com.booxkosync.bridge.kosync.KosyncProtocol
import com.booxkosync.bridge.kosync.UpstreamForwarder
import com.booxkosync.bridge.kosync.UpstreamOutcome
import com.booxkosync.bridge.kosync.UpstreamRequest
import com.booxkosync.bridge.onyx.OnyxLibrarySink
import java.util.concurrent.locks.ReentrantLock

sealed class FlushOutcome {
    data class AllFlushed(val flushedCount: Int) : FlushOutcome()
    data object AlreadyInProgress : FlushOutcome()
    data class RetryableFailure(
        val flushedCount: Int,
        val remainingCount: Int,
        val error: String
    ) : FlushOutcome()

    data class NonRetryableFailure(
        val flushedCount: Int,
        val remainingCount: Int,
        val error: String
    ) : FlushOutcome()
}

/**
 * Drains persisted store-and-forward KOSync updates to the configured upstream server.
 * Never drops valid queued progress on network or credential failure.
 *
 * Concurrency, newest-timestamp-wins conflict resolution, and credential invariants:
 * - Serialized by [flushLock] (defaulting to a process-wide lock) so live
 *   piggyback drains ([com.booxkosync.bridge.proxy.KosyncProxyEngine]) and
 *   background WorkManager drains ([UpstreamFlushWorker]) never run concurrently
 *   or duplicate upstream PUTs.
 * - Re-checks [UpdateQueueStore.containsId] immediately before each send so an
 *   item already superseded and removed by a concurrent live PUT is skipped.
 * - Before replaying ANY queued PUT for a document, fetches the server's current
 *   state (`GET /syncs/progress/{doc}`) and runs pure domain
 *   [ProgressConflictResolver.resolvePush] comparing ONLY the records' own
 *   [com.booxkosync.bridge.domain.EpochSeconds] timestamps:
 *   - If upstream holds a newer or equal timestamp, the stale queued item is
 *     NEVER pushed (preventing the upstream server from stamping stale data with
 *     `now` and clobbering newer/finished progress); instead the stale row is
 *     removed and the server's newer progress is adopted into [syncStateStore]
 *     and [onyxSink].
 *   - If the queued item's original timestamp is strictly newer (even with a
 *     lower percentage, e.g., legitimate re-reading), it is pushed normally.
 *   - If either record lacks a usable timestamp, fails explicitly without
 *     defaulting to `now` or dropping the queued item.
 * - Queued items hold no credentials at all; [UpstreamForwarder.forward]
 *   authenticates exclusively from [BridgeConfigProvider].
 */
class UpstreamQueueFlusher(
    private val configProvider: BridgeConfigProvider,
    private val statusRecorder: SyncStatusRecorder,
    private val queueStore: UpdateQueueStore,
    private val forwarder: UpstreamForwarder,
    private val syncStateStore: ProgressSyncStateStore,
    private val onyxSink: OnyxLibrarySink,
    private val clock: () -> EpochMillis = { EpochMillis.now() },
    private val flushLock: ReentrantLock = SHARED_FLUSH_LOCK
) {
    fun flushAll(skipIfBusy: Boolean): FlushOutcome {
        val acquired = if (skipIfBusy) {
            flushLock.tryLock()
        } else {
            flushLock.lock()
            true
        }
        if (!acquired) {
            return FlushOutcome.AlreadyInProgress
        }

        try {
            return flushLocked()
        } finally {
            flushLock.unlock()
        }
    }

    private fun flushLocked(): FlushOutcome {
        val pending = queueStore.listPending()
        if (pending.isEmpty()) {
            statusRecorder.updateQueuedCount(0)
            return FlushOutcome.AllFlushed(0)
        }

        val config = configProvider.getConfig()
        if (!config.hasUpstreamUrl) {
            val err = "Upstream KOSync URL not configured (${pending.size} queued)"
            statusRecorder.recordError(err, pending.size)
            return FlushOutcome.NonRetryableFailure(0, pending.size, err)
        }

        var flushed = 0
        for (item in pending) {
            // Skip items already superseded & removed by a newer live PUT or pull.
            if (!queueStore.containsId(item.id)) {
                continue
            }

            val itemDoc = item.document
            val parsedItem = itemDoc?.let { KosyncProtocol.parseProgressPayload(item.requestBody, it) }
            val itemPct = item.percentage ?: parsedItem?.percentage
            val accept = KosyncProtocol.acceptHeader(item.acceptHeader)

            if (itemDoc != null) {
                val candidate = ProgressSnapshot(
                    document = itemDoc,
                    progress = parsedItem?.progress,
                    percentage = itemPct,
                    timestamp = item.eventTimestamp,
                    rawBody = item.requestBody
                )

                // 1. Check persisted local sync state first (avoids unnecessary GET when already known stale).
                val knownState = syncStateStore.getState(itemDoc)
                if (knownState?.lastRemote != null) {
                    when (val localCheck = ProgressConflictResolver.resolvePush(candidate, knownState.lastRemote)) {
                        is PushConflictDecision.MissingTimestamp -> {
                            queueStore.recordAttemptFailure(item.id, localCheck.detail)
                            val remaining = queueStore.count()
                            statusRecorder.recordError(localCheck.detail, remaining)
                            return FlushOutcome.NonRetryableFailure(flushed, remaining, localCheck.detail)
                        }
                        is PushConflictDecision.KeepRemote -> {
                            discardStaleQueuedItem(item.id, itemDoc, localCheck.remote, null)
                            continue
                        }
                        is PushConflictDecision.PushLocal -> Unit
                    }
                } else if (candidate.timestamp == null) {
                    val err = "Queued KOSync update for ${itemDoc.shortLabel()} has no usable timestamp"
                    queueStore.recordAttemptFailure(item.id, err)
                    val remaining = queueStore.count()
                    statusRecorder.recordError(err, remaining)
                    return FlushOutcome.NonRetryableFailure(flushed, remaining, err)
                }

                // 2. Fetch upstream's authoritative current record before replaying queued PUT.
                val wireDoc = WireBookHash.parse(itemDoc.value)
                if (wireDoc != null) {
                    when (val preflight = fetchRemoteForPreflight(wireDoc, accept)) {
                        is PreflightResult.Retryable -> {
                            queueStore.recordAttemptFailure(item.id, preflight.error)
                            val remaining = queueStore.count()
                            statusRecorder.recordError(preflight.error, remaining)
                            return FlushOutcome.RetryableFailure(flushed, remaining, preflight.error)
                        }
                        is PreflightResult.NonRetryable -> {
                            queueStore.recordAttemptFailure(item.id, preflight.error)
                            val remaining = queueStore.count()
                            statusRecorder.recordError(preflight.error, remaining)
                            return FlushOutcome.NonRetryableFailure(flushed, remaining, preflight.error)
                        }
                        is PreflightResult.Fetched -> {
                            when (val decision = ProgressConflictResolver.resolvePush(candidate, preflight.snapshot)) {
                                is PushConflictDecision.MissingTimestamp -> {
                                    queueStore.recordAttemptFailure(item.id, decision.detail)
                                    val remaining = queueStore.count()
                                    statusRecorder.recordError(decision.detail, remaining)
                                    return FlushOutcome.NonRetryableFailure(flushed, remaining, decision.detail)
                                }
                                is PushConflictDecision.KeepRemote -> {
                                    discardStaleQueuedItem(item.id, itemDoc, decision.remote, preflight.payload)
                                    continue
                                }
                                is PushConflictDecision.PushLocal -> Unit
                            }
                        }
                    }
                }
            }

            val outcome = forwarder.forward(
                UpstreamRequest(
                    method = "PUT",
                    pathAndQuery = GeneratedKosyncContract.PROGRESS_PUT_PATH,
                    accept = accept,
                    contentType = item.contentType?.takeIf { it.isNotBlank() }
                        ?: KosyncProtocol.CONTENT_TYPE_JSON,
                    body = item.requestBody.toByteArray(Charsets.UTF_8)
                )
            )

            when (outcome) {
                is UpstreamOutcome.HttpResponse -> {
                    when {
                        outcome.statusCode in 200..299 -> {
                            flushed++
                            val now = clock()
                            if (itemDoc != null && item.eventTimestamp != null) {
                                val ackTs = KosyncProtocol.extractResponseTimestamp(
                                    outcome.body.toString(Charsets.UTF_8)
                                ) ?: item.eventTimestamp
                                syncStateStore.recordRemote(
                                    ProgressSnapshot(
                                        document = itemDoc,
                                        progress = parsedItem?.progress,
                                        percentage = itemPct,
                                        timestamp = ackTs,
                                        rawBody = item.requestBody
                                    )
                                )
                                syncStateStore.recordLocal(
                                    itemDoc,
                                    LocalProgressFingerprint(
                                        progress = parsedItem?.progress,
                                        percentage = itemPct,
                                        timestamp = item.eventTimestamp
                                    )
                                )
                            }
                            val remaining = queueStore.remove(item.id)
                            val pct = KosyncProtocol.formatPercentLabel(itemPct)
                            val shortDoc = itemDoc?.shortLabel() ?: "unknown"
                            statusRecorder.recordForwarded(
                                timestamp = now,
                                summary = "Flushed queued $pct ($shortDoc) → Upstream OK",
                                queuedCount = remaining
                            )
                        }

                        KosyncProtocol.isRetryableUpstreamStatus(outcome.statusCode) -> {
                            val err = "Upstream HTTP ${outcome.statusCode} while retrying — will back off"
                            queueStore.recordAttemptFailure(item.id, err)
                            val remaining = queueStore.count()
                            statusRecorder.recordError(err, remaining)
                            return FlushOutcome.RetryableFailure(flushed, remaining, err)
                        }

                        else -> {
                            // 401/403/404/412/3xx: keep in queue so progress is never dropped,
                            // stop retrying until credentials/URL are corrected.
                            val err = "Upstream rejected queued update with HTTP ${outcome.statusCode}"
                            queueStore.recordAttemptFailure(item.id, err)
                            val remaining = queueStore.count()
                            statusRecorder.recordError(err, remaining)
                            return FlushOutcome.NonRetryableFailure(flushed, remaining, err)
                        }
                    }
                }

                is UpstreamOutcome.NetworkError -> {
                    val err = "Upstream unreachable: ${outcome.message}"
                    queueStore.recordAttemptFailure(item.id, err)
                    val remaining = queueStore.count()
                    statusRecorder.recordError(err, remaining)
                    return FlushOutcome.RetryableFailure(flushed, remaining, err)
                }
            }
        }

        return FlushOutcome.AllFlushed(flushed)
    }

    private fun discardStaleQueuedItem(
        itemId: Long,
        document: BookHash,
        remote: ProgressSnapshot,
        remotePayload: KosyncProtocol.ProgressPayload?
    ) {
        val priorSyncedTs = syncStateStore.getState(document)?.latestSyncedTimestamp
        syncStateStore.recordRemote(remote)
        val payloadToApply = remotePayload
            ?: KosyncProtocol.parseProgressPayload(remote.rawBody, fallbackDocument = document)
                ?.copy(timestamp = remote.timestamp)
        if (payloadToApply != null && payloadToApply.percentage?.isPositive == true) {
            onyxSink.applyProgress(payloadToApply, lastSyncedTimestamp = priorSyncedTs)
        }
        val remaining = queueStore.remove(itemId)
        val remotePct = KosyncProtocol.formatPercentLabel(remote.percentage)
        statusRecorder.recordError(
            "Discarded stale queued update (${document.shortLabel()}): server has newer $remotePct (ts=${remote.timestamp})",
            remaining
        )
    }

    private sealed class PreflightResult {
        data class Fetched(
            val snapshot: ProgressSnapshot?,
            val payload: KosyncProtocol.ProgressPayload?
        ) : PreflightResult()

        data class Retryable(val error: String) : PreflightResult()
        data class NonRetryable(val error: String) : PreflightResult()
    }

    private fun fetchRemoteForPreflight(wireDoc: WireBookHash, accept: String): PreflightResult {
        val outcome = forwarder.forward(
            UpstreamRequest(
                method = "GET",
                pathAndQuery = KosyncProtocol.buildGetProgressPath(wireDoc),
                accept = accept,
                body = null
            )
        )
        return when (outcome) {
            is UpstreamOutcome.NetworkError ->
                PreflightResult.Retryable("Upstream unreachable: ${outcome.message}")

            is UpstreamOutcome.HttpResponse -> when {
                outcome.statusCode == 200 -> {
                    val bodyText = outcome.body.toString(Charsets.UTF_8)
                    val payload = KosyncProtocol.parseProgressPayload(bodyText, fallbackDocument = wireDoc.normalized)
                    PreflightResult.Fetched(
                        snapshot = payload?.toSnapshot(bodyText),
                        payload = payload
                    )
                }
                outcome.statusCode == 404 ->
                    PreflightResult.Fetched(snapshot = null, payload = null)
                KosyncProtocol.isRetryableUpstreamStatus(outcome.statusCode) ->
                    PreflightResult.Retryable("Upstream HTTP ${outcome.statusCode} while checking remote state — will back off")
                else ->
                    PreflightResult.NonRetryable("Upstream rejected pre-flush GET with HTTP ${outcome.statusCode}")
            }
        }
    }

    companion object {
        internal val SHARED_FLUSH_LOCK = ReentrantLock()
    }
}
