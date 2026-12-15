package com.booxkosync.bridge.queue

import com.booxkosync.bridge.data.BridgeConfigProvider
import com.booxkosync.bridge.data.SyncStatusRecorder
import com.booxkosync.bridge.domain.EpochMillis
import com.booxkosync.bridge.kosync.GeneratedKosyncContract
import com.booxkosync.bridge.kosync.KosyncProtocol
import com.booxkosync.bridge.kosync.UpstreamForwarder
import com.booxkosync.bridge.kosync.UpstreamOutcome
import com.booxkosync.bridge.kosync.UpstreamRequest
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
 * Concurrency, regression, and credential invariants:
 * - Serialized by [flushLock] (defaulting to a process-wide lock) so live
 *   piggyback drains ([KosyncProxyEngine]) and background WorkManager drains
 *   ([UpstreamFlushWorker]) never run concurrently or duplicate upstream PUTs.
 * - Re-checks [UpdateQueueStore.containsId] immediately before each send so an
 *   item already superseded and removed by a concurrent live PUT is skipped.
 * - Drops any queued item whose percentage is below the persisted per-document
 *   forward-only baseline in [baselineStore] instead of replaying a regression.
 * - Advances [baselineStore] whenever a queued PUT succeeds upstream (2xx).
 * - Queued items hold no credentials at all; [UpstreamForwarder.forward]
 *   authenticates exclusively from [BridgeConfigProvider].
 */
class UpstreamQueueFlusher(
    private val configProvider: BridgeConfigProvider,
    private val statusRecorder: SyncStatusRecorder,
    private val queueStore: UpdateQueueStore,
    private val forwarder: UpstreamForwarder,
    private val baselineStore: ProgressBaselineStore,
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
            // Skip items already superseded & removed by a newer live PUT.
            if (!queueStore.containsId(item.id)) {
                continue
            }

            // Forward-only regression guard: never replay a queued update below
            // the persisted per-document baseline.
            val itemDoc = item.document
            val itemPct = item.percentage
                ?: itemDoc?.let { KosyncProtocol.parseProgressPayload(item.requestBody, it)?.percentage }
            val baseline = itemDoc?.let { baselineStore.getBaseline(it) }
            if (baseline != null && itemPct != null && itemPct < baseline) {
                val remaining = queueStore.remove(item.id)
                statusRecorder.recordError(
                    "Dropped queued progress regression (${itemDoc.shortLabel()}): " +
                        "${itemPct.toPercentLabel()} < baseline ${baseline.toPercentLabel()}",
                    remaining
                )
                continue
            }

            val outcome = forwarder.forward(
                UpstreamRequest(
                    method = "PUT",
                    pathAndQuery = GeneratedKosyncContract.PROGRESS_PUT_PATH,
                    accept = KosyncProtocol.acceptHeader(item.acceptHeader),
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
                            if (itemDoc != null && itemPct != null) {
                                baselineStore.recordForwardProgress(itemDoc, itemPct, now)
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

    companion object {
        internal val SHARED_FLUSH_LOCK = ReentrantLock()
    }
}
