package com.booxkosync.bridge.queue

import com.booxkosync.bridge.data.BridgeConfigProvider
import com.booxkosync.bridge.data.SyncStatusRecorder
import com.booxkosync.bridge.kosync.KosyncProtocol
import com.booxkosync.bridge.kosync.UpstreamForwarder
import com.booxkosync.bridge.kosync.UpstreamOutcome
import com.booxkosync.bridge.kosync.UpstreamRequest

sealed class FlushOutcome {
    data class AllFlushed(val flushedCount: Int) : FlushOutcome()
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
 * Never drops queued progress on network or credential failure.
 */
class UpstreamQueueFlusher(
    private val configProvider: BridgeConfigProvider,
    private val statusRecorder: SyncStatusRecorder,
    private val queueStore: UpdateQueueStore,
    private val forwarder: UpstreamForwarder,
    private val clockMs: () -> Long = { System.currentTimeMillis() }
) {
    fun flushAll(): FlushOutcome {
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
            val headers = buildMap {
                val user = item.authUser?.takeIf { it.isNotBlank() } ?: config.username.takeIf { it.isNotBlank() }
                val key = item.authKey?.takeIf { it.isNotBlank() } ?: config.authKey.takeIf { it.isNotBlank() }
                if (user != null) put(KosyncProtocol.HEADER_AUTH_USER, user)
                if (key != null) put(KosyncProtocol.HEADER_AUTH_KEY, key)
                put(
                    KosyncProtocol.HEADER_ACCEPT,
                    item.acceptHeader?.takeIf { it.isNotBlank() } ?: KosyncProtocol.ACCEPT_V1
                )
                put(
                    "Content-Type",
                    item.contentType?.takeIf { it.isNotBlank() } ?: KosyncProtocol.CONTENT_TYPE_JSON
                )
            }

            val outcome = forwarder.forward(
                baseUrl = config.upstreamUrl,
                request = UpstreamRequest(
                    method = "PUT",
                    pathAndQuery = item.requestPath,
                    headers = headers,
                    body = item.requestBody.toByteArray(Charsets.UTF_8)
                )
            )

            when (outcome) {
                is UpstreamOutcome.HttpResponse -> {
                    when {
                        outcome.statusCode in 200..299 -> {
                            flushed++
                            val remaining = queueStore.remove(item.id)
                            val pct = KosyncProtocol.formatPercentLabel(item.percentage)
                            val shortDoc = item.document.take(8)
                            statusRecorder.recordForwarded(
                                timestampMs = clockMs(),
                                summary = "Flushed queued $pct ($shortDoc…) → Upstream OK",
                                queuedCount = remaining
                            )
                        }

                        outcome.statusCode == 429 || outcome.statusCode >= 500 -> {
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
}
