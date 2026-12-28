package com.booxkosync.bridge.queue

import android.content.Context
import android.util.Log
import androidx.work.BackoffPolicy
import androidx.work.Constraints
import androidx.work.ExistingWorkPolicy
import androidx.work.NetworkType
import androidx.work.OneTimeWorkRequestBuilder
import androidx.work.WorkManager
import androidx.work.Worker
import androidx.work.WorkerParameters
import com.booxkosync.bridge.data.ConfigStore
import com.booxkosync.bridge.kosync.OkHttpUpstreamForwarder
import com.booxkosync.bridge.onyx.BookHashCacheDb
import com.booxkosync.bridge.onyx.OnyxBookSyncWriter
import com.booxkosync.bridge.onyx.OnyxMetadataStore
import com.booxkosync.bridge.service.KosyncProxyService
import com.booxkosync.bridge.tailnet.AndroidTailnetConnector
import java.util.concurrent.TimeUnit

interface RetryScheduler {
    fun scheduleRetry()
    fun scheduleImmediateFlush()
}

/**
 * OS-scheduled WorkManager retry worker for queued upstream KOSync updates.
 *
 * Uses NetworkType.CONNECTED + EXPONENTIAL backoff (OS-batched network windows),
 * zero held wakelocks, zero hand-rolled timers, and zero idle periodic polling.
 */
class UpstreamFlushWorker(
    appContext: Context,
    workerParams: WorkerParameters
) : Worker(appContext, workerParams) {

    override fun doWork(): Result {
        val configStore = ConfigStore(applicationContext)
        val queueStore = SqlitePendingUpdateStore.getInstance(applicationContext)
        val hashCacheDb = BookHashCacheDb.getInstance(applicationContext)
        val onyxWriter = OnyxBookSyncWriter(
            context = applicationContext,
            metadataStore = OnyxMetadataStore(applicationContext),
            hashCache = hashCacheDb
        )

        return AndroidTailnetConnector.createEnsurer(applicationContext).use { tailnetEnsurer ->
            OkHttpUpstreamForwarder(configStore, tailnetEnsurer).use { forwarder ->
                val flusher = UpstreamQueueFlusher(
                    configProvider = configStore,
                    statusRecorder = configStore,
                    queueStore = queueStore,
                    forwarder = forwarder,
                    syncStateStore = queueStore,
                    onyxSink = onyxWriter
                )
                val outcome = flusher.flushAll(skipIfBusy = false)
                KosyncProxyService.notifyQueueCountChanged(applicationContext)
                when (outcome) {
                    is FlushOutcome.AllFlushed -> {
                        Log.i(TAG, "Flushed ${outcome.flushedCount} queued KOSync update(s)")
                        Result.success()
                    }
                    is FlushOutcome.AlreadyInProgress -> {
                        Log.i(TAG, "Queue flush already in progress")
                        Result.success()
                    }
                    is FlushOutcome.RetryableFailure -> {
                        Log.w(TAG, "Flush retryable failure (${outcome.remainingCount} remaining): ${outcome.error}")
                        Result.retry()
                    }
                    is FlushOutcome.NonRetryableFailure -> {
                        Log.w(TAG, "Flush non-retryable failure (${outcome.remainingCount} remaining): ${outcome.error}")
                        Result.failure()
                    }
                }
            }
        }
    }

    companion object {
        private const val TAG = "UpstreamFlushWorker"
        private const val UNIQUE_WORK_NAME = "boox_kosync_upstream_flush"

        fun createScheduler(context: Context): RetryScheduler {
            val appCtx = context.applicationContext
            return object : RetryScheduler {
                override fun scheduleRetry() = enqueue(appCtx, ExistingWorkPolicy.KEEP)
                override fun scheduleImmediateFlush() = enqueue(appCtx, ExistingWorkPolicy.REPLACE)
            }
        }

        fun enqueue(context: Context, policy: ExistingWorkPolicy = ExistingWorkPolicy.KEEP) {
            val constraints = Constraints.Builder()
                .setRequiredNetworkType(NetworkType.CONNECTED)
                .build()

            val request = OneTimeWorkRequestBuilder<UpstreamFlushWorker>()
                .setConstraints(constraints)
                .setBackoffCriteria(BackoffPolicy.EXPONENTIAL, INITIAL_BACKOFF_MINUTES, TimeUnit.MINUTES)
                .build()

            WorkManager.getInstance(context.applicationContext)
                .enqueueUniqueWork(UNIQUE_WORK_NAME, policy, request)
        }

        private const val INITIAL_BACKOFF_MINUTES = 2L
    }
}
