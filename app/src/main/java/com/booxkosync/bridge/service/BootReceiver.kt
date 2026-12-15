package com.booxkosync.bridge.service

import android.content.BroadcastReceiver
import android.content.Context
import android.content.Intent
import android.util.Log
import androidx.work.ExistingWorkPolicy
import com.booxkosync.bridge.data.ConfigStore
import com.booxkosync.bridge.queue.SqlitePendingUpdateStore
import com.booxkosync.bridge.queue.UpstreamFlushWorker

/**
 * Restarts the loopback Foreground Service proxy after device boot or Obtainium app updates
 * when enabled, and reconciles any persisted queued updates via WorkManager.
 */
class BootReceiver : BroadcastReceiver() {

    override fun onReceive(context: Context, intent: Intent?) {
        val action = intent?.action ?: return
        if (action != Intent.ACTION_BOOT_COMPLETED && action != Intent.ACTION_MY_PACKAGE_REPLACED) {
            return
        }

        val config = ConfigStore(context).getConfig()
        if (config.proxyEnabled) {
            Log.i(TAG, "Starting KOSync proxy service on $action")
            runCatching { KosyncProxyService.start(context) }
                .onFailure { Log.e(TAG, "Failed to start proxy service on $action", it) }
        }

        val pendingCount = runCatching {
            SqlitePendingUpdateStore.getInstance(context).count()
        }.onFailure { Log.w(TAG, "Failed reading pending queue count on $action", it) }
            .getOrNull()
        if (pendingCount != null && pendingCount > 0) {
            Log.i(TAG, "Re-scheduling WorkManager flush for $pendingCount queued update(s)")
            runCatching { UpstreamFlushWorker.enqueue(context, ExistingWorkPolicy.KEEP) }
                .onFailure { Log.e(TAG, "Failed to schedule WorkManager flush on $action", it) }
        }
    }

    companion object {
        private const val TAG = "BootReceiver"
    }
}
