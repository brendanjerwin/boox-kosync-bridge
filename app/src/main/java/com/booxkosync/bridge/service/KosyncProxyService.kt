package com.booxkosync.bridge.service

import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.app.Service
import android.content.Context
import android.content.Intent
import android.content.pm.ServiceInfo
import android.os.Build
import android.os.IBinder
import android.util.Log
import androidx.core.app.NotificationCompat
import androidx.core.content.ContextCompat
import com.booxkosync.bridge.R
import com.booxkosync.bridge.data.ConfigStore
import com.booxkosync.bridge.kosync.OkHttpUpstreamForwarder
import com.booxkosync.bridge.onyx.BookHashCacheDb
import com.booxkosync.bridge.onyx.OnyxBookSyncWriter
import com.booxkosync.bridge.onyx.OnyxMetadataStore
import com.booxkosync.bridge.proxy.KosyncProxyEngine
import com.booxkosync.bridge.proxy.LoopbackProxyServer
import com.booxkosync.bridge.queue.SqlitePendingUpdateStore
import com.booxkosync.bridge.queue.UpstreamFlushWorker
import com.booxkosync.bridge.ui.MainActivity
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

/**
 * Foreground Service keeping the blocking `127.0.0.1` ServerSocket listener alive.
 *
 * - Returns START_STICKY so Android respawns it if evicted under memory pressure.
 * - Uses a single minimal, low-priority (IMPORTANCE_MIN) persistent notification.
 * - Holds zero wakelocks and runs zero polling loops.
 */
class KosyncProxyService : Service() {

    private lateinit var configStore: ConfigStore
    private lateinit var queueStore: SqlitePendingUpdateStore
    private lateinit var hashCacheDb: BookHashCacheDb
    private lateinit var proxyEngine: KosyncProxyEngine

    private var server: LoopbackProxyServer? = null

    override fun onCreate() {
        super.onCreate()
        ensureNotificationChannel()

        configStore = ConfigStore(this)
        queueStore = SqlitePendingUpdateStore(this)
        hashCacheDb = BookHashCacheDb(this)

        val metadataStore = OnyxMetadataStore(this)
        val onyxWriter = OnyxBookSyncWriter(this, metadataStore, hashCacheDb)
        val forwarder = OkHttpUpstreamForwarder(configStore)
        val retryScheduler = UpstreamFlushWorker.createScheduler(this)

        proxyEngine = KosyncProxyEngine(
            configProvider = configStore,
            statusRecorder = configStore,
            onyxSink = onyxWriter,
            queueStore = queueStore,
            forwarder = forwarder,
            retryScheduler = retryScheduler,
            onQueueChanged = { updateNotification() }
        )
    }

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        val action = intent?.action

        if (action == ACTION_STOP) {
            configStore.setProxyEnabled(false)
            stopServer()
            stopForeground(STOP_FOREGROUND_REMOVE)
            stopSelf()
            return START_NOT_STICKY
        }

        val config = configStore.getConfig()
        if (intent == null && !config.proxyEnabled) {
            stopSelf()
            return START_NOT_STICKY
        }

        val targetPort = config.listenPort

        // Must enter foreground immediately to satisfy Android foreground service contract.
        enterForeground(buildNotification(targetPort, queueStore.count()))
        activeInstance = this

        if (action == ACTION_REFRESH_NOTIFICATION) {
            if (server?.isRunning == true) {
                updateNotification()
                return START_STICKY
            }
        }

        if (server?.isRunning == true && activePort.get() == targetPort && action != ACTION_RESTART) {
            updateNotification()
            return START_STICKY
        }

        stopServer()
        startServer(targetPort)
        return START_STICKY
    }

    override fun onDestroy() {
        if (activeInstance === this) {
            activeInstance = null
        }
        stopServer()
        runCatching { queueStore.close() }
        runCatching { hashCacheDb.close() }
        super.onDestroy()
    }

    override fun onBind(intent: Intent?): IBinder? = null

    private fun startServer(port: Int) {
        val newServer = LoopbackProxyServer(
            requestedPort = port,
            requestHandler = { req -> proxyEngine.handle(req) },
            onFatalError = { err ->
                Log.e(TAG, "Loopback proxy accept loop terminated unexpectedly", err)
                isRunning.set(false)
                activePort.set(-1)
                configStore.recordError("Proxy listener stopped: ${err.message}")
                broadcastStateChanged()
            }
        )

        try {
            newServer.start()
            server = newServer
            isRunning.set(true)
            activePort.set(newServer.actualPort)
            configStore.setProxyEnabled(true)
            configStore.updateQueuedCount(queueStore.count())
            updateNotification()
            broadcastStateChanged()
            Log.i(TAG, "Boox KOSync proxy listening on 127.0.0.1:${newServer.actualPort}")
        } catch (e: Exception) {
            Log.e(TAG, "Failed to bind loopback proxy on 127.0.0.1:$port", e)
            isRunning.set(false)
            activePort.set(-1)
            configStore.recordError("Cannot listen on 127.0.0.1:$port: ${e.message}")
            broadcastStateChanged()
            stopForeground(STOP_FOREGROUND_REMOVE)
            stopSelf()
        }
    }

    private fun stopServer() {
        server?.stop()
        server = null
        isRunning.set(false)
        activePort.set(-1)
        broadcastStateChanged()
    }

    private fun enterForeground(notification: Notification) {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.UPSIDE_DOWN_CAKE) {
            startForeground(
                NOTIFICATION_ID,
                notification,
                ServiceInfo.FOREGROUND_SERVICE_TYPE_SPECIAL_USE
            )
        } else {
            startForeground(NOTIFICATION_ID, notification)
        }
    }

    private fun updateNotification() {
        val port = activePort.get().takeIf { it > 0 } ?: configStore.getConfig().listenPort
        val queued = runCatching { queueStore.count() }.getOrDefault(0)
        val nm = getSystemService(NotificationManager::class.java)
        nm?.notify(NOTIFICATION_ID, buildNotification(port, queued))
    }

    private fun buildNotification(port: Int, queuedCount: Int): Notification {
        val launchIntent = Intent(this, MainActivity::class.java).apply {
            flags = Intent.FLAG_ACTIVITY_SINGLE_TOP or Intent.FLAG_ACTIVITY_CLEAR_TOP
        }
        val pendingIntent = PendingIntent.getActivity(
            this,
            0,
            launchIntent,
            PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE
        )

        val statusText = if (queuedCount > 0) {
            "Listening on 127.0.0.1:$port • $queuedCount queued"
        } else {
            "Listening on 127.0.0.1:$port"
        }

        return NotificationCompat.Builder(this, CHANNEL_ID)
            .setSmallIcon(R.drawable.ic_notification_sync)
            .setContentTitle(getString(R.string.app_name))
            .setContentText(statusText)
            .setContentIntent(pendingIntent)
            .setOngoing(true)
            .setSilent(true)
            .setPriority(NotificationCompat.PRIORITY_MIN)
            .setCategory(NotificationCompat.CATEGORY_SERVICE)
            .setShowWhen(false)
            .build()
    }

    private fun ensureNotificationChannel() {
        val nm = getSystemService(NotificationManager::class.java) ?: return
        val channel = NotificationChannel(
            CHANNEL_ID,
            getString(R.string.notification_channel_name),
            NotificationManager.IMPORTANCE_MIN
        ).apply {
            description = getString(R.string.notification_channel_description)
            setShowBadge(false)
            enableLights(false)
            enableVibration(false)
            setSound(null, null)
        }
        nm.createNotificationChannel(channel)
    }

    private fun broadcastStateChanged() {
        sendBroadcast(Intent(ACTION_SERVICE_STATE_CHANGED).setPackage(packageName))
    }

    companion object {
        private const val TAG = "KosyncProxyService"
        private const val CHANNEL_ID = "boox_kosync_proxy_channel"
        private const val NOTIFICATION_ID = 1001

        const val ACTION_START = "com.booxkosync.bridge.action.START"
        const val ACTION_RESTART = "com.booxkosync.bridge.action.RESTART"
        const val ACTION_STOP = "com.booxkosync.bridge.action.STOP"
        const val ACTION_REFRESH_NOTIFICATION = "com.booxkosync.bridge.action.REFRESH_NOTIFICATION"
        const val ACTION_SERVICE_STATE_CHANGED = "com.booxkosync.bridge.action.SERVICE_STATE_CHANGED"

        val isRunning = AtomicBoolean(false)
        val activePort = AtomicInteger(-1)

        @Volatile
        private var activeInstance: KosyncProxyService? = null

        fun start(context: Context) {
            val intent = Intent(context.applicationContext, KosyncProxyService::class.java).apply {
                action = ACTION_START
            }
            ContextCompat.startForegroundService(context.applicationContext, intent)
        }

        fun restart(context: Context) {
            val intent = Intent(context.applicationContext, KosyncProxyService::class.java).apply {
                action = ACTION_RESTART
            }
            ContextCompat.startForegroundService(context.applicationContext, intent)
        }

        fun stop(context: Context) {
            if (!isRunning.get()) {
                ConfigStore(context).setProxyEnabled(false)
                return
            }
            val intent = Intent(context.applicationContext, KosyncProxyService::class.java).apply {
                action = ACTION_STOP
            }
            context.applicationContext.startService(intent)
        }

        fun notifyQueueCountChanged(context: Context) {
            if (!isRunning.get()) return
            // Update notification directly on the active service instance to avoid
            // background startService() restrictions when invoked from WorkManager.
            activeInstance?.let { svc ->
                runCatching { svc.updateNotification() }
                return
            }
            val intent = Intent(context.applicationContext, KosyncProxyService::class.java).apply {
                action = ACTION_REFRESH_NOTIFICATION
            }
            runCatching { context.applicationContext.startService(intent) }
        }
    }
}
