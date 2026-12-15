package com.booxkosync.bridge.ui

import android.Manifest
import android.annotation.SuppressLint
import android.content.BroadcastReceiver
import android.content.ClipData
import android.content.ClipboardManager
import android.content.Context
import android.content.Intent
import android.content.IntentFilter
import android.content.SharedPreferences
import android.content.pm.PackageManager
import android.net.Uri
import android.os.Build
import android.os.Bundle
import android.os.PowerManager
import android.provider.Settings
import android.view.View
import android.widget.Button
import android.widget.CheckBox
import android.widget.EditText
import android.widget.LinearLayout
import android.widget.TextView
import android.widget.Toast
import androidx.activity.result.contract.ActivityResultContracts
import androidx.appcompat.app.AppCompatActivity
import androidx.core.content.ContextCompat
import androidx.work.ExistingWorkPolicy
import com.booxkosync.bridge.R
import com.booxkosync.bridge.data.ConfigStore
import com.booxkosync.bridge.hash.PartialMd5Hasher
import com.booxkosync.bridge.kosync.AuthTestResult
import com.booxkosync.bridge.kosync.GeneratedKosyncContract
import com.booxkosync.bridge.kosync.KosyncProtocol
import com.booxkosync.bridge.kosync.OkHttpUpstreamForwarder
import com.booxkosync.bridge.onyx.OnyxBookSyncWriter
import com.booxkosync.bridge.onyx.OnyxMetadataStore
import com.booxkosync.bridge.onyx.OnyxQueryResult
import com.booxkosync.bridge.queue.SqlitePendingUpdateStore
import com.booxkosync.bridge.queue.UpstreamFlushWorker
import com.booxkosync.bridge.service.KosyncProxyService
import java.text.DateFormat
import java.util.Date
import java.util.concurrent.Executors

/**
 * Single-screen high-contrast monochrome configuration and status screen tailored for Boox e-ink.
 *
 * Updates status reactively via SharedPreferences + local service broadcast (zero UI polling timers).
 */
class MainActivity : AppCompatActivity() {

    private lateinit var configStore: ConfigStore
    private val ioExecutor = Executors.newSingleThreadExecutor()

    private lateinit var txtProxyStatus: TextView
    private lateinit var txtReaderEndpointHint: TextView
    private lateinit var btnToggleProxy: Button
    private lateinit var btnCopyEndpoint: Button

    private lateinit var txtLastSyncTime: TextView
    private lateinit var txtLastForwarded: TextView
    private lateinit var txtQueuedCount: TextView
    private lateinit var txtLastError: TextView
    private lateinit var txtOnyxStatus: TextView
    private lateinit var btnFlushQueue: Button

    private lateinit var edtUpstreamUrl: EditText
    private lateinit var edtUsername: EditText
    private lateinit var edtSyncPassword: EditText
    private lateinit var edtListenPort: EditText
    private lateinit var btnSaveConfig: Button
    private lateinit var btnTestUpstream: Button
    private lateinit var txtConfigFeedback: TextView

    private lateinit var txtStoragePermStatus: TextView
    private lateinit var btnGrantStorage: Button
    private lateinit var txtBatteryOptStatus: TextView
    private lateinit var btnBatteryExemption: Button
    private lateinit var txtBooxFreezeStatus: TextView
    private lateinit var btnOpenAppInfo: Button
    private lateinit var chkBooxWhitelistDone: CheckBox

    private lateinit var sectionNotifications: LinearLayout
    private lateinit var txtNotificationStatus: TextView
    private lateinit var btnGrantNotifications: Button

    private val prefsListener = SharedPreferences.OnSharedPreferenceChangeListener { _, _ ->
        runOnUiThread { refreshStatusCard() }
    }

    private val serviceStateReceiver = object : BroadcastReceiver() {
        override fun onReceive(context: Context?, intent: Intent?) {
            refreshProxyCard()
            refreshStatusCard()
        }
    }

    private val notificationPermissionLauncher = registerForActivityResult(
        ActivityResultContracts.RequestPermission()
    ) {
        refreshSetupChecklist()
    }

    private val legacyStoragePermissionLauncher = registerForActivityResult(
        ActivityResultContracts.RequestPermission()
    ) {
        refreshSetupChecklist()
    }

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        setContentView(R.layout.activity_main)

        configStore = ConfigStore(this)
        bindViews()
        loadConfigIntoInputs()
        wireButtons()

        // Auto-start the loopback listener if enabled in config and not yet running
        if (configStore.getConfig().proxyEnabled && !KosyncProxyService.isRunning.get()) {
            KosyncProxyService.start(this)
        }
    }

    override fun onStart() {
        super.onStart()
        configStore.registerListener(prefsListener)
        ContextCompat.registerReceiver(
            this,
            serviceStateReceiver,
            IntentFilter(KosyncProxyService.ACTION_SERVICE_STATE_CHANGED),
            ContextCompat.RECEIVER_NOT_EXPORTED
        )
    }

    override fun onResume() {
        super.onResume()
        refreshProxyCard()
        refreshStatusCard()
        refreshSetupChecklist()
        checkOnyxProviderAsync()
        syncActualQueueCountAsync()
    }

    override fun onStop() {
        super.onStop()
        configStore.unregisterListener(prefsListener)
        runCatching { unregisterReceiver(serviceStateReceiver) }
    }

    override fun onDestroy() {
        ioExecutor.shutdownNow()
        super.onDestroy()
    }

    private fun bindViews() {
        txtProxyStatus = findViewById(R.id.txtProxyStatus)
        txtReaderEndpointHint = findViewById(R.id.txtReaderEndpointHint)
        btnToggleProxy = findViewById(R.id.btnToggleProxy)
        btnCopyEndpoint = findViewById(R.id.btnCopyEndpoint)

        txtLastSyncTime = findViewById(R.id.txtLastSyncTime)
        txtLastForwarded = findViewById(R.id.txtLastForwarded)
        txtQueuedCount = findViewById(R.id.txtQueuedCount)
        txtLastError = findViewById(R.id.txtLastError)
        txtOnyxStatus = findViewById(R.id.txtOnyxStatus)
        btnFlushQueue = findViewById(R.id.btnFlushQueue)

        edtUpstreamUrl = findViewById(R.id.edtUpstreamUrl)
        edtUsername = findViewById(R.id.edtUsername)
        edtSyncPassword = findViewById(R.id.edtSyncPassword)
        edtListenPort = findViewById(R.id.edtListenPort)
        btnSaveConfig = findViewById(R.id.btnSaveConfig)
        btnTestUpstream = findViewById(R.id.btnTestUpstream)
        txtConfigFeedback = findViewById(R.id.txtConfigFeedback)

        txtStoragePermStatus = findViewById(R.id.txtStoragePermStatus)
        btnGrantStorage = findViewById(R.id.btnGrantStorage)
        txtBatteryOptStatus = findViewById(R.id.txtBatteryOptStatus)
        btnBatteryExemption = findViewById(R.id.btnBatteryExemption)
        txtBooxFreezeStatus = findViewById(R.id.txtBooxFreezeStatus)
        btnOpenAppInfo = findViewById(R.id.btnOpenAppInfo)
        chkBooxWhitelistDone = findViewById(R.id.chkBooxWhitelistDone)

        sectionNotifications = findViewById(R.id.sectionNotifications)
        txtNotificationStatus = findViewById(R.id.txtNotificationStatus)
        btnGrantNotifications = findViewById(R.id.btnGrantNotifications)
    }

    private fun loadConfigIntoInputs() {
        val cfg = configStore.getConfig()
        edtUpstreamUrl.setText(cfg.upstreamUrl)
        edtUsername.setText(cfg.username)
        edtSyncPassword.setText("")
        edtSyncPassword.hint = if (cfg.hasAuthKey) {
            "Saved (MD5 stored — leave blank to keep)"
        } else {
            "Enter KOReader-sync password"
        }
        edtListenPort.setText(cfg.listenPort.toString())
        chkBooxWhitelistDone.isChecked = cfg.booxWhitelistConfirmed
    }

    private fun wireButtons() {
        btnToggleProxy.setOnClickListener {
            if (KosyncProxyService.isRunning.get()) {
                KosyncProxyService.stop(this)
            } else {
                KosyncProxyService.start(this)
            }
        }

        btnCopyEndpoint.setOnClickListener {
            val port = activeOrConfiguredPort()
            val url = "http://127.0.0.1:$port"
            val clipboard = getSystemService(ClipboardManager::class.java)
            clipboard?.setPrimaryClip(ClipData.newPlainText("Boox KOSync Proxy URL", url))
            Toast.makeText(this, "Copied $url", Toast.LENGTH_SHORT).show()
        }

        btnFlushQueue.setOnClickListener {
            UpstreamFlushWorker.enqueue(this, ExistingWorkPolicy.REPLACE)
            Toast.makeText(this, "Queued flush scheduled (runs when connected)", Toast.LENGTH_SHORT).show()
        }

        btnSaveConfig.setOnClickListener {
            saveAndRestartProxy()
        }

        btnTestUpstream.setOnClickListener {
            testUpstreamConnection()
        }

        btnGrantStorage.setOnClickListener {
            requestStoragePermission()
        }

        btnBatteryExemption.setOnClickListener {
            requestBatteryOptimizationExemption()
        }

        btnOpenAppInfo.setOnClickListener {
            openAppDetailsSettings()
        }

        chkBooxWhitelistDone.setOnCheckedChangeListener { _, isChecked ->
            configStore.setBooxWhitelistConfirmed(isChecked)
            refreshSetupChecklist()
        }

        btnGrantNotifications.setOnClickListener {
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
                notificationPermissionLauncher.launch(Manifest.permission.POST_NOTIFICATIONS)
            }
        }
    }

    private fun saveAndRestartProxy() {
        val rawUrl = edtUpstreamUrl.text.toString().trim()
        val username = edtUsername.text.toString().trim()
        val password = edtSyncPassword.text.toString()
        val port = edtListenPort.text.toString().trim().toIntOrNull()

        if (port == null || port !in ConfigStore.MIN_PORT..ConfigStore.MAX_PORT) {
            showConfigFeedback("Port must be between ${ConfigStore.MIN_PORT} and ${ConfigStore.MAX_PORT}.")
            return
        }

        if (rawUrl.isNotEmpty() && !rawUrl.startsWith("http://") && !rawUrl.startsWith("https://")) {
            showConfigFeedback("Upstream URL must start with https:// or http://")
            return
        }

        val normalizedUrl = KosyncProtocol.normalizeBaseUrl(rawUrl)
        btnSaveConfig.isEnabled = false
        showConfigFeedback("Resolving endpoint and saving configuration…")

        val appCtx = applicationContext
        ioExecutor.execute {
            val resolvedUrl = if (normalizedUrl.isNotEmpty()) {
                OkHttpUpstreamForwarder.discoverKosyncEndpoint(normalizedUrl) ?: normalizedUrl
            } else {
                ""
            }

            configStore.saveSettings(
                upstreamUrl = resolvedUrl,
                username = username,
                newPlaintextPassword = password.ifEmpty { null },
                listenPort = port
            )

            KosyncProxyService.restart(appCtx)

            val queued = runCatching { SqlitePendingUpdateStore(appCtx).use { it.count() } }.getOrDefault(0)
            if (queued > 0 && resolvedUrl.isNotEmpty()) {
                UpstreamFlushWorker.enqueue(appCtx, ExistingWorkPolicy.REPLACE)
            }

            runOnUiThread {
                if (isFinishing || isDestroyed) return@runOnUiThread
                btnSaveConfig.isEnabled = true

                if (resolvedUrl != rawUrl) {
                    edtUpstreamUrl.setText(resolvedUrl)
                }

                // Never leave plaintext password lingering in the input field once hashed
                edtSyncPassword.setText("")
                edtSyncPassword.hint = if (configStore.getConfig().hasAuthKey) {
                    "Saved (MD5 stored — leave blank to keep)"
                } else {
                    "Enter KOReader-sync password"
                }

                val resolvedNote = if (resolvedUrl.isNotEmpty() && resolvedUrl != rawUrl.trimEnd('/')) {
                    " (resolved KOSync URL to $resolvedUrl)"
                } else {
                    ""
                }
                val httpWarn = if (resolvedUrl.startsWith("http://")) " (Note: cleartext HTTP)" else ""
                showConfigFeedback("Saved$resolvedNote and restarted proxy on 127.0.0.1:$port$httpWarn")
                refreshProxyCard()
            }
        }
    }

    private fun testUpstreamConnection() {
        val url = edtUpstreamUrl.text.toString().trim()
        val username = edtUsername.text.toString().trim()
        val enteredPassword = edtSyncPassword.text.toString()
        val authKey = if (enteredPassword.isNotEmpty()) {
            PartialMd5Hasher.md5Hex(enteredPassword)
        } else {
            configStore.getConfig().authKey
        }

        if (url.isBlank()) {
            showConfigFeedback("Enter an upstream KOSync server URL first.")
            return
        }
        if (username.isBlank() || authKey.isBlank()) {
            showConfigFeedback("Enter username and KOReader-sync password to test ${GeneratedKosyncContract.AUTH_PATH}.")
            return
        }

        btnTestUpstream.isEnabled = false
        showConfigFeedback("Testing GET ${GeneratedKosyncContract.AUTH_PATH} against $url…")

        ioExecutor.execute {
            val result = OkHttpUpstreamForwarder.verifyCredentials(url, username, authKey)
            runOnUiThread {
                if (isFinishing || isDestroyed) return@runOnUiThread
                btnTestUpstream.isEnabled = true
                when (result) {
                    is AuthTestResult.Success -> {
                        val resolved = result.resolvedBaseUrl
                        if (resolved != null) {
                            edtUpstreamUrl.setText(resolved)
                            showConfigFeedback("OK: ${result.detail}. URL updated above — tap Save & Restart to apply.")
                        } else {
                            showConfigFeedback("OK: ${result.detail}")
                        }
                    }
                    is AuthTestResult.Failure -> {
                        val suggested = result.suggestedBaseUrl
                        if (suggested != null) {
                            edtUpstreamUrl.setText(suggested)
                        }
                        showConfigFeedback("Failed: ${result.message}")
                    }
                }
            }
        }
    }

    private fun showConfigFeedback(message: String) {
        txtConfigFeedback.text = message
        txtConfigFeedback.visibility = if (message.isBlank()) View.GONE else View.VISIBLE
    }

    private fun refreshProxyCard() {
        val running = KosyncProxyService.isRunning.get()
        val port = activeOrConfiguredPort()
        if (running) {
            txtProxyStatus.text = "Status: RUNNING on 127.0.0.1:$port"
            btnToggleProxy.text = "Stop Proxy"
        } else {
            txtProxyStatus.text = "Status: STOPPED (configured port $port)"
            btnToggleProxy.text = "Start Proxy"
        }
        txtReaderEndpointHint.text =
            "Point reader app (Kobalt / KOReader) KOSync server URL to: http://127.0.0.1:$port"
    }

    private fun refreshStatusCard() {
        val status = configStore.getStatus()
        txtLastSyncTime.text = if (status.lastSyncTimeMs > 0L) {
            val formatted = DateFormat.getDateTimeInstance(DateFormat.SHORT, DateFormat.MEDIUM)
                .format(Date(status.lastSyncTimeMs))
            "Last sync: $formatted"
        } else {
            "Last sync: Never"
        }

        txtLastForwarded.text = if (status.lastForwardedSummary.isNotBlank()) {
            "Last forwarded: ${status.lastForwardedSummary}"
        } else {
            "Last forwarded: None yet"
        }

        txtQueuedCount.text = if (status.queuedCount > 0) {
            "Queued updates: ${status.queuedCount} (retrying via WorkManager when online)"
        } else {
            "Queued updates: 0"
        }
        btnFlushQueue.isEnabled = status.queuedCount > 0

        txtLastError.text = if (status.lastError.isNotBlank()) {
            "Last error: ${status.lastError}"
        } else {
            "Last error: None"
        }
    }

    private fun refreshSetupChecklist() {
        val hasStorage = OnyxBookSyncWriter.hasAllFilesAccess(this)
        txtStoragePermStatus.text = if (hasStorage) {
            "1. All Files Access: GRANTED"
        } else {
            "1. All Files Access: REQUIRED"
        }
        btnGrantStorage.isEnabled = !hasStorage
        btnGrantStorage.text = if (hasStorage) "All Files Access Granted" else "Grant All Files Access"

        val pm = getSystemService(PowerManager::class.java)
        val batteryExempt = pm?.isIgnoringBatteryOptimizations(packageName) == true
        txtBatteryOptStatus.text = if (batteryExempt) {
            "2. Android Battery Optimization: EXEMPT"
        } else {
            "2. Android Battery Optimization: RESTRICTED (action needed)"
        }
        btnBatteryExemption.isEnabled = !batteryExempt
        btnBatteryExemption.text = if (batteryExempt) {
            "Battery Optimization Exempted"
        } else {
            "Exempt from Battery Optimization"
        }

        val booxDone = configStore.getConfig().booxWhitelistConfirmed
        txtBooxFreezeStatus.text = if (booxDone) {
            "3. Boox App Freeze & Background Whitelist: CONFIRMED"
        } else {
            "3. Boox App Freeze & Background Whitelist: ACTION REQUIRED"
        }

        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
            sectionNotifications.visibility = View.VISIBLE
            val notifGranted = ContextCompat.checkSelfPermission(
                this,
                Manifest.permission.POST_NOTIFICATIONS
            ) == PackageManager.PERMISSION_GRANTED
            txtNotificationStatus.text = if (notifGranted) {
                "4. Minimal Status Notification: ALLOWED"
            } else {
                "4. Minimal Status Notification: OPTIONAL (recommended)"
            }
            btnGrantNotifications.isEnabled = !notifGranted
        } else {
            sectionNotifications.visibility = View.GONE
        }
    }

    private fun checkOnyxProviderAsync() {
        ioExecutor.execute {
            val result = OnyxMetadataStore(this).queryIndexedBooks()
            runOnUiThread {
                txtOnyxStatus.text = when (result) {
                    is OnyxQueryResult.Success ->
                        "Onyx Library provider: Reachable (${result.books.size} indexed books)"
                    is OnyxQueryResult.Unavailable ->
                        "Onyx Library provider: ${result.reason}"
                }
            }
        }
    }

    private fun syncActualQueueCountAsync() {
        ioExecutor.execute {
            val actualCount = runCatching {
                SqlitePendingUpdateStore(this).use { it.count() }
            }.getOrDefault(0)
            if (actualCount != configStore.getStatus().queuedCount) {
                configStore.updateQueuedCount(actualCount)
            }
        }
    }

    private fun requestStoragePermission() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.R) {
            val appIntent = Intent(
                Settings.ACTION_MANAGE_APP_ALL_FILES_ACCESS_PERMISSION,
                Uri.parse("package:$packageName")
            )
            val fallbackIntent = Intent(Settings.ACTION_MANAGE_ALL_FILES_ACCESS_PERMISSION)
            launchWithFallback(appIntent, fallbackIntent)
        } else {
            legacyStoragePermissionLauncher.launch(Manifest.permission.READ_EXTERNAL_STORAGE)
        }
    }

    @SuppressLint("BatteryLife")
    private fun requestBatteryOptimizationExemption() {
        val directIntent = Intent(
            Settings.ACTION_REQUEST_IGNORE_BATTERY_OPTIMIZATIONS,
            Uri.parse("package:$packageName")
        )
        val fallbackIntent = Intent(Settings.ACTION_IGNORE_BATTERY_OPTIMIZATION_SETTINGS)
        launchWithFallback(directIntent, fallbackIntent)
    }

    private fun openAppDetailsSettings() {
        val intent = Intent(
            Settings.ACTION_APPLICATION_DETAILS_SETTINGS,
            Uri.parse("package:$packageName")
        )
        val fallback = Intent(Settings.ACTION_SETTINGS)
        launchWithFallback(intent, fallback)
    }

    private fun launchWithFallback(primary: Intent, fallback: Intent) {
        try {
            startActivity(primary)
        } catch (_: Exception) {
            try {
                startActivity(fallback)
            } catch (_: Exception) {
                Toast.makeText(this, "Unable to open system settings screen", Toast.LENGTH_SHORT).show()
            }
        }
    }

    private fun activeOrConfiguredPort(): Int {
        val live = KosyncProxyService.activePort.get()
        return if (live > 0) live else configStore.getConfig().listenPort
    }
}
