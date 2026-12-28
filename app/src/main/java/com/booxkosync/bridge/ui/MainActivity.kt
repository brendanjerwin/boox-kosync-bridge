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
import androidx.core.net.toUri
import androidx.work.ExistingWorkPolicy
import com.booxkosync.bridge.R
import com.booxkosync.bridge.data.ConfigStore
import com.booxkosync.bridge.domain.BaseUrlParseResult
import com.booxkosync.bridge.domain.BaseUrl
import com.booxkosync.bridge.domain.KosyncAuthKey
import com.booxkosync.bridge.domain.ListenPort
import com.booxkosync.bridge.kosync.AuthTestResult
import com.booxkosync.bridge.kosync.GeneratedKosyncContract
import com.booxkosync.bridge.kosync.OkHttpUpstreamForwarder
import com.booxkosync.bridge.onyx.OnyxBookSyncWriter
import com.booxkosync.bridge.onyx.OnyxMetadataStore
import com.booxkosync.bridge.onyx.OnyxQueryResult
import com.booxkosync.bridge.queue.SqlitePendingUpdateStore
import com.booxkosync.bridge.queue.UpstreamFlushWorker
import com.booxkosync.bridge.service.KosyncProxyService
import com.booxkosync.bridge.tailnet.AndroidTailnetConnector
import java.text.DateFormat
import java.util.Date
import java.util.Locale
import java.util.concurrent.Executors
import java.util.concurrent.RejectedExecutionException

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
        runOnUiThread {
            if (!isFinishing && !isDestroyed) {
                refreshStatusCard()
            }
        }
    }

    private val serviceStateReceiver = object : BroadcastReceiver() {
        override fun onReceive(context: Context?, intent: Intent?) {
            if (isFinishing || isDestroyed) return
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

    private fun runIo(block: () -> Unit) {
        if (ioExecutor.isShutdown) return
        try {
            ioExecutor.execute(block)
        } catch (_: RejectedExecutionException) {
            // Activity is tearing down; safely ignore late work submission.
        }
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
        edtUpstreamUrl.setText(cfg.upstreamUrl?.value.orEmpty())
        edtUsername.setText(cfg.username)
        edtSyncPassword.setText("")
        refreshPasswordHint(cfg.hasAuthKey)
        edtListenPort.setText(String.format(Locale.US, "%d", cfg.listenPort.value))
        chkBooxWhitelistDone.isChecked = cfg.booxWhitelistConfirmed
    }

    private fun refreshPasswordHint(hasAuthKey: Boolean) {
        edtSyncPassword.setHint(
            if (hasAuthKey) R.string.hint_sync_password_saved else R.string.hint_sync_password_enter
        )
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
            clipboard?.setPrimaryClip(ClipData.newPlainText(getString(R.string.clipboard_label_proxy_url), url))
            Toast.makeText(this, getString(R.string.toast_copied_url, url), Toast.LENGTH_SHORT).show()
        }

        btnFlushQueue.setOnClickListener {
            UpstreamFlushWorker.enqueue(this, ExistingWorkPolicy.REPLACE)
            Toast.makeText(this, getString(R.string.toast_flush_scheduled), Toast.LENGTH_SHORT).show()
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
        val port = ListenPort.parseUserPort(edtListenPort.text.toString())

        if (port == null) {
            showConfigFeedback(
                getString(R.string.feedback_port_range, ListenPort.MIN_USER_PORT, ListenPort.MAX_USER_PORT)
            )
            return
        }

        // Normalize protocol-level accidents only (whitespace, trailing slash,
        // pasted KOSync endpoint suffixes like /users/auth); never rewrite
        // arbitrary server paths or probe server brands.
        val parsedUrl: BaseUrl? = when (val result = BaseUrl.parse(rawUrl)) {
            is BaseUrlParseResult.Empty -> null
            is BaseUrlParseResult.Invalid -> {
                showConfigFeedback(result.reason)
                return
            }
            is BaseUrlParseResult.Valid -> result.url
        }

        configStore.saveSettings(
            upstreamUrl = parsedUrl,
            username = username,
            newPlaintextPassword = password.ifEmpty { null },
            listenPort = port
        )

        val normalizedText = parsedUrl?.value.orEmpty()
        if (normalizedText != rawUrl) {
            edtUpstreamUrl.setText(normalizedText)
        }

        // Never leave plaintext password lingering in the input field once hashed
        edtSyncPassword.setText("")
        refreshPasswordHint(configStore.getConfig().hasAuthKey)

        KosyncProxyService.restart(this)

        runIo {
            val queued = runCatching { SqlitePendingUpdateStore.getInstance(this).count() }.getOrNull()
            if (queued != null && queued > 0 && parsedUrl != null) {
                UpstreamFlushWorker.enqueue(this, ExistingWorkPolicy.REPLACE)
            }
        }

        val httpWarn = if (parsedUrl?.isCleartextHttp == true) {
            getString(R.string.feedback_cleartext_http_note)
        } else {
            ""
        }
        showConfigFeedback(getString(R.string.feedback_saved_restarted, port.value, httpWarn))
        refreshProxyCard()
    }

    private fun testUpstreamConnection() {
        val url = edtUpstreamUrl.text.toString().trim()
        val username = edtUsername.text.toString().trim()
        val enteredPassword = edtSyncPassword.text.toString()
        val authKey: KosyncAuthKey? = if (enteredPassword.isNotEmpty()) {
            KosyncAuthKey.fromPlaintextPassword(enteredPassword)
        } else {
            configStore.getConfig().authKey
        }

        if (url.isBlank()) {
            showConfigFeedback(getString(R.string.feedback_enter_url_first))
            return
        }
        if (username.isBlank() || authKey == null) {
            showConfigFeedback(getString(R.string.feedback_enter_creds_to_test, GeneratedKosyncContract.AUTH_PATH))
            return
        }

        btnTestUpstream.isEnabled = false
        showConfigFeedback(getString(R.string.feedback_testing_upstream, GeneratedKosyncContract.AUTH_PATH, url))

        runIo {
            val result = AndroidTailnetConnector.createEnsurer(applicationContext).use { tailnetEnsurer ->
                OkHttpUpstreamForwarder.verifyCredentials(
                    baseUrl = url,
                    username = username,
                    authKey = authKey,
                    tailnetEnsurer = tailnetEnsurer
                )
            }
            runOnUiThread {
                if (isFinishing || isDestroyed) return@runOnUiThread
                btnTestUpstream.isEnabled = true
                when (result) {
                    is AuthTestResult.Success -> {
                        result.normalizedBaseUrl?.let { edtUpstreamUrl.setText(it.value) }
                        showConfigFeedback(getString(R.string.feedback_test_ok, result.detail))
                    }
                    is AuthTestResult.Failure -> {
                        result.normalizedBaseUrl?.let { edtUpstreamUrl.setText(it.value) }
                        showConfigFeedback(getString(R.string.feedback_test_failed, result.message))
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
            txtProxyStatus.text = getString(R.string.status_running, port)
            btnToggleProxy.setText(R.string.btn_stop_proxy)
        } else {
            txtProxyStatus.text = getString(R.string.status_stopped_configured, port)
            btnToggleProxy.setText(R.string.btn_start_proxy)
        }
        txtReaderEndpointHint.text = getString(R.string.reader_endpoint_hint, port)
    }

    private fun refreshStatusCard() {
        val status = configStore.getStatus()
        val lastSync = status.lastSyncTime
        txtLastSyncTime.text = if (lastSync != null) {
            val formatted = DateFormat.getDateTimeInstance(DateFormat.SHORT, DateFormat.MEDIUM)
                .format(Date(lastSync.value))
            getString(R.string.last_sync_time, formatted)
        } else {
            getString(R.string.last_sync_never)
        }

        txtLastForwarded.text = if (status.lastForwardedSummary.isNotBlank()) {
            getString(R.string.last_forwarded_value, status.lastForwardedSummary)
        } else {
            getString(R.string.last_forwarded_none)
        }

        txtQueuedCount.text = if (status.queuedCount > 0) {
            getString(R.string.queued_updates_retrying, status.queuedCount)
        } else {
            getString(R.string.queued_updates_zero)
        }
        btnFlushQueue.isEnabled = status.queuedCount > 0

        txtLastError.text = if (status.lastError.isNotBlank()) {
            getString(R.string.last_error_value, status.lastError)
        } else {
            getString(R.string.last_error_none)
        }
    }

    private fun refreshSetupChecklist() {
        val hasStorage = OnyxBookSyncWriter.hasAllFilesAccess(this)
        txtStoragePermStatus.setText(
            if (hasStorage) R.string.storage_status_granted else R.string.storage_status_required
        )
        btnGrantStorage.isEnabled = !hasStorage
        btnGrantStorage.setText(
            if (hasStorage) R.string.btn_storage_granted else R.string.btn_grant_storage
        )

        val pm = getSystemService(PowerManager::class.java)
        val batteryExempt = pm?.isIgnoringBatteryOptimizations(packageName) == true
        txtBatteryOptStatus.setText(
            if (batteryExempt) R.string.battery_status_exempt else R.string.battery_status_restricted
        )
        btnBatteryExemption.isEnabled = !batteryExempt
        btnBatteryExemption.setText(
            if (batteryExempt) R.string.btn_battery_exempted else R.string.btn_battery_exempt
        )

        val booxDone = configStore.getConfig().booxWhitelistConfirmed
        txtBooxFreezeStatus.setText(
            if (booxDone) R.string.boox_freeze_confirmed else R.string.boox_freeze_action_required
        )

        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
            sectionNotifications.visibility = View.VISIBLE
            val notifGranted = ContextCompat.checkSelfPermission(
                this,
                Manifest.permission.POST_NOTIFICATIONS
            ) == PackageManager.PERMISSION_GRANTED
            txtNotificationStatus.setText(
                if (notifGranted) R.string.notification_status_allowed else R.string.notification_status_optional
            )
            btnGrantNotifications.isEnabled = !notifGranted
        } else {
            sectionNotifications.visibility = View.GONE
        }
    }

    private fun checkOnyxProviderAsync() {
        runIo {
            val result = OnyxMetadataStore(this).queryIndexedBooks()
            runOnUiThread {
                if (isFinishing || isDestroyed) return@runOnUiThread
                txtOnyxStatus.text = when (result) {
                    is OnyxQueryResult.Success ->
                        resources.getQuantityString(
                            R.plurals.onyx_provider_reachable,
                            result.books.size,
                            result.books.size
                        )
                    is OnyxQueryResult.Unavailable ->
                        getString(R.string.onyx_provider_unavailable, result.reason)
                }
            }
        }
    }

    private fun syncActualQueueCountAsync() {
        runIo {
            val actualCount = runCatching {
                SqlitePendingUpdateStore.getInstance(this).count()
            }.getOrNull() ?: return@runIo
            if (actualCount != configStore.getStatus().queuedCount) {
                configStore.updateQueuedCount(actualCount)
            }
        }
    }

    private fun requestStoragePermission() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.R) {
            val appIntent = Intent(
                Settings.ACTION_MANAGE_APP_ALL_FILES_ACCESS_PERMISSION,
                "package:$packageName".toUri()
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
            "package:$packageName".toUri()
        )
        val fallbackIntent = Intent(Settings.ACTION_IGNORE_BATTERY_OPTIMIZATION_SETTINGS)
        launchWithFallback(directIntent, fallbackIntent)
    }

    private fun openAppDetailsSettings() {
        val intent = Intent(
            Settings.ACTION_APPLICATION_DETAILS_SETTINGS,
            "package:$packageName".toUri()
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
                Toast.makeText(this, getString(R.string.toast_settings_unavailable), Toast.LENGTH_SHORT).show()
            }
        }
    }

    private fun activeOrConfiguredPort(): Int {
        return KosyncProxyService.activePort.get() ?: configStore.getConfig().listenPort.value
    }
}
