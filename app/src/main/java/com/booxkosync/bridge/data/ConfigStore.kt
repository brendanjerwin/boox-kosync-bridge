package com.booxkosync.bridge.data

import android.content.Context
import android.content.SharedPreferences
import androidx.core.content.edit
import com.booxkosync.bridge.domain.BaseUrl
import com.booxkosync.bridge.domain.EpochMillis
import com.booxkosync.bridge.domain.KosyncAuthKey
import com.booxkosync.bridge.domain.ListenPort

data class BridgeConfig(
    val upstreamUrl: BaseUrl?,
    val username: String,
    val authKey: KosyncAuthKey?,
    val listenPort: ListenPort,
    val proxyEnabled: Boolean,
    val booxWhitelistConfirmed: Boolean
) {
    val hasAuthKey: Boolean get() = authKey != null
    val hasUpstreamUrl: Boolean get() = upstreamUrl != null
}

data class SyncStatusSnapshot(
    val lastSyncTime: EpochMillis?,
    val lastForwardedSummary: String,
    val queuedCount: Int,
    val lastError: String
)

interface BridgeConfigProvider {
    fun getConfig(): BridgeConfig
}

interface SyncStatusRecorder {
    fun recordForwarded(timestamp: EpochMillis, summary: String, queuedCount: Int)
    fun recordQueued(timestamp: EpochMillis, summary: String, queuedCount: Int, error: String)
    fun recordError(error: String, queuedCount: Int? = null)
    fun updateQueuedCount(queuedCount: Int)
    fun getStatus(): SyncStatusSnapshot
}

/**
 * Private SharedPreferences persistence for proxy settings and last-forwarded sync state.
 * Plaintext KOReader-sync password is never persisted — only its typed [KosyncAuthKey] (lowercase MD5).
 */
class ConfigStore(context: Context) : BridgeConfigProvider, SyncStatusRecorder {

    private val prefs: SharedPreferences = context.applicationContext.getSharedPreferences(
        PREFS_NAME,
        Context.MODE_PRIVATE
    )

    override fun getConfig(): BridgeConfig {
        val rawUrl = prefs.getString(KEY_UPSTREAM_URL, "").orEmpty()
        val rawKey = prefs.getString(KEY_AUTH_KEY, "").orEmpty()
        val port = if (prefs.contains(KEY_LISTEN_PORT)) {
            ListenPort.parseUserPort(prefs.getInt(KEY_LISTEN_PORT, -1)) ?: ListenPort.DEFAULT
        } else {
            ListenPort.DEFAULT
        }
        return BridgeConfig(
            upstreamUrl = BaseUrl.parseOrNull(rawUrl),
            username = prefs.getString(KEY_USERNAME, "").orEmpty(),
            authKey = KosyncAuthKey.parseHex(rawKey),
            listenPort = port,
            proxyEnabled = prefs.getBoolean(KEY_PROXY_ENABLED, true),
            booxWhitelistConfirmed = prefs.getBoolean(KEY_BOOX_WHITELIST_CONFIRMED, false)
        )
    }

    fun saveSettings(
        upstreamUrl: BaseUrl?,
        username: String,
        newPlaintextPassword: String?,
        listenPort: ListenPort
    ) {
        prefs.edit {
            putString(KEY_UPSTREAM_URL, upstreamUrl?.value.orEmpty())
            putString(KEY_USERNAME, username.trim())
            putInt(KEY_LISTEN_PORT, listenPort.value)
            if (!newPlaintextPassword.isNullOrEmpty()) {
                putString(KEY_AUTH_KEY, KosyncAuthKey.fromPlaintextPassword(newPlaintextPassword).hex)
            }
        }
    }

    fun setProxyEnabled(enabled: Boolean) {
        prefs.edit { putBoolean(KEY_PROXY_ENABLED, enabled) }
    }

    fun setBooxWhitelistConfirmed(confirmed: Boolean) {
        prefs.edit { putBoolean(KEY_BOOX_WHITELIST_CONFIRMED, confirmed) }
    }

    override fun recordForwarded(timestamp: EpochMillis, summary: String, queuedCount: Int) {
        prefs.edit {
            putLong(KEY_LAST_SYNC_TIME_MS, timestamp.value)
            putString(KEY_LAST_FORWARDED_SUMMARY, summary)
            putInt(KEY_QUEUED_COUNT, queuedCount)
            putString(KEY_LAST_ERROR, "")
        }
    }

    override fun recordQueued(timestamp: EpochMillis, summary: String, queuedCount: Int, error: String) {
        prefs.edit {
            putLong(KEY_LAST_SYNC_TIME_MS, timestamp.value)
            putString(KEY_LAST_FORWARDED_SUMMARY, summary)
            putInt(KEY_QUEUED_COUNT, queuedCount)
            putString(KEY_LAST_ERROR, error)
        }
    }

    override fun recordError(error: String, queuedCount: Int?) {
        prefs.edit {
            putString(KEY_LAST_ERROR, error)
            if (queuedCount != null) {
                putInt(KEY_QUEUED_COUNT, queuedCount)
            }
        }
    }

    override fun updateQueuedCount(queuedCount: Int) {
        prefs.edit { putInt(KEY_QUEUED_COUNT, queuedCount) }
    }

    override fun getStatus(): SyncStatusSnapshot {
        val rawLastSync = if (prefs.contains(KEY_LAST_SYNC_TIME_MS)) {
            prefs.getLong(KEY_LAST_SYNC_TIME_MS, 0L).takeIf { it > 0L }?.let { EpochMillis(it) }
        } else {
            null
        }
        return SyncStatusSnapshot(
            lastSyncTime = rawLastSync,
            lastForwardedSummary = prefs.getString(KEY_LAST_FORWARDED_SUMMARY, "").orEmpty(),
            queuedCount = prefs.getInt(KEY_QUEUED_COUNT, 0),
            lastError = prefs.getString(KEY_LAST_ERROR, "").orEmpty()
        )
    }

    fun registerListener(listener: SharedPreferences.OnSharedPreferenceChangeListener) {
        prefs.registerOnSharedPreferenceChangeListener(listener)
    }

    fun unregisterListener(listener: SharedPreferences.OnSharedPreferenceChangeListener) {
        prefs.unregisterOnSharedPreferenceChangeListener(listener)
    }

    companion object {
        const val PREFS_NAME = "boox_kosync_bridge_prefs"

        private const val KEY_UPSTREAM_URL = "upstream_url"
        private const val KEY_USERNAME = "username"
        private const val KEY_AUTH_KEY = "auth_key"
        private const val KEY_LISTEN_PORT = "listen_port"
        private const val KEY_PROXY_ENABLED = "proxy_enabled"
        private const val KEY_BOOX_WHITELIST_CONFIRMED = "boox_whitelist_confirmed"

        private const val KEY_LAST_SYNC_TIME_MS = "last_sync_time_ms"
        private const val KEY_LAST_FORWARDED_SUMMARY = "last_forwarded_summary"
        private const val KEY_QUEUED_COUNT = "queued_count"
        private const val KEY_LAST_ERROR = "last_error"
    }
}
