package com.booxkosync.bridge.data

import android.content.Context
import android.content.SharedPreferences
import com.booxkosync.bridge.hash.PartialMd5Hasher
import com.booxkosync.bridge.kosync.KosyncProtocol

data class BridgeConfig(
    val upstreamUrl: String,
    val username: String,
    val authKey: String,
    val listenPort: Int,
    val proxyEnabled: Boolean,
    val booxWhitelistConfirmed: Boolean
) {
    val hasAuthKey: Boolean get() = authKey.isNotBlank()
    val hasUpstreamUrl: Boolean get() = upstreamUrl.isNotBlank()
}

data class SyncStatusSnapshot(
    val lastSyncTimeMs: Long,
    val lastForwardedSummary: String,
    val queuedCount: Int,
    val lastError: String
)

interface BridgeConfigProvider {
    fun getConfig(): BridgeConfig
}

interface SyncStatusRecorder {
    fun recordForwarded(timestampMs: Long, summary: String, queuedCount: Int)
    fun recordQueued(timestampMs: Long, summary: String, queuedCount: Int, error: String)
    fun recordError(error: String, queuedCount: Int? = null)
    fun updateQueuedCount(queuedCount: Int)
    fun getStatus(): SyncStatusSnapshot
}

/**
 * Private SharedPreferences persistence for proxy settings and last-forwarded sync state.
 * Plaintext KOReader-sync password is never persisted — only its lowercase MD5 (`x-auth-key`).
 */
class ConfigStore(context: Context) : BridgeConfigProvider, SyncStatusRecorder {

    private val prefs: SharedPreferences = context.applicationContext.getSharedPreferences(
        PREFS_NAME,
        Context.MODE_PRIVATE
    )

    override fun getConfig(): BridgeConfig {
        return BridgeConfig(
            upstreamUrl = prefs.getString(KEY_UPSTREAM_URL, "").orEmpty(),
            username = prefs.getString(KEY_USERNAME, "").orEmpty(),
            authKey = prefs.getString(KEY_AUTH_KEY, "").orEmpty(),
            listenPort = prefs.getInt(KEY_LISTEN_PORT, DEFAULT_PORT).coerceIn(MIN_PORT, MAX_PORT),
            proxyEnabled = prefs.getBoolean(KEY_PROXY_ENABLED, true),
            booxWhitelistConfirmed = prefs.getBoolean(KEY_BOOX_WHITELIST_CONFIRMED, false)
        )
    }

    fun saveSettings(
        upstreamUrl: String,
        username: String,
        newPlaintextPassword: String?,
        listenPort: Int
    ) {
        val normalizedUrl = KosyncProtocol.normalizeBaseUrl(upstreamUrl)
        val clampedPort = listenPort.coerceIn(MIN_PORT, MAX_PORT)
        val editor = prefs.edit()
            .putString(KEY_UPSTREAM_URL, normalizedUrl)
            .putString(KEY_USERNAME, username.trim())
            .putInt(KEY_LISTEN_PORT, clampedPort)

        if (!newPlaintextPassword.isNullOrEmpty()) {
            editor.putString(KEY_AUTH_KEY, PartialMd5Hasher.md5Hex(newPlaintextPassword))
        }
        editor.apply()
    }

    fun setProxyEnabled(enabled: Boolean) {
        prefs.edit().putBoolean(KEY_PROXY_ENABLED, enabled).apply()
    }

    fun setBooxWhitelistConfirmed(confirmed: Boolean) {
        prefs.edit().putBoolean(KEY_BOOX_WHITELIST_CONFIRMED, confirmed).apply()
    }

    override fun recordForwarded(timestampMs: Long, summary: String, queuedCount: Int) {
        prefs.edit()
            .putLong(KEY_LAST_SYNC_TIME_MS, timestampMs)
            .putString(KEY_LAST_FORWARDED_SUMMARY, summary)
            .putInt(KEY_QUEUED_COUNT, queuedCount)
            .putString(KEY_LAST_ERROR, "")
            .apply()
    }

    override fun recordQueued(timestampMs: Long, summary: String, queuedCount: Int, error: String) {
        prefs.edit()
            .putLong(KEY_LAST_SYNC_TIME_MS, timestampMs)
            .putString(KEY_LAST_FORWARDED_SUMMARY, summary)
            .putInt(KEY_QUEUED_COUNT, queuedCount)
            .putString(KEY_LAST_ERROR, error)
            .apply()
    }

    override fun recordError(error: String, queuedCount: Int?) {
        val editor = prefs.edit().putString(KEY_LAST_ERROR, error)
        if (queuedCount != null) {
            editor.putInt(KEY_QUEUED_COUNT, queuedCount)
        }
        editor.apply()
    }

    override fun updateQueuedCount(queuedCount: Int) {
        prefs.edit().putInt(KEY_QUEUED_COUNT, queuedCount).apply()
    }

    override fun getStatus(): SyncStatusSnapshot {
        return SyncStatusSnapshot(
            lastSyncTimeMs = prefs.getLong(KEY_LAST_SYNC_TIME_MS, 0L),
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
        const val DEFAULT_PORT = 8080
        const val MIN_PORT = 1024
        const val MAX_PORT = 65535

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
