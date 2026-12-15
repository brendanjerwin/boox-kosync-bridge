package com.booxkosync.bridge.persistence

import android.app.NotificationManager
import android.content.Context
import android.content.Intent
import android.database.sqlite.SQLiteDatabase
import android.database.sqlite.SQLiteOpenHelper
import com.booxkosync.bridge.data.ConfigStore
import com.booxkosync.bridge.domain.BaseUrl
import com.booxkosync.bridge.domain.BookHash
import com.booxkosync.bridge.domain.EpochMillis
import com.booxkosync.bridge.domain.KosyncAuthKey
import com.booxkosync.bridge.domain.ListenPort
import com.booxkosync.bridge.domain.ProgressFraction
import com.booxkosync.bridge.onyx.BookHashCacheDb
import com.booxkosync.bridge.onyx.CachedBookHash
import com.booxkosync.bridge.queue.SqlitePendingUpdateStore
import com.booxkosync.bridge.service.BootReceiver
import com.booxkosync.bridge.service.KosyncProxyService
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.Robolectric
import org.robolectric.RobolectricTestRunner
import org.robolectric.RuntimeEnvironment
import org.robolectric.Shadows.shadowOf
import org.robolectric.annotation.Config

/**
 * Real Android SQLite, SharedPreferences, and BroadcastReceiver tests powered by
 * Robolectric (API 33 — matching Android 13 targetSdk).
 */
@RunWith(RobolectricTestRunner::class)
@Config(sdk = [33])
class AndroidPersistenceAndReceiverTest {

    private fun appContext(): Context = RuntimeEnvironment.getApplication()
    private fun hash(s: String): BookHash = requireNotNull(BookHash.parse(s))
    private fun pct(v: Double): ProgressFraction = requireNotNull(ProgressFraction.of(v))

    @Test
    fun sqlitePendingStoreMigratesV1SchemaNonDestructivelyDroppingCredentialsAndCreatingBaselines() {
        val dbName = "migration_v1_to_v3_test.db"
        val ctx = appContext()
        ctx.deleteDatabase(dbName)

        // Create authentic v0.1.0 schema v1 database containing stored credentials & duplicate case variants
        val v1Helper = object : SQLiteOpenHelper(ctx, dbName, null, 1) {
            override fun onCreate(db: SQLiteDatabase) {
                db.execSQL(
                    """
                    CREATE TABLE pending_updates (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        document TEXT NOT NULL,
                        request_path TEXT NOT NULL,
                        request_body TEXT NOT NULL,
                        auth_user TEXT,
                        auth_key TEXT,
                        accept_header TEXT,
                        content_type TEXT,
                        percentage REAL,
                        created_at_ms INTEGER NOT NULL,
                        attempt_count INTEGER NOT NULL DEFAULT 0,
                        last_error TEXT
                    )
                    """.trimIndent()
                )
                db.execSQL(
                    """
                    INSERT INTO pending_updates
                    (document, request_path, request_body, auth_user, auth_key, accept_header, content_type, percentage, created_at_ms, attempt_count, last_error)
                    VALUES
                    ('DOCA', '/syncs/progress', '{"document":"doca","percentage":0.2}', 'leaked-user', 'leaked-key', 'application/vnd.koreader.v1+json', 'application/json', 0.2, 1000, 1, 'err1'),
                    ('doca', '/syncs/progress', '{"document":"doca","percentage":0.6}', 'leaked-user', 'leaked-key', 'application/vnd.koreader.v1+json', 'application/json', 0.6, 2000, 0, 'err2'),
                    ('DocB', '/syncs/progress', '{"document":"docb","percentage":0.4}', 'other-user', 'other-key', NULL, NULL, 0.4, 1500, 2, 'err3')
                    """.trimIndent()
                )
            }

            override fun onUpgrade(db: SQLiteDatabase, oldVersion: Int, newVersion: Int) = Unit
        }
        v1Helper.writableDatabase.close()

        // Open with current v3 store -> triggers v1 -> v2 -> v3 upgrade
        val store = SqlitePendingUpdateStore(ctx, dbName)
        store.use { s ->
            val pending = s.listPending()
            assertEquals("must preserve latest row per lowercased document", 2, pending.size)
            assertEquals(hash("docb"), pending[0].document)
            assertEquals(0.4, pending[0].percentage!!.value, 1e-6)
            assertEquals(hash("doca"), pending[1].document)
            assertEquals(0.6, pending[1].percentage!!.value, 1e-6)

            // Verify dead credential columns are completely gone from schema
            val columns = mutableSetOf<String>()
            s.readableDatabase.rawQuery("PRAGMA table_info(pending_updates)", null).use { c ->
                while (c.moveToNext()) columns.add(c.getString(1))
            }
            assertFalse("auth_user column must be scrubbed", columns.contains("auth_user"))
            assertFalse("auth_key column must be scrubbed", columns.contains("auth_key"))
            assertFalse("request_path column must be scrubbed", columns.contains("request_path"))

            // Verify progress_baselines table created in v3 works
            assertNull(s.getBaseline(hash("doca")))
            s.recordForwardProgress(hash("doca"), pct(0.89), EpochMillis(5000L))
            assertEquals(pct(0.89), s.getBaseline(hash("doca")))
        }
        ctx.deleteDatabase(dbName)
    }

    @Test
    fun sqlitePendingStoreCoalescesPersistsBaselinesAcrossRestartAndDoesNotCollideNullDocs() {
        val dbName = "queue_and_baseline_test.db"
        val ctx = appContext()
        ctx.deleteDatabase(dbName)

        SqlitePendingUpdateStore(ctx, dbName).use { store ->
            assertEquals(1, store.enqueueOrReplace(hash("doc1"), """{"document":"doc1","percentage":0.3}""", "a", "c", pct(0.3), EpochMillis(100L), "e1"))
            assertEquals(1, store.enqueueOrReplace(hash("doc1"), """{"document":"doc1","percentage":0.7}""", "a", "c", pct(0.7), EpochMillis(200L), "e2"))
            // Null-document rows must not overwrite each other
            assertEquals(2, store.enqueueOrReplace(null, "raw1", null, null, null, EpochMillis(300L), "e3"))
            assertEquals(3, store.enqueueOrReplace(null, "raw2", null, null, null, EpochMillis(400L), "e4"))

            val latest = store.findLatestForDocument(hash("doc1"))!!
            assertEquals(0.7, latest.percentage!!.value, 1e-6)
            assertTrue(store.containsId(latest.id))
            store.recordAttemptFailure(latest.id, "retry-err")
            val afterFail = store.findLatestForDocument(hash("doc1"))!!
            assertEquals(1, afterFail.attemptCount)
            assertEquals("retry-err", afterFail.lastError)

            assertEquals(2, store.removeByDocument(hash("doc1")))
            assertFalse(store.containsId(latest.id))

            // Monotonic baseline persistence
            assertEquals(pct(0.89), store.recordForwardProgress(hash("book9"), pct(0.89), EpochMillis(1000L)))
            assertEquals(pct(0.89), store.recordForwardProgress(hash("book9"), pct(0.20), EpochMillis(2000L)))
            assertEquals(pct(0.95), store.recordForwardProgress(hash("book9"), pct(0.95), EpochMillis(3000L)))
        }

        // Re-open DB (simulating process/device restart) -> baseline survives!
        SqlitePendingUpdateStore(ctx, dbName).use { reopened ->
            assertEquals(pct(0.95), reopened.getBaseline(hash("book9")))
            assertEquals(2, reopened.count())
        }
        ctx.deleteDatabase(dbName)
    }

    @Test
    fun bookHashCacheDbPrefersBinaryMd5OverFilenameFallbackAndDeletesCleanly() {
        val dbName = "hash_cache_test.db"
        val ctx = appContext()
        ctx.deleteDatabase(dbName)

        BookHashCacheDb(ctx, dbName).use { db ->
            val hBin = hash("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
            val hFn = hash("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
            db.upsert(CachedBookHash("/books/a.epub", 100L, 200L, hBin, hFn))
            db.upsert(CachedBookHash("/books/b.epub", 100L, 200L, null, hBin))

            // Binary match wins over filename match for the same hash
            assertEquals("/books/a.epub", db.findPathByHash(hBin)!!.path)
            assertEquals("/books/a.epub", db.findPathByHash(hFn)!!.path)
            assertNotNull(db.getByPath("/books/b.epub"))

            db.deleteByPath("/books/a.epub")
            assertNull(db.getByPath("/books/a.epub"))
            assertEquals("/books/b.epub", db.findPathByHash(hBin)!!.path)
        }
        ctx.deleteDatabase(dbName)
    }

    @Test
    fun configStorePersistsDomainTypesPreservesExistingKeyAndAvoidsSilentClamping() {
        val ctx = appContext()
        ctx.getSharedPreferences(ConfigStore.PREFS_NAME, Context.MODE_PRIVATE).edit().clear().commit()

        val store = ConfigStore(ctx)
        val initial = store.getConfig()
        assertNull(initial.upstreamUrl)
        assertNull(initial.authKey)
        assertEquals(ListenPort.DEFAULT, initial.listenPort)
        assertTrue(initial.proxyEnabled)
        assertFalse(initial.booxWhitelistConfirmed)
        assertNull(store.getStatus().lastSyncTime)

        store.saveSettings(
            upstreamUrl = BaseUrl.parseOrNull("https://sync.example.com/kosync"),
            username = "  alice  ",
            newPlaintextPassword = "secret",
            listenPort = ListenPort.parseUserPort(9090)!!
        )
        val saved = store.getConfig()
        assertEquals("https://sync.example.com/kosync", saved.upstreamUrl!!.value)
        assertEquals("alice", saved.username)
        assertEquals(KosyncAuthKey.fromPlaintextPassword("secret"), saved.authKey)
        assertEquals(9090, saved.listenPort.value)

        // Updating without new password preserves existing authKey
        store.saveSettings(
            upstreamUrl = BaseUrl.parseOrNull("https://sync.example.com/kosync"),
            username = "alice",
            newPlaintextPassword = null,
            listenPort = ListenPort.parseUserPort(9091)!!
        )
        assertEquals(KosyncAuthKey.fromPlaintextPassword("secret"), store.getConfig().authKey)
        assertEquals(9091, store.getConfig().listenPort.value)

        store.setProxyEnabled(false)
        store.setBooxWhitelistConfirmed(true)
        assertFalse(store.getConfig().proxyEnabled)
        assertTrue(store.getConfig().booxWhitelistConfirmed)

        // Status recording
        store.recordQueued(EpochMillis(1000L), "42% • Dune", 2, "offline")
        assertEquals(EpochMillis(1000L), store.getStatus().lastSyncTime)
        assertEquals(2, store.getStatus().queuedCount)
        assertEquals("offline", store.getStatus().lastError)

        store.recordForwarded(EpochMillis(2000L), "50% • Dune", 0)
        assertEquals("", store.getStatus().lastError)
        assertEquals(0, store.getStatus().queuedCount)

        store.recordError("warn", 1)
        assertEquals("warn", store.getStatus().lastError)
        assertEquals(1, store.getStatus().queuedCount)
    }

    @Test
    fun bootReceiverStartsServiceOnlyForBootOrPackageReplacedWhenEnabled() {
        val app = RuntimeEnvironment.getApplication()
        val store = ConfigStore(app)
        val receiver = BootReceiver()

        // Unrelated action -> no service start
        store.setProxyEnabled(true)
        receiver.onReceive(app, Intent("com.example.UNRELATED"))
        assertNull(shadowOf(app).nextStartedService)

        // Disabled proxy -> no service start on boot
        store.setProxyEnabled(false)
        receiver.onReceive(app, Intent(Intent.ACTION_BOOT_COMPLETED))
        assertNull(shadowOf(app).nextStartedService)

        // Enabled proxy -> starts KosyncProxyService on boot & package replace
        store.setProxyEnabled(true)
        receiver.onReceive(app, Intent(Intent.ACTION_BOOT_COMPLETED))
        val started1 = shadowOf(app).nextStartedService
        assertNotNull(started1)
        assertEquals(KosyncProxyService.ACTION_START, started1.action)

        receiver.onReceive(app, Intent(Intent.ACTION_MY_PACKAGE_REPLACED))
        val started2 = shadowOf(app).nextStartedService
        assertNotNull(started2)
        assertEquals(KosyncProxyService.ACTION_START, started2.action)
    }

    @Test
    fun sqlitePendingStorePreservesMetadataAndUnknownFieldsByteForByteAcrossReopen() {
        val dbName = "metadata_passthrough_sqlite_test.db"
        val ctx = appContext()
        ctx.deleteDatabase(dbName)
        val docHash = hash("abcdef0123456789abcdef0123456789")
        val rawBody = """{"document":"abcdef0123456789abcdef0123456789","progress":"/body/DocFragment[7]/body/p[3]/text().0","percentage":0.725,"device":"Boox Reader","device_id":"kobalt-boox","metadata":{"filename":"Books/Café — 村上春樹.epub","title":"Kafka on the Shore","authors":"Haruki Murakami"},"unknown_nested":{"arr":[1,2.50,null],"flag":false,"slash":"a/b/c"}}"""

        SqlitePendingUpdateStore(ctx, dbName).use { store ->
            assertEquals(
                1,
                store.enqueueOrReplace(
                    document = docHash,
                    requestBody = rawBody,
                    acceptHeader = "application/vnd.koreader.v1+json",
                    contentType = "application/json; charset=utf-8",
                    percentage = pct(0.725),
                    createdAt = EpochMillis(1_790_000_000_000L),
                    initialError = "offline"
                )
            )
        }

        // Reopen DB (simulating process/device restart) -> exact raw UTF-8 bytes survive verbatim
        SqlitePendingUpdateStore(ctx, dbName).use { reopened ->
            val pending = reopened.listPending()
            assertEquals(1, pending.size)
            assertEquals(rawBody, pending[0].requestBody)
            assertEquals(rawBody, reopened.findLatestForDocument(docHash)!!.requestBody)
        }
        ctx.deleteDatabase(dbName)
    }

    @Test
    fun proxyServiceDeduplicatesUnchangedNotificationsAndUpdatesWhenQueueCountChanges() {
        val app = RuntimeEnvironment.getApplication()
        val nm = app.getSystemService(NotificationManager::class.java)!!
        val shadowNm = shadowOf(nm)

        val controller = Robolectric.buildService(KosyncProxyService::class.java).create()
        val service = controller.get()
        try {
            KosyncProxyService.activePort.set(8080)
            nm.cancelAll()

            // First notification posts once
            service.updateNotificationIfChanged(0)
            assertEquals(1, shadowNm.size())
            val firstText = shadowOf(shadowNm.allNotifications.first()).contentText.toString()
            assertTrue(firstText.contains("8080"))

            // Subsequent calls with identical (port=8080, queued=0) are skipped (no NotificationManager.notify IPC)
            nm.cancelAll()
            service.updateNotificationIfChanged(0)
            service.updateNotificationIfChanged(0)
            assertEquals("unchanged (port, queuedCount) must not re-notify", 0, shadowNm.size())

            // Queue count transitions 0 -> 2 -> notifies with queued count
            service.updateNotificationIfChanged(2)
            assertEquals(1, shadowNm.size())
            val queuedText = shadowOf(shadowNm.allNotifications.first()).contentText.toString()
            assertTrue(queuedText.contains("2"))

            // Identical queued count 2 -> skipped
            nm.cancelAll()
            service.updateNotificationIfChanged(2)
            assertEquals(0, shadowNm.size())

            // Drains back 2 -> 0 -> notifies cleanly
            service.updateNotificationIfChanged(0)
            assertEquals(1, shadowNm.size())
        } finally {
            KosyncProxyService.activePort.set(null)
            controller.destroy()
        }
    }
}
