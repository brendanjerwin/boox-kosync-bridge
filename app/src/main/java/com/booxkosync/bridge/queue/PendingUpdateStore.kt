package com.booxkosync.bridge.queue

import android.content.ContentValues
import android.content.Context
import android.database.Cursor
import android.database.sqlite.SQLiteDatabase
import android.database.sqlite.SQLiteOpenHelper
import androidx.core.database.sqlite.transaction
import com.booxkosync.bridge.domain.BookHash
import com.booxkosync.bridge.domain.EpochMillis
import com.booxkosync.bridge.domain.EpochSeconds
import com.booxkosync.bridge.domain.LocalProgressFingerprint
import com.booxkosync.bridge.domain.ProgressFraction
import com.booxkosync.bridge.domain.ProgressSnapshot
import com.booxkosync.bridge.domain.ProgressSyncStateStore
import com.booxkosync.bridge.domain.SyncedBookState

/**
 * A durably queued KOSync progress PUT waiting to be delivered upstream.
 *
 * Deliberately carries NO credential fields (`authUser`/`authKey`): queued
 * updates belong to the single device's configured upstream account, and the
 * transport authenticates exclusively from [BridgeConfigProvider] at flush
 * time. See POSTMORTEM.md.
 *
 * [eventTimestamp] preserves the record's original Unix-second timestamp across
 * retries and replays — NEVER overwritten with wall-clock `now`.
 */
data class QueuedUpdate(
    val id: Long,
    val document: BookHash?,
    val requestBody: String,
    val acceptHeader: String?,
    val contentType: String?,
    val percentage: ProgressFraction?,
    val eventTimestamp: EpochSeconds?,
    val createdAt: EpochMillis,
    val attemptCount: Int,
    val lastError: String?
)

interface UpdateQueueStore {
    fun enqueueOrReplace(
        document: BookHash?,
        requestBody: String,
        acceptHeader: String?,
        contentType: String?,
        percentage: ProgressFraction?,
        eventTimestamp: EpochSeconds?,
        createdAt: EpochMillis,
        initialError: String?
    ): Int

    fun listPending(): List<QueuedUpdate>
    fun findLatestForDocument(document: BookHash): QueuedUpdate?
    fun containsId(id: Long): Boolean
    fun remove(id: Long): Int
    fun removeByDocument(document: BookHash): Int
    fun recordAttemptFailure(id: Long, error: String)
    fun count(): Int
}

/**
 * Durable SQLite store-and-forward queue and persisted timestamped sync-state store.
 *
 * - Coalesces multiple offline updates per validated [BookHash] so the latest
 *   progress for every book is preserved and never dropped, keeping each item's
 *   original [QueuedUpdate.eventTimestamp] immutable across retries.
 * - Persists per-document timestamped remote & local sync state in `sync_state`
 *   (schema v4) across app restarts and device reboots so newest-timestamp-wins
 *   conflict resolution works without percentage-only proxies.
 * - Uses WAL mode and a process-wide singleton ([getInstance]) so the foreground
 *   proxy service, WorkManager flusher, BroadcastReceiver, and UI share one
 *   coordinated SQLite connection without `SQLiteDatabaseLockedException` races.
 * - Schema v1 -> v2 removes v0.1.0 `auth_user`/`auth_key` columns non-destructively.
 * - Schema v2 -> v3 adds `progress_baselines` non-destructively.
 * - Schema v3 -> v4 adds immutable `event_timestamp_sec` on `pending_updates` and
 *   creates `sync_state`, migrating existing `progress_baselines` timestamps
 *   non-destructively.
 */
class SqlitePendingUpdateStore internal constructor(
    context: Context,
    dbName: String = DB_NAME
) : SQLiteOpenHelper(
    context.applicationContext,
    dbName,
    null,
    DB_VERSION
), UpdateQueueStore, ProgressSyncStateStore {

    override fun onConfigure(db: SQLiteDatabase) {
        super.onConfigure(db)
        db.enableWriteAheadLogging()
    }

    override fun onCreate(db: SQLiteDatabase) {
        db.execSQL(createPendingTableSql(TABLE_PENDING))
        db.execSQL("CREATE INDEX idx_pending_doc ON $TABLE_PENDING (document)")
        db.execSQL(createSyncStateTableSql())
    }

    override fun onUpgrade(db: SQLiteDatabase, oldVersion: Int, newVersion: Int) {
        if (oldVersion < 2) {
            // Non-destructive v1 -> v2 migration: preserve the latest queued
            // progress per document from v0.1.0 while removing auth_user and
            // auth_key columns (and request_path) completely.
            val tmpTable = "${TABLE_PENDING}_v2"
            db.execSQL(createPendingTableV2Sql(tmpTable))
            db.execSQL(
                """
                INSERT INTO $tmpTable (
                    id, document, request_body, accept_header, content_type,
                    percentage, created_at_ms, attempt_count, last_error
                )
                SELECT
                    p.id, LOWER(p.document), p.request_body, p.accept_header, p.content_type,
                    p.percentage, p.created_at_ms, p.attempt_count, p.last_error
                FROM $TABLE_PENDING p
                WHERE p.id = (
                    SELECT p2.id FROM $TABLE_PENDING p2
                    WHERE LOWER(p2.document) = LOWER(p.document)
                    ORDER BY p2.created_at_ms DESC, p2.id DESC
                    LIMIT 1
                )
                """.trimIndent()
            )
            db.execSQL("DROP TABLE $TABLE_PENDING")
            db.execSQL("ALTER TABLE $tmpTable RENAME TO $TABLE_PENDING")
            db.execSQL("CREATE INDEX idx_pending_doc ON $TABLE_PENDING (document)")
        }
        if (oldVersion < 3) {
            db.execSQL(createLegacyBaselinesTableSql())
        }
        if (oldVersion < 4) {
            // Non-destructive v3 -> v4 migration:
            // 1. Add immutable event_timestamp_sec column to pending_updates, preserving
            //    each already-queued row's original capture time (created_at_ms / 1000).
            db.execSQL("ALTER TABLE $TABLE_PENDING ADD COLUMN event_timestamp_sec INTEGER")
            db.execSQL(
                """
                UPDATE $TABLE_PENDING
                SET event_timestamp_sec = CASE
                    WHEN created_at_ms >= 1000 THEN created_at_ms / 1000
                    ELSE NULL
                END
                WHERE event_timestamp_sec IS NULL
                """.trimIndent()
            )
            // 2. Create timestamped sync_state table and migrate prior baseline timestamps.
            db.execSQL(createSyncStateTableSql())
            db.execSQL(
                """
                INSERT OR IGNORE INTO $TABLE_SYNC_STATE (
                    document, local_timestamp_sec, local_percentage
                )
                SELECT
                    LOWER(document),
                    CASE WHEN updated_at_ms >= 1000 THEN updated_at_ms / 1000 ELSE NULL END,
                    percentage
                FROM $TABLE_LEGACY_BASELINES
                WHERE updated_at_ms >= 1000
                """.trimIndent()
            )
        }
    }

    @Synchronized
    override fun enqueueOrReplace(
        document: BookHash?,
        requestBody: String,
        acceptHeader: String?,
        contentType: String?,
        percentage: ProgressFraction?,
        eventTimestamp: EpochSeconds?,
        createdAt: EpochMillis,
        initialError: String?
    ): Int {
        val db = writableDatabase
        db.transaction {
            if (document != null) {
                delete(TABLE_PENDING, "document = ?", arrayOf(document.value))
            }

            val values = ContentValues().apply {
                put("document", document?.value.orEmpty())
                put("request_body", requestBody)
                if (acceptHeader != null) put("accept_header", acceptHeader) else putNull("accept_header")
                if (contentType != null) put("content_type", contentType) else putNull("content_type")
                if (percentage != null) put("percentage", percentage.value) else putNull("percentage")
                if (eventTimestamp != null) put("event_timestamp_sec", eventTimestamp.value) else putNull("event_timestamp_sec")
                put("created_at_ms", createdAt.value)
                put("attempt_count", 0)
                if (initialError != null) put("last_error", initialError) else putNull("last_error")
            }
            insertOrThrow(TABLE_PENDING, null, values)
        }
        return countLocked(db)
    }

    @Synchronized
    override fun listPending(): List<QueuedUpdate> {
        val results = mutableListOf<QueuedUpdate>()
        readableDatabase.query(
            TABLE_PENDING,
            PENDING_COLUMNS,
            null,
            null,
            null,
            null,
            "created_at_ms ASC, id ASC"
        ).use { c ->
            while (c.moveToNext()) {
                results.add(readPendingRow(c))
            }
        }
        return results
    }

    @Synchronized
    override fun findLatestForDocument(document: BookHash): QueuedUpdate? {
        readableDatabase.query(
            TABLE_PENDING,
            PENDING_COLUMNS,
            "document = ?",
            arrayOf(document.value),
            null,
            null,
            "created_at_ms DESC, id DESC",
            "1"
        ).use { c ->
            return if (c.moveToFirst()) readPendingRow(c) else null
        }
    }

    @Synchronized
    override fun containsId(id: Long): Boolean {
        readableDatabase.rawQuery(
            "SELECT 1 FROM $TABLE_PENDING WHERE id = ? LIMIT 1",
            arrayOf(id.toString())
        ).use { c ->
            return c.moveToFirst()
        }
    }

    @Synchronized
    override fun remove(id: Long): Int {
        val db = writableDatabase
        db.delete(TABLE_PENDING, "id = ?", arrayOf(id.toString()))
        return countLocked(db)
    }

    @Synchronized
    override fun removeByDocument(document: BookHash): Int {
        val db = writableDatabase
        db.delete(TABLE_PENDING, "document = ?", arrayOf(document.value))
        return countLocked(db)
    }

    @Synchronized
    override fun recordAttemptFailure(id: Long, error: String) {
        writableDatabase.execSQL(
            "UPDATE $TABLE_PENDING SET attempt_count = attempt_count + 1, last_error = ? WHERE id = ?",
            arrayOf(error, id)
        )
    }

    @Synchronized
    override fun count(): Int = countLocked(readableDatabase)

    @Synchronized
    override fun getState(document: BookHash): SyncedBookState? {
        return querySyncState(readableDatabase, document)
    }

    @Synchronized
    override fun recordRemote(snapshot: ProgressSnapshot) {
        val incomingTs = snapshot.timestamp ?: return
        val db = writableDatabase
        db.transaction {
            val existing = querySyncState(this, snapshot.document)
            val existingRemoteTs = existing?.lastRemote?.timestamp
            if (existingRemoteTs != null && incomingTs < existingRemoteTs) {
                return@transaction
            }
            upsertSyncState(
                db = this,
                document = snapshot.document,
                remote = snapshot,
                local = existing?.lastLocal
            )
        }
    }

    @Synchronized
    override fun recordLocal(document: BookHash, local: LocalProgressFingerprint) {
        val db = writableDatabase
        db.transaction {
            val existing = querySyncState(this, document)
            val existingLocalTs = existing?.lastLocal?.timestamp
            if (existingLocalTs != null && local.timestamp < existingLocalTs) {
                return@transaction
            }
            upsertSyncState(
                db = this,
                document = document,
                remote = existing?.lastRemote,
                local = local
            )
        }
    }

    private fun querySyncState(db: SQLiteDatabase, document: BookHash): SyncedBookState? {
        db.query(
            TABLE_SYNC_STATE,
            SYNC_STATE_COLUMNS,
            "document = ?",
            arrayOf(document.value),
            null,
            null,
            null,
            "1"
        ).use { c ->
            if (!c.moveToFirst()) return null
            val remoteTs = if (c.isNull(0)) null else EpochSeconds.ofPositive(c.getLong(0))
            val remotePct = if (c.isNull(1)) null else ProgressFraction.of(c.getDouble(1))
            val remoteProgress = if (c.isNull(2)) null else c.getString(2)
            val remoteBody = if (c.isNull(3)) null else c.getString(3)
            val lastRemote = if (remoteTs != null) {
                ProgressSnapshot(
                    document = document,
                    progress = remoteProgress,
                    percentage = remotePct,
                    timestamp = remoteTs,
                    rawBody = remoteBody.orEmpty()
                )
            } else {
                null
            }

            val localTs = if (c.isNull(4)) null else EpochSeconds.ofPositive(c.getLong(4))
            val localPct = if (c.isNull(5)) null else ProgressFraction.of(c.getDouble(5))
            val localProgress = if (c.isNull(6)) null else c.getString(6)
            val lastLocal = if (localTs != null) {
                LocalProgressFingerprint(
                    progress = localProgress,
                    percentage = localPct,
                    timestamp = localTs
                )
            } else {
                null
            }

            return if (lastRemote == null && lastLocal == null) {
                null
            } else {
                SyncedBookState(document = document, lastRemote = lastRemote, lastLocal = lastLocal)
            }
        }
    }

    private fun upsertSyncState(
        db: SQLiteDatabase,
        document: BookHash,
        remote: ProgressSnapshot?,
        local: LocalProgressFingerprint?
    ) {
        val values = ContentValues().apply {
            put("document", document.value)
            val remoteTs = remote?.timestamp
            if (remoteTs != null) put("remote_timestamp_sec", remoteTs.value) else putNull("remote_timestamp_sec")
            val remotePct = remote?.percentage
            if (remotePct != null) put("remote_percentage", remotePct.value) else putNull("remote_percentage")
            val remoteProg = remote?.progress
            if (remoteProg != null) put("remote_progress", remoteProg) else putNull("remote_progress")
            val remoteBody = remote?.rawBody?.takeIf { it.isNotEmpty() }
            if (remoteBody != null) put("remote_raw_body", remoteBody) else putNull("remote_raw_body")

            if (local != null) {
                put("local_timestamp_sec", local.timestamp.value)
                if (local.percentage != null) put("local_percentage", local.percentage.value) else putNull("local_percentage")
                if (local.progress != null) put("local_progress", local.progress) else putNull("local_progress")
            } else {
                putNull("local_timestamp_sec")
                putNull("local_percentage")
                putNull("local_progress")
            }
        }
        db.insertWithOnConflict(
            TABLE_SYNC_STATE,
            null,
            values,
            SQLiteDatabase.CONFLICT_REPLACE
        )
    }

    private fun countLocked(db: SQLiteDatabase): Int {
        db.rawQuery("SELECT COUNT(*) FROM $TABLE_PENDING", null).use { c ->
            return if (c.moveToFirst()) c.getInt(0) else 0
        }
    }

    private fun readPendingRow(c: Cursor): QueuedUpdate {
        val rawDoc = c.getString(1)
        val rawPct = if (c.isNull(5)) null else c.getDouble(5)
        val rawEventTs = if (c.isNull(6)) null else EpochSeconds.ofPositive(c.getLong(6))
        return QueuedUpdate(
            id = c.getLong(0),
            document = BookHash.parse(rawDoc),
            requestBody = c.getString(2),
            acceptHeader = if (c.isNull(3)) null else c.getString(3),
            contentType = if (c.isNull(4)) null else c.getString(4),
            percentage = rawPct?.let { ProgressFraction.of(it) },
            eventTimestamp = rawEventTs,
            createdAt = EpochMillis(c.getLong(7)),
            attemptCount = c.getInt(8),
            lastError = if (c.isNull(9)) null else c.getString(9)
        )
    }

    companion object {
        const val DB_NAME = "pending_kosync_updates.db"
        const val DB_VERSION = 4
        const val TABLE_PENDING = "pending_updates"
        const val TABLE_SYNC_STATE = "sync_state"
        const val TABLE_LEGACY_BASELINES = "progress_baselines"

        @Volatile
        private var instance: SqlitePendingUpdateStore? = null

        fun getInstance(context: Context): SqlitePendingUpdateStore {
            return instance ?: synchronized(this) {
                instance ?: SqlitePendingUpdateStore(context.applicationContext).also { instance = it }
            }
        }

        internal fun createPendingTableSql(tableName: String): String =
            """
            CREATE TABLE $tableName (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                document TEXT NOT NULL,
                request_body TEXT NOT NULL,
                accept_header TEXT,
                content_type TEXT,
                percentage REAL,
                event_timestamp_sec INTEGER,
                created_at_ms INTEGER NOT NULL,
                attempt_count INTEGER NOT NULL DEFAULT 0,
                last_error TEXT
            )
            """.trimIndent()

        private fun createPendingTableV2Sql(tableName: String): String =
            """
            CREATE TABLE $tableName (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                document TEXT NOT NULL,
                request_body TEXT NOT NULL,
                accept_header TEXT,
                content_type TEXT,
                percentage REAL,
                created_at_ms INTEGER NOT NULL,
                attempt_count INTEGER NOT NULL DEFAULT 0,
                last_error TEXT
            )
            """.trimIndent()

        private fun createLegacyBaselinesTableSql(): String =
            """
            CREATE TABLE IF NOT EXISTS $TABLE_LEGACY_BASELINES (
                document TEXT PRIMARY KEY,
                percentage REAL NOT NULL,
                updated_at_ms INTEGER NOT NULL
            )
            """.trimIndent()

        internal fun createSyncStateTableSql(): String =
            """
            CREATE TABLE IF NOT EXISTS $TABLE_SYNC_STATE (
                document TEXT PRIMARY KEY,
                remote_timestamp_sec INTEGER,
                remote_percentage REAL,
                remote_progress TEXT,
                remote_raw_body TEXT,
                local_timestamp_sec INTEGER,
                local_percentage REAL,
                local_progress TEXT
            )
            """.trimIndent()

        private val PENDING_COLUMNS = arrayOf(
            "id",
            "document",
            "request_body",
            "accept_header",
            "content_type",
            "percentage",
            "event_timestamp_sec",
            "created_at_ms",
            "attempt_count",
            "last_error"
        )

        private val SYNC_STATE_COLUMNS = arrayOf(
            "remote_timestamp_sec",
            "remote_percentage",
            "remote_progress",
            "remote_raw_body",
            "local_timestamp_sec",
            "local_percentage",
            "local_progress"
        )
    }
}
