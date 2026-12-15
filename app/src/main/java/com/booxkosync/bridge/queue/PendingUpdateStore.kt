package com.booxkosync.bridge.queue

import android.content.ContentValues
import android.content.Context
import android.database.Cursor
import android.database.sqlite.SQLiteDatabase
import android.database.sqlite.SQLiteOpenHelper
import androidx.core.database.sqlite.transaction
import com.booxkosync.bridge.domain.BookHash
import com.booxkosync.bridge.domain.EpochMillis
import com.booxkosync.bridge.domain.ProgressFraction

/**
 * A durably queued KOSync progress PUT waiting to be delivered upstream.
 *
 * Deliberately carries NO credential fields (`authUser`/`authKey`): queued
 * updates belong to the single device's configured upstream account, and the
 * transport authenticates exclusively from [BridgeConfigProvider] at flush
 * time. See POSTMORTEM.md.
 */
data class QueuedUpdate(
    val id: Long,
    val document: BookHash?,
    val requestBody: String,
    val acceptHeader: String?,
    val contentType: String?,
    val percentage: ProgressFraction?,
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
 * Persisted per-document forward-only progress baseline.
 *
 * Records the high-water [ProgressFraction] recently pulled (GET response
 * served) or forwarded (successful PUT) for each [BookHash], persisted across
 * app and device restarts. Prevents a fresh/restarted reader session (e.g.,
 * Kobalt opened via launcher at 0% on the same `device_id`) from overwriting
 * upstream reading progress with an older position.
 */
interface ProgressBaselineStore {
    fun getBaseline(document: BookHash): ProgressFraction?

    /**
     * Advances the stored baseline for [document] to `max(existing, percentage)`
     * and returns the resulting baseline. Never lowers an existing baseline.
     */
    fun recordForwardProgress(
        document: BookHash,
        percentage: ProgressFraction,
        updatedAt: EpochMillis
    ): ProgressFraction
}

/**
 * Durable SQLite store-and-forward queue and persisted progress-baseline store.
 *
 * - Coalesces multiple offline updates per validated [BookHash] so the latest
 *   progress for every book is preserved and never dropped.
 * - Persists per-document monotonic baselines in `progress_baselines` (schema v3)
 *   across app restarts and device reboots.
 * - Uses WAL mode and a process-wide singleton ([getInstance]) so the foreground
 *   proxy service, WorkManager flusher, BroadcastReceiver, and UI share one
 *   coordinated SQLite connection without `SQLiteDatabaseLockedException` races.
 * - Schema v1 -> v2 removes v0.1.0 `auth_user`/`auth_key` columns non-destructively.
 * - Schema v2 -> v3 adds `progress_baselines` non-destructively.
 */
class SqlitePendingUpdateStore internal constructor(
    context: Context,
    dbName: String = DB_NAME
) : SQLiteOpenHelper(
    context.applicationContext,
    dbName,
    null,
    DB_VERSION
), UpdateQueueStore, ProgressBaselineStore {

    override fun onConfigure(db: SQLiteDatabase) {
        super.onConfigure(db)
        db.enableWriteAheadLogging()
    }

    override fun onCreate(db: SQLiteDatabase) {
        db.execSQL(createPendingTableSql(TABLE_PENDING))
        db.execSQL("CREATE INDEX idx_pending_doc ON $TABLE_PENDING (document)")
        db.execSQL(createBaselinesTableSql())
    }

    override fun onUpgrade(db: SQLiteDatabase, oldVersion: Int, newVersion: Int) {
        if (oldVersion < 2) {
            // Non-destructive v1 -> v2 migration: preserve the latest queued
            // progress per document from v0.1.0 while removing auth_user and
            // auth_key columns (and request_path) completely.
            val tmpTable = "${TABLE_PENDING}_v2"
            db.execSQL(createPendingTableSql(tmpTable))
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
            db.execSQL(createBaselinesTableSql())
        }
    }

    @Synchronized
    override fun enqueueOrReplace(
        document: BookHash?,
        requestBody: String,
        acceptHeader: String?,
        contentType: String?,
        percentage: ProgressFraction?,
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
            COLUMNS,
            null,
            null,
            null,
            null,
            "created_at_ms ASC, id ASC"
        ).use { c ->
            while (c.moveToNext()) {
                results.add(readRow(c))
            }
        }
        return results
    }

    @Synchronized
    override fun findLatestForDocument(document: BookHash): QueuedUpdate? {
        readableDatabase.query(
            TABLE_PENDING,
            COLUMNS,
            "document = ?",
            arrayOf(document.value),
            null,
            null,
            "created_at_ms DESC, id DESC",
            "1"
        ).use { c ->
            return if (c.moveToFirst()) readRow(c) else null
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
    override fun getBaseline(document: BookHash): ProgressFraction? {
        readableDatabase.query(
            TABLE_BASELINES,
            arrayOf("percentage"),
            "document = ?",
            arrayOf(document.value),
            null,
            null,
            null,
            "1"
        ).use { c ->
            if (!c.moveToFirst() || c.isNull(0)) return null
            return ProgressFraction.of(c.getDouble(0))
        }
    }

    @Synchronized
    override fun recordForwardProgress(
        document: BookHash,
        percentage: ProgressFraction,
        updatedAt: EpochMillis
    ): ProgressFraction {
        val db = writableDatabase
        return db.transaction {
            val existing = query(
                TABLE_BASELINES,
                arrayOf("percentage"),
                "document = ?",
                arrayOf(document.value),
                null,
                null,
                null,
                "1"
            ).use { c ->
                if (c.moveToFirst() && !c.isNull(0)) ProgressFraction.of(c.getDouble(0)) else null
            }

            val next = if (existing != null && existing >= percentage) existing else percentage
            if (existing == null || next > existing) {
                val values = ContentValues().apply {
                    put("document", document.value)
                    put("percentage", next.value)
                    put("updated_at_ms", updatedAt.value)
                }
                insertWithOnConflict(
                    TABLE_BASELINES,
                    null,
                    values,
                    SQLiteDatabase.CONFLICT_REPLACE
                )
            }
            next
        }
    }

    private fun countLocked(db: SQLiteDatabase): Int {
        db.rawQuery("SELECT COUNT(*) FROM $TABLE_PENDING", null).use { c ->
            return if (c.moveToFirst()) c.getInt(0) else 0
        }
    }

    private fun readRow(c: Cursor): QueuedUpdate {
        val rawDoc = c.getString(1)
        val rawPct = if (c.isNull(5)) null else c.getDouble(5)
        return QueuedUpdate(
            id = c.getLong(0),
            document = BookHash.parse(rawDoc),
            requestBody = c.getString(2),
            acceptHeader = if (c.isNull(3)) null else c.getString(3),
            contentType = if (c.isNull(4)) null else c.getString(4),
            percentage = rawPct?.let { ProgressFraction.of(it) },
            createdAt = EpochMillis(c.getLong(6)),
            attemptCount = c.getInt(7),
            lastError = if (c.isNull(8)) null else c.getString(8)
        )
    }

    companion object {
        const val DB_NAME = "pending_kosync_updates.db"
        const val DB_VERSION = 3
        const val TABLE_PENDING = "pending_updates"
        const val TABLE_BASELINES = "progress_baselines"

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
                created_at_ms INTEGER NOT NULL,
                attempt_count INTEGER NOT NULL DEFAULT 0,
                last_error TEXT
            )
            """.trimIndent()

        internal fun createBaselinesTableSql(): String =
            """
            CREATE TABLE IF NOT EXISTS $TABLE_BASELINES (
                document TEXT PRIMARY KEY,
                percentage REAL NOT NULL,
                updated_at_ms INTEGER NOT NULL
            )
            """.trimIndent()

        private val COLUMNS = arrayOf(
            "id",
            "document",
            "request_body",
            "accept_header",
            "content_type",
            "percentage",
            "created_at_ms",
            "attempt_count",
            "last_error"
        )
    }
}
