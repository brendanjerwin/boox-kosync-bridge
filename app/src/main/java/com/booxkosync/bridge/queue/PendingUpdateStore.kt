package com.booxkosync.bridge.queue

import android.content.ContentValues
import android.content.Context
import android.database.sqlite.SQLiteDatabase
import android.database.sqlite.SQLiteOpenHelper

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
    val document: String,
    val requestBody: String,
    val acceptHeader: String?,
    val contentType: String?,
    val percentage: Double?,
    val createdAtMs: Long,
    val attemptCount: Int,
    val lastError: String?
)

interface UpdateQueueStore {
    fun enqueueOrReplace(
        document: String,
        requestBody: String,
        acceptHeader: String?,
        contentType: String?,
        percentage: Double?,
        createdAtMs: Long,
        initialError: String?
    ): Int

    fun listPending(): List<QueuedUpdate>
    fun findLatestForDocument(document: String): QueuedUpdate?
    fun remove(id: Long): Int
    fun removeByDocument(document: String): Int
    fun recordAttemptFailure(id: Long, error: String)
    fun count(): Int
}

/**
 * Durable SQLite store-and-forward queue for KOSync progress PUT updates when
 * upstream is unreachable or rejects configured credentials. Coalesces multiple
 * offline updates per document hash so the latest progress for every book is
 * preserved and never dropped.
 *
 * Schema v2 removes the unused v0.1.0 `auth_user` and `auth_key` columns
 * without dropping queued rows (preserving progress across in-place upgrades
 * from v0.1.0 while scrubbing any stored credentials at rest).
 */
class SqlitePendingUpdateStore(context: Context) : SQLiteOpenHelper(
    context.applicationContext,
    DB_NAME,
    null,
    DB_VERSION
), UpdateQueueStore {

    override fun onCreate(db: SQLiteDatabase) {
        db.execSQL(
            """
            CREATE TABLE $TABLE_PENDING (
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
        )
        db.execSQL("CREATE INDEX idx_pending_doc ON $TABLE_PENDING (document)")
    }

    override fun onUpgrade(db: SQLiteDatabase, oldVersion: Int, newVersion: Int) {
        if (oldVersion < 2) {
            // Non-destructive v1 -> v2 migration: preserve the latest queued
            // progress per document from v0.1.0 while removing auth_user and
            // auth_key columns (and request_path) completely.
            db.execSQL(
                """
                CREATE TABLE ${TABLE_PENDING}_v2 (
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
            )
            db.execSQL(
                """
                INSERT INTO ${TABLE_PENDING}_v2 (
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
            db.execSQL("ALTER TABLE ${TABLE_PENDING}_v2 RENAME TO $TABLE_PENDING")
            db.execSQL("CREATE INDEX idx_pending_doc ON $TABLE_PENDING (document)")
        }
    }

    @Synchronized
    override fun enqueueOrReplace(
        document: String,
        requestBody: String,
        acceptHeader: String?,
        contentType: String?,
        percentage: Double?,
        createdAtMs: Long,
        initialError: String?
    ): Int {
        val db = writableDatabase
        val normalizedDoc = document.lowercase()
        db.beginTransaction()
        try {
            if (normalizedDoc.isNotBlank()) {
                db.delete(TABLE_PENDING, "document = ?", arrayOf(normalizedDoc))
            }

            val values = ContentValues().apply {
                put("document", normalizedDoc)
                put("request_body", requestBody)
                if (acceptHeader != null) put("accept_header", acceptHeader) else putNull("accept_header")
                if (contentType != null) put("content_type", contentType) else putNull("content_type")
                if (percentage != null && percentage.isFinite()) put("percentage", percentage) else putNull("percentage")
                put("created_at_ms", createdAtMs)
                put("attempt_count", 0)
                if (initialError != null) put("last_error", initialError) else putNull("last_error")
            }
            db.insertOrThrow(TABLE_PENDING, null, values)
            db.setTransactionSuccessful()
        } finally {
            db.endTransaction()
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
    override fun findLatestForDocument(document: String): QueuedUpdate? {
        val normalizedDoc = document.lowercase()
        readableDatabase.query(
            TABLE_PENDING,
            COLUMNS,
            "document = ?",
            arrayOf(normalizedDoc),
            null,
            null,
            "created_at_ms DESC, id DESC",
            "1"
        ).use { c ->
            return if (c.moveToFirst()) readRow(c) else null
        }
    }

    @Synchronized
    override fun remove(id: Long): Int {
        val db = writableDatabase
        db.delete(TABLE_PENDING, "id = ?", arrayOf(id.toString()))
        return countLocked(db)
    }

    @Synchronized
    override fun removeByDocument(document: String): Int {
        val db = writableDatabase
        val normalizedDoc = document.lowercase()
        if (normalizedDoc.isNotBlank()) {
            db.delete(TABLE_PENDING, "document = ?", arrayOf(normalizedDoc))
        }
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

    private fun countLocked(db: SQLiteDatabase): Int {
        db.rawQuery("SELECT COUNT(*) FROM $TABLE_PENDING", null).use { c ->
            return if (c.moveToFirst()) c.getInt(0) else 0
        }
    }

    private fun readRow(c: android.database.Cursor): QueuedUpdate {
        return QueuedUpdate(
            id = c.getLong(0),
            document = c.getString(1),
            requestBody = c.getString(2),
            acceptHeader = if (c.isNull(3)) null else c.getString(3),
            contentType = if (c.isNull(4)) null else c.getString(4),
            percentage = if (c.isNull(5)) null else c.getDouble(5),
            createdAtMs = c.getLong(6),
            attemptCount = c.getInt(7),
            lastError = if (c.isNull(8)) null else c.getString(8)
        )
    }

    companion object {
        private const val DB_NAME = "pending_kosync_updates.db"
        private const val DB_VERSION = 2
        private const val TABLE_PENDING = "pending_updates"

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
