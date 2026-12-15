package com.booxkosync.bridge.queue

import android.content.ContentValues
import android.content.Context
import android.database.sqlite.SQLiteDatabase
import android.database.sqlite.SQLiteOpenHelper

data class QueuedUpdate(
    val id: Long,
    val document: String,
    val requestPath: String,
    val requestBody: String,
    val authUser: String?,
    val authKey: String?,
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
        requestPath: String,
        requestBody: String,
        authUser: String?,
        authKey: String?,
        acceptHeader: String?,
        contentType: String?,
        percentage: Double?,
        createdAtMs: Long,
        initialError: String?
    ): Int

    fun listPending(): List<QueuedUpdate>
    fun findLatestForDocument(document: String, authUser: String?): QueuedUpdate?
    fun remove(id: Long): Int
    fun removeByDocument(document: String, authUser: String?): Int
    fun recordAttemptFailure(id: Long, error: String)
    fun count(): Int
}

/**
 * Durable SQLite store-and-forward queue for KOSync progress PUT updates when upstream
 * is unreachable. Coalesces multiple offline updates for the same (document, auth_user)
 * so the latest progress for every book is preserved and never dropped.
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
        db.execSQL("CREATE INDEX idx_pending_doc ON $TABLE_PENDING (document, auth_user)")
    }

    override fun onUpgrade(db: SQLiteDatabase, oldVersion: Int, newVersion: Int) {
        db.execSQL("DROP TABLE IF EXISTS $TABLE_PENDING")
        onCreate(db)
    }

    @Synchronized
    override fun enqueueOrReplace(
        document: String,
        requestPath: String,
        requestBody: String,
        authUser: String?,
        authKey: String?,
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
                if (authUser != null) {
                    db.delete(
                        TABLE_PENDING,
                        "document = ? AND auth_user = ?",
                        arrayOf(normalizedDoc, authUser)
                    )
                } else {
                    db.delete(
                        TABLE_PENDING,
                        "document = ? AND auth_user IS NULL",
                        arrayOf(normalizedDoc)
                    )
                }
            }

            val values = ContentValues().apply {
                put("document", normalizedDoc)
                put("request_path", requestPath)
                put("request_body", requestBody)
                if (authUser != null) put("auth_user", authUser) else putNull("auth_user")
                if (authKey != null) put("auth_key", authKey) else putNull("auth_key")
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
    override fun findLatestForDocument(document: String, authUser: String?): QueuedUpdate? {
        val normalizedDoc = document.lowercase()
        val (selection, args) = if (authUser != null) {
            "document = ? AND (auth_user = ? OR auth_user IS NULL)" to arrayOf(normalizedDoc, authUser)
        } else {
            "document = ?" to arrayOf(normalizedDoc)
        }
        readableDatabase.query(
            TABLE_PENDING,
            COLUMNS,
            selection,
            args,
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
    override fun removeByDocument(document: String, authUser: String?): Int {
        val db = writableDatabase
        val normalizedDoc = document.lowercase()
        if (normalizedDoc.isNotBlank()) {
            if (authUser != null) {
                db.delete(
                    TABLE_PENDING,
                    "document = ? AND (auth_user = ? OR auth_user IS NULL)",
                    arrayOf(normalizedDoc, authUser)
                )
            } else {
                db.delete(TABLE_PENDING, "document = ?", arrayOf(normalizedDoc))
            }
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
            requestPath = c.getString(2),
            requestBody = c.getString(3),
            authUser = if (c.isNull(4)) null else c.getString(4),
            authKey = if (c.isNull(5)) null else c.getString(5),
            acceptHeader = if (c.isNull(6)) null else c.getString(6),
            contentType = if (c.isNull(7)) null else c.getString(7),
            percentage = if (c.isNull(8)) null else c.getDouble(8),
            createdAtMs = c.getLong(9),
            attemptCount = c.getInt(10),
            lastError = if (c.isNull(11)) null else c.getString(11)
        )
    }

    companion object {
        private const val DB_NAME = "pending_kosync_updates.db"
        private const val DB_VERSION = 1
        private const val TABLE_PENDING = "pending_updates"

        private val COLUMNS = arrayOf(
            "id",
            "document",
            "request_path",
            "request_body",
            "auth_user",
            "auth_key",
            "accept_header",
            "content_type",
            "percentage",
            "created_at_ms",
            "attempt_count",
            "last_error"
        )
    }
}
