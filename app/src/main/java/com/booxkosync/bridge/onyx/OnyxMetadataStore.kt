package com.booxkosync.bridge.onyx

import android.content.ContentValues
import android.content.Context
import android.content.Intent
import android.database.Cursor
import android.net.Uri
import android.util.Log
import androidx.core.net.toUri
import com.booxkosync.bridge.domain.EpochMillis
import com.booxkosync.bridge.domain.OnyxReadingStatus
import com.booxkosync.bridge.kosync.KosyncProtocol

data class OnyxBookRecord(
    val id: String?,
    val uuid: String?,
    val name: String?,
    val nativeAbsolutePath: String,
    val type: String?,
    val progress: String?,
    val readingStatus: OnyxReadingStatus?,
    val lastAccess: EpochMillis?
)

sealed class OnyxQueryResult {
    data class Success(val books: List<OnyxBookRecord>) : OnyxQueryResult()
    data class Unavailable(val reason: String) : OnyxQueryResult()
}

sealed class OnyxUpdateOutcome {
    data class Updated(val rows: Int) : OnyxUpdateOutcome()
    data object NotFound : OnyxUpdateOutcome()
    data class Failed(val reason: String) : OnyxUpdateOutcome()
}

interface OnyxMetadataRepository {
    fun queryIndexedBooks(): OnyxQueryResult
    fun queryBookByPath(nativeAbsolutePath: String): OnyxBookRecord?
    fun updateBookProgress(
        nativeAbsolutePath: String,
        mapping: KosyncProtocol.OnyxProgressMapping
    ): OnyxUpdateOutcome
}

/**
 * Direct interface to Onyx's stock Books library ContentProvider:
 * `content://com.onyx.content.database.ContentProvider/Metadata` (package `com.onyx.kreader`).
 *
 * Uses `acquireUnstableContentProviderClient` so a restart/crash of `com.onyx.kreader`
 * never terminates our foreground proxy process, and always passes an explicit
 * 8-column projection to avoid CursorWindow overflow from `extraAttributes`.
 */
class OnyxMetadataStore(private val context: Context) : OnyxMetadataRepository {

    private val resolver = context.applicationContext.contentResolver

    override fun queryIndexedBooks(): OnyxQueryResult {
        return try {
            val client = resolver.acquireUnstableContentProviderClient(METADATA_URI)
                ?: return OnyxQueryResult.Unavailable(
                    "Onyx Metadata ContentProvider unavailable (not an Onyx device or com.onyx.kreader missing)"
                )

            client.use { provider ->
                val cursor = provider.query(METADATA_URI, PROJECTION, null, null, null)
                    ?: return OnyxQueryResult.Unavailable("Onyx Metadata query returned null cursor")

                cursor.use { c ->
                    val books = ArrayList<OnyxBookRecord>(c.count)
                    while (c.moveToNext()) {
                        c.toOnyxBookRecord()?.let { books.add(it) }
                    }
                    OnyxQueryResult.Success(books)
                }
            }
        } catch (e: SecurityException) {
            Log.w(TAG, "SecurityException querying Onyx Metadata", e)
            OnyxQueryResult.Unavailable("Permission denied accessing Onyx provider: ${e.message}")
        } catch (e: Exception) {
            Log.w(TAG, "Error querying Onyx Metadata", e)
            OnyxQueryResult.Unavailable("Failed querying Onyx provider: ${e.message}")
        }
    }

    override fun queryBookByPath(nativeAbsolutePath: String): OnyxBookRecord? {
        return try {
            val client = resolver.acquireUnstableContentProviderClient(METADATA_URI) ?: return null
            client.use { provider ->
                val cursor = provider.query(
                    METADATA_URI,
                    PROJECTION,
                    "nativeAbsolutePath = ?",
                    arrayOf(nativeAbsolutePath),
                    null
                ) ?: return null
                cursor.use { c ->
                    if (!c.moveToFirst()) return null
                    c.toOnyxBookRecord()
                }
            }
        } catch (e: Exception) {
            Log.w(TAG, "Error querying book by path $nativeAbsolutePath", e)
            null
        }
    }

    /**
     * Updates reading progress, status, and lastAccess for an Onyx-indexed book matched by
     * exact `nativeAbsolutePath`. Emits `com.onyx.statisticswidget.action.UPDATE` when >= 1 row changes.
     */
    override fun updateBookProgress(
        nativeAbsolutePath: String,
        mapping: KosyncProtocol.OnyxProgressMapping
    ): OnyxUpdateOutcome {
        return try {
            val client = resolver.acquireUnstableContentProviderClient(METADATA_URI)
                ?: return OnyxUpdateOutcome.Failed("Onyx Metadata ContentProvider unavailable")

            val updatedRows = client.use { provider ->
                val values = ContentValues().apply {
                    put("progress", mapping.progressText)
                    put("readingStatus", mapping.readingStatus.code)
                    mapping.lastAccess?.let { put("lastAccess", it.value) }
                }
                provider.update(
                    METADATA_URI,
                    values,
                    "nativeAbsolutePath = ?",
                    arrayOf(nativeAbsolutePath)
                )
            }

            if (updatedRows > 0) {
                context.applicationContext.sendBroadcast(Intent(ACTION_UPDATE_WIDGET))
                OnyxUpdateOutcome.Updated(updatedRows)
            } else {
                OnyxUpdateOutcome.NotFound
            }
        } catch (e: Exception) {
            Log.e(TAG, "Error updating Onyx Metadata for $nativeAbsolutePath", e)
            OnyxUpdateOutcome.Failed("Failed updating Onyx Metadata: ${e.message ?: e.javaClass.simpleName}")
        }
    }

    private fun Cursor.toOnyxBookRecord(): OnyxBookRecord? {
        val path = getString(COL_NATIVE_ABSOLUTE_PATH)
        if (path.isNullOrBlank()) return null
        val lastAccess = if (isNull(COL_LAST_ACCESS)) null else EpochMillis(getLong(COL_LAST_ACCESS))
        val readingStatus = if (isNull(COL_READING_STATUS)) {
            null
        } else {
            OnyxReadingStatus.fromCode(getInt(COL_READING_STATUS))
        }
        return OnyxBookRecord(
            id = getString(COL_ID),
            uuid = getString(COL_UUID),
            name = getString(COL_NAME),
            nativeAbsolutePath = path,
            type = getString(COL_TYPE),
            progress = getString(COL_PROGRESS),
            readingStatus = readingStatus,
            lastAccess = lastAccess
        )
    }

    companion object {
        private const val TAG = "OnyxMetadataStore"

        val METADATA_URI: Uri = "content://com.onyx.content.database.ContentProvider/Metadata".toUri()

        const val ACTION_UPDATE_WIDGET = "com.onyx.statisticswidget.action.UPDATE"

        // Explicit 8-column projection (omits extraAttributes to prevent 2 MiB CursorWindow overflow)
        val PROJECTION = arrayOf(
            "id",
            "uuid",
            "name",
            "nativeAbsolutePath",
            "type",
            "progress",
            "readingStatus",
            "lastAccess"
        )

        private const val COL_ID = 0
        private const val COL_UUID = 1
        private const val COL_NAME = 2
        private const val COL_NATIVE_ABSOLUTE_PATH = 3
        private const val COL_TYPE = 4
        private const val COL_PROGRESS = 5
        private const val COL_READING_STATUS = 6
        private const val COL_LAST_ACCESS = 7
    }
}
