package com.booxkosync.bridge.onyx

import android.content.ContentValues
import android.content.Context
import android.content.Intent
import android.net.Uri
import android.util.Log
import com.booxkosync.bridge.kosync.KosyncProtocol

data class OnyxBookRecord(
    val id: String?,
    val uuid: String?,
    val name: String?,
    val nativeAbsolutePath: String,
    val type: String?,
    val progress: String?,
    val readingStatus: Int,
    val lastAccess: Long?
)

sealed class OnyxQueryResult {
    data class Success(val books: List<OnyxBookRecord>) : OnyxQueryResult()
    data class Unavailable(val reason: String) : OnyxQueryResult()
}

/**
 * Direct interface to Onyx's stock Books library ContentProvider:
 * `content://com.onyx.content.database.ContentProvider/Metadata` (package `com.onyx.kreader`).
 *
 * Uses `acquireUnstableContentProviderClient` so a restart/crash of `com.onyx.kreader`
 * never terminates our foreground proxy process, and always passes an explicit
 * 8-column projection to avoid CursorWindow overflow from `extraAttributes`.
 */
class OnyxMetadataStore(private val context: Context) {

    private val resolver = context.applicationContext.contentResolver

    fun queryIndexedBooks(): OnyxQueryResult {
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
                        val path = c.getString(COL_NATIVE_ABSOLUTE_PATH)
                        if (path.isNullOrBlank()) continue
                        val lastAccess = if (c.isNull(COL_LAST_ACCESS)) null else c.getLong(COL_LAST_ACCESS)
                        val readingStatus = if (c.isNull(COL_READING_STATUS)) 0 else c.getInt(COL_READING_STATUS)
                        books.add(
                            OnyxBookRecord(
                                id = c.getString(COL_ID),
                                uuid = c.getString(COL_UUID),
                                name = c.getString(COL_NAME),
                                nativeAbsolutePath = path,
                                type = c.getString(COL_TYPE),
                                progress = c.getString(COL_PROGRESS),
                                readingStatus = readingStatus,
                                lastAccess = lastAccess
                            )
                        )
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

    fun queryBookByPath(nativeAbsolutePath: String): OnyxBookRecord? {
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
                    val path = c.getString(COL_NATIVE_ABSOLUTE_PATH) ?: return null
                    OnyxBookRecord(
                        id = c.getString(COL_ID),
                        uuid = c.getString(COL_UUID),
                        name = c.getString(COL_NAME),
                        nativeAbsolutePath = path,
                        type = c.getString(COL_TYPE),
                        progress = c.getString(COL_PROGRESS),
                        readingStatus = if (c.isNull(COL_READING_STATUS)) 0 else c.getInt(COL_READING_STATUS),
                        lastAccess = if (c.isNull(COL_LAST_ACCESS)) null else c.getLong(COL_LAST_ACCESS)
                    )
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
    fun updateBookProgress(
        nativeAbsolutePath: String,
        mapping: KosyncProtocol.OnyxProgressMapping
    ): Int {
        return try {
            val client = resolver.acquireUnstableContentProviderClient(METADATA_URI)
                ?: return -1

            val updatedRows = client.use { provider ->
                val values = ContentValues().apply {
                    put("progress", mapping.progressText)
                    put("readingStatus", mapping.readingStatus)
                    put("lastAccess", mapping.lastAccessMs)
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
            }
            updatedRows
        } catch (e: Exception) {
            Log.e(TAG, "Error updating Onyx Metadata for $nativeAbsolutePath", e)
            -1
        }
    }

    companion object {
        private const val TAG = "OnyxMetadataStore"

        val METADATA_URI: Uri = Uri.parse(
            "content://com.onyx.content.database.ContentProvider/Metadata"
        )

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
