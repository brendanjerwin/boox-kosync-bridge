package com.booxkosync.bridge.onyx

import android.Manifest
import android.content.ContentValues
import android.content.Context
import android.content.pm.PackageManager
import android.database.sqlite.SQLiteDatabase
import android.database.sqlite.SQLiteOpenHelper
import android.os.Build
import android.os.Environment
import android.util.Log
import androidx.core.content.ContextCompat
import com.booxkosync.bridge.hash.PartialMd5Hasher
import com.booxkosync.bridge.kosync.KosyncProtocol
import java.io.File
import kotlin.math.abs

sealed class OnyxWriteResult {
    data class Updated(
        val bookTitle: String,
        val path: String,
        val progressText: String,
        val readingStatus: Int
    ) : OnyxWriteResult()

    data class Unchanged(val bookTitle: String, val path: String) : OnyxWriteResult()
    data class SkippedLocalNewer(val bookTitle: String, val path: String) : OnyxWriteResult()
    data class NotFoundInOnyx(val documentHash: String) : OnyxWriteResult()
    data class PermissionMissing(val reason: String) : OnyxWriteResult()
    data class ProviderUnavailable(val reason: String) : OnyxWriteResult()
    data class Ignored(val reason: String) : OnyxWriteResult()
}

interface OnyxLibrarySink {
    fun applyProgress(
        payload: KosyncProtocol.ProgressPayload,
        protectNewerLocal: Boolean = false
    ): OnyxWriteResult
}

data class CachedBookHash(
    val path: String,
    val fileSize: Long,
    val lastModified: Long,
    val binaryMd5: String?,
    val filenameMd5: String
)

/**
 * Local SQLite cache mapping Onyx-indexed book file paths to their KOReader
 * partial-MD5 and filename-MD5 hashes. Invalidates automatically when file size
 * or last-modified timestamp changes.
 */
class BookHashCacheDb(context: Context) : SQLiteOpenHelper(
    context.applicationContext,
    DB_NAME,
    null,
    DB_VERSION
) {
    override fun onCreate(db: SQLiteDatabase) {
        db.execSQL(
            """
            CREATE TABLE $TABLE_HASHES (
                path TEXT PRIMARY KEY,
                file_size INTEGER NOT NULL,
                last_modified INTEGER NOT NULL,
                binary_md5 TEXT,
                filename_md5 TEXT NOT NULL
            )
            """.trimIndent()
        )
        db.execSQL("CREATE INDEX idx_binary_md5 ON $TABLE_HASHES (binary_md5)")
        db.execSQL("CREATE INDEX idx_filename_md5 ON $TABLE_HASHES (filename_md5)")
    }

    override fun onUpgrade(db: SQLiteDatabase, oldVersion: Int, newVersion: Int) {
        db.execSQL("DROP TABLE IF EXISTS $TABLE_HASHES")
        onCreate(db)
    }

    @Synchronized
    fun findPathByHash(documentHash: String): CachedBookHash? {
        val normalized = documentHash.lowercase()
        val db = readableDatabase

        // Prefer binary partial-MD5 match over filename-MD5 fallback.
        querySingle(db, "binary_md5 = ?", arrayOf(normalized))?.let { return it }
        return querySingle(db, "filename_md5 = ?", arrayOf(normalized))
    }

    @Synchronized
    fun getByPath(path: String): CachedBookHash? {
        return querySingle(readableDatabase, "path = ?", arrayOf(path))
    }

    @Synchronized
    fun upsert(entry: CachedBookHash) {
        val values = ContentValues().apply {
            put("path", entry.path)
            put("file_size", entry.fileSize)
            put("last_modified", entry.lastModified)
            if (entry.binaryMd5 != null) put("binary_md5", entry.binaryMd5) else putNull("binary_md5")
            put("filename_md5", entry.filenameMd5)
        }
        writableDatabase.insertWithOnConflict(
            TABLE_HASHES,
            null,
            values,
            SQLiteDatabase.CONFLICT_REPLACE
        )
    }

    @Synchronized
    fun deleteByPath(path: String) {
        writableDatabase.delete(TABLE_HASHES, "path = ?", arrayOf(path))
    }

    private fun querySingle(
        db: SQLiteDatabase,
        selection: String,
        selectionArgs: Array<String>
    ): CachedBookHash? {
        db.query(
            TABLE_HASHES,
            arrayOf("path", "file_size", "last_modified", "binary_md5", "filename_md5"),
            selection,
            selectionArgs,
            null,
            null,
            null,
            "1"
        ).use { cursor ->
            if (!cursor.moveToFirst()) return null
            return CachedBookHash(
                path = cursor.getString(0),
                fileSize = cursor.getLong(1),
                lastModified = cursor.getLong(2),
                binaryMd5 = if (cursor.isNull(3)) null else cursor.getString(3),
                filenameMd5 = cursor.getString(4)
            )
        }
    }

    companion object {
        private const val DB_NAME = "book_hash_cache.db"
        private const val DB_VERSION = 1
        private const val TABLE_HASHES = "book_hash_cache"
    }
}

/**
 * Matches an incoming KOSync document hash to an Onyx-indexed book file and updates
 * its reading progress in the stock Boox library database.
 */
class OnyxBookSyncWriter(
    private val context: Context,
    private val metadataStore: OnyxMetadataStore,
    private val hashCache: BookHashCacheDb
) : OnyxLibrarySink {

    @Synchronized
    override fun applyProgress(
        payload: KosyncProtocol.ProgressPayload,
        protectNewerLocal: Boolean
    ): OnyxWriteResult {
        val mapping = KosyncProtocol.mapPercentageToOnyx(
            percentage = payload.percentage,
            timestampSeconds = payload.timestampSeconds
        ) ?: return OnyxWriteResult.Ignored("No positive percentage in payload")

        val docHash = payload.document.lowercase()

        // 1. Fast path: resolve from local SQLite hash cache and validate file hasn't changed.
        val cachedHit = hashCache.findPathByHash(docHash)
        if (cachedHit != null) {
            val file = File(cachedHit.path)
            if (file.exists() && file.isFile) {
                val validated = refreshEntryIfStale(file, cachedHit)
                if (validated.binaryMd5 == docHash || validated.filenameMd5 == docHash) {
                    val existing = metadataStore.queryBookByPath(validated.path)
                    if (existing != null) {
                        return writeIfNeeded(existing, mapping, payload, protectNewerLocal)
                    }
                }
            } else {
                hashCache.deleteByPath(cachedHit.path)
            }
        }

        // 2. Cache miss: query Onyx Metadata and hash any uncached/modified indexed files.
        val queryResult = metadataStore.queryIndexedBooks()
        val books = when (queryResult) {
            is OnyxQueryResult.Unavailable -> return OnyxWriteResult.ProviderUnavailable(queryResult.reason)
            is OnyxQueryResult.Success -> queryResult.books
        }

        val hasStorageAccess = hasAllFilesAccess(context)
        var matchedBook: OnyxBookRecord? = null
        var filenameFallbackBook: OnyxBookRecord? = null
        var readErrors = 0

        for (book in books) {
            val file = File(book.nativeAbsolutePath)
            if (!file.exists() || !file.isFile) {
                continue
            }

            val filenameHash = PartialMd5Hasher.computeFilenameMd5(book.nativeAbsolutePath)
            val existingCache = hashCache.getByPath(book.nativeAbsolutePath)
            val fileSize = file.length()
            val lastMod = file.lastModified()

            val binaryHash: String? = if (
                existingCache != null &&
                existingCache.fileSize == fileSize &&
                existingCache.lastModified == lastMod &&
                existingCache.binaryMd5 != null
            ) {
                existingCache.binaryMd5
            } else if (hasStorageAccess) {
                try {
                    PartialMd5Hasher.computePartialMd5(file)
                } catch (e: Exception) {
                    readErrors++
                    Log.w(TAG, "Cannot hash ${book.nativeAbsolutePath}: ${e.message}")
                    null
                }
            } else {
                null
            }

            if (binaryHash != null || existingCache == null) {
                hashCache.upsert(
                    CachedBookHash(
                        path = book.nativeAbsolutePath,
                        fileSize = fileSize,
                        lastModified = lastMod,
                        binaryMd5 = binaryHash,
                        filenameMd5 = filenameHash
                    )
                )
            }

            if (binaryHash == docHash) {
                matchedBook = book
                break
            }
            if (filenameHash == docHash && filenameFallbackBook == null) {
                filenameFallbackBook = book
            }
        }

        val target = matchedBook ?: filenameFallbackBook
        if (target == null) {
            if (!hasStorageAccess) {
                return OnyxWriteResult.PermissionMissing(
                    "All Files Access permission required to match book partial-MD5 hash"
                )
            }
            if (readErrors > 0) {
                return OnyxWriteResult.PermissionMissing(
                    "Unable to read $readErrors indexed book file(s) — check All Files Access permission"
                )
            }
            return OnyxWriteResult.NotFoundInOnyx(docHash)
        }

        return writeIfNeeded(target, mapping, payload, protectNewerLocal)
    }

    private fun refreshEntryIfStale(file: File, cached: CachedBookHash): CachedBookHash {
        val currentSize = file.length()
        val currentMod = file.lastModified()
        if (currentSize == cached.fileSize && currentMod == cached.lastModified && cached.binaryMd5 != null) {
            return cached
        }
        val binaryMd5 = if (hasAllFilesAccess(context)) {
            try {
                PartialMd5Hasher.computePartialMd5(file)
            } catch (_: Exception) {
                null
            }
        } else {
            null
        }
        val updated = CachedBookHash(
            path = cached.path,
            fileSize = currentSize,
            lastModified = currentMod,
            binaryMd5 = binaryMd5,
            filenameMd5 = PartialMd5Hasher.computeFilenameMd5(cached.path)
        )
        hashCache.upsert(updated)
        return updated
    }

    private fun writeIfNeeded(
        book: OnyxBookRecord,
        mapping: KosyncProtocol.OnyxProgressMapping,
        payload: KosyncProtocol.ProgressPayload,
        protectNewerLocal: Boolean
    ): OnyxWriteResult {
        val title = book.name?.takeIf { it.isNotBlank() } ?: File(book.nativeAbsolutePath).name

        if (protectNewerLocal &&
            book.lastAccess != null &&
            payload.timestampSeconds != null &&
            book.lastAccess > payload.timestampSeconds * 1000L
        ) {
            return OnyxWriteResult.SkippedLocalNewer(title, book.nativeAbsolutePath)
        }

        val sameStatus = book.readingStatus == mapping.readingStatus
        val sameProgress = book.progress == mapping.progressText
        val sameTimestamp = book.lastAccess != null && abs(book.lastAccess - mapping.lastAccessMs) <= 1_000L
        if (sameStatus && sameProgress && sameTimestamp) {
            return OnyxWriteResult.Unchanged(title, book.nativeAbsolutePath)
        }

        val rows = metadataStore.updateBookProgress(book.nativeAbsolutePath, mapping)
        return if (rows > 0) {
            OnyxWriteResult.Updated(
                bookTitle = title,
                path = book.nativeAbsolutePath,
                progressText = mapping.progressText,
                readingStatus = mapping.readingStatus
            )
        } else if (rows == 0) {
            OnyxWriteResult.NotFoundInOnyx(payload.document)
        } else {
            OnyxWriteResult.ProviderUnavailable("Failed updating Onyx Metadata row for $title")
        }
    }

    companion object {
        private const val TAG = "OnyxBookSyncWriter"

        fun hasAllFilesAccess(context: Context): Boolean {
            return if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.R) {
                Environment.isExternalStorageManager()
            } else {
                ContextCompat.checkSelfPermission(
                    context,
                    Manifest.permission.READ_EXTERNAL_STORAGE
                ) == PackageManager.PERMISSION_GRANTED
            }
        }
    }
}
