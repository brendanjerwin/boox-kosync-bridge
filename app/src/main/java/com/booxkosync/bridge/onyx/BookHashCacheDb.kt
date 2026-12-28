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
import com.booxkosync.bridge.domain.BookHash
import com.booxkosync.bridge.domain.EpochMillis
import com.booxkosync.bridge.domain.EpochSeconds
import com.booxkosync.bridge.domain.OnyxReadingStatus
import com.booxkosync.bridge.domain.OnyxSyncDecision
import com.booxkosync.bridge.domain.ProgressConflictResolver
import com.booxkosync.bridge.hash.PartialMd5Hasher
import com.booxkosync.bridge.kosync.KosyncProtocol
import java.io.File

sealed class OnyxWriteResult {
    data class Updated(
        val bookTitle: String,
        val path: String,
        val progressText: String,
        val readingStatus: OnyxReadingStatus
    ) : OnyxWriteResult()

    data class Unchanged(val bookTitle: String, val path: String) : OnyxWriteResult()
    data class SkippedLocalNewer(val bookTitle: String, val path: String) : OnyxWriteResult()
    data class NotFoundInOnyx(val documentHash: BookHash) : OnyxWriteResult()
    data class PermissionMissing(val reason: String) : OnyxWriteResult()
    data class ProviderUnavailable(val reason: String) : OnyxWriteResult()
    data class Ignored(val reason: String) : OnyxWriteResult()
}

interface OnyxLibrarySink {
    fun applyProgress(
        payload: KosyncProtocol.ProgressPayload,
        lastSyncedTimestamp: EpochSeconds?
    ): OnyxWriteResult
}

data class CachedBookHash(
    val path: String,
    val fileSize: Long,
    val lastModified: Long,
    val binaryMd5: BookHash?,
    val filenameMd5: BookHash
)

interface BookHashCache {
    fun findPathByHash(documentHash: BookHash): CachedBookHash?
    fun getByPath(path: String): CachedBookHash?
    fun upsert(entry: CachedBookHash)
    fun deleteByPath(path: String)
}

/**
 * Local SQLite cache mapping Onyx-indexed book file paths to their KOReader
 * partial-MD5 and filename-MD5 hashes. Invalidates automatically when file size
 * or last-modified timestamp changes.
 */
class BookHashCacheDb internal constructor(
    context: Context,
    dbName: String = DB_NAME
) : SQLiteOpenHelper(
    context.applicationContext,
    dbName,
    null,
    DB_VERSION
), BookHashCache {

    override fun onConfigure(db: SQLiteDatabase) {
        super.onConfigure(db)
        db.enableWriteAheadLogging()
    }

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
    override fun findPathByHash(documentHash: BookHash): CachedBookHash? {
        val db = readableDatabase
        // Prefer binary partial-MD5 match over filename-MD5 fallback.
        querySingle(db, "binary_md5 = ?", arrayOf(documentHash.value))?.let { return it }
        return querySingle(db, "filename_md5 = ?", arrayOf(documentHash.value))
    }

    @Synchronized
    override fun getByPath(path: String): CachedBookHash? {
        return querySingle(readableDatabase, "path = ?", arrayOf(path))
    }

    @Synchronized
    override fun upsert(entry: CachedBookHash) {
        val values = ContentValues().apply {
            put("path", entry.path)
            put("file_size", entry.fileSize)
            put("last_modified", entry.lastModified)
            if (entry.binaryMd5 != null) put("binary_md5", entry.binaryMd5.value) else putNull("binary_md5")
            put("filename_md5", entry.filenameMd5.value)
        }
        writableDatabase.insertWithOnConflict(
            TABLE_HASHES,
            null,
            values,
            SQLiteDatabase.CONFLICT_REPLACE
        )
    }

    @Synchronized
    override fun deleteByPath(path: String) {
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
            val filenameHash = BookHash.parse(cursor.getString(4)) ?: return null
            val binaryHash = if (cursor.isNull(3)) null else BookHash.parse(cursor.getString(3))
            return CachedBookHash(
                path = cursor.getString(0),
                fileSize = cursor.getLong(1),
                lastModified = cursor.getLong(2),
                binaryMd5 = binaryHash,
                filenameMd5 = filenameHash
            )
        }
    }

    companion object {
        const val DB_NAME = "book_hash_cache.db"
        private const val DB_VERSION = 1
        private const val TABLE_HASHES = "book_hash_cache"

        @Volatile
        private var instance: BookHashCacheDb? = null

        fun getInstance(context: Context): BookHashCacheDb {
            return instance ?: synchronized(this) {
                instance ?: BookHashCacheDb(context.applicationContext).also { instance = it }
            }
        }
    }
}

/**
 * Matches an incoming KOSync document hash to an Onyx-indexed book file and updates
 * its reading progress in the stock Boox library database.
 */
class OnyxBookSyncWriter(
    private val metadataStore: OnyxMetadataRepository,
    private val hashCache: BookHashCache,
    private val hasStorageAccess: () -> Boolean,
    private val clock: () -> EpochMillis = { EpochMillis.now() },
    private val logWarning: (String) -> Unit = { msg -> runCatching { Log.w(TAG, msg) } }
) : OnyxLibrarySink {

    constructor(
        context: Context,
        metadataStore: OnyxMetadataStore,
        hashCache: BookHashCacheDb
    ) : this(
        metadataStore = metadataStore,
        hashCache = hashCache,
        hasStorageAccess = { hasAllFilesAccess(context) }
    )

    private val unindexedMisses = LinkedHashMap<BookHash, EpochMillis>()

    @Synchronized
    override fun applyProgress(
        payload: KosyncProtocol.ProgressPayload,
        lastSyncedTimestamp: EpochSeconds?
    ): OnyxWriteResult {
        val now = clock()
        // Strictly delegate freshness and timestamp presence checks to the pure
        // domain resolver (comparing KOSync timestamps ONLY — never Boox file-open
        // `lastAccess` and never fabricating `now` when a record lacks a timestamp).
        val snapshot = payload.toSnapshot(rawBody = "")
        when (val syncDecision = ProgressConflictResolver.resolveOnyxUpdate(snapshot, lastSyncedTimestamp)) {
            is OnyxSyncDecision.MissingTimestamp ->
                return OnyxWriteResult.Ignored(syncDecision.detail)
            is OnyxSyncDecision.SkipOlderThanSynced ->
                return OnyxWriteResult.SkippedLocalNewer(
                    bookTitle = payload.document.shortLabel(),
                    path = ""
                )
            is OnyxSyncDecision.Apply -> Unit
        }

        val effectiveLastAccess = requireNotNull(payload.timestamp).toMillis()
        val mapping = KosyncProtocol.mapPercentageToOnyx(
            percentage = payload.percentage,
            lastAccess = effectiveLastAccess
        ) ?: return OnyxWriteResult.Ignored("No positive percentage in payload")

        val docHash = payload.document

        // 1. Fast path: resolve from local SQLite hash cache and validate file hasn't changed.
        val cachedHit = hashCache.findPathByHash(docHash)
        if (cachedHit != null) {
            val file = File(cachedHit.path)
            if (file.exists() && file.isFile) {
                val validated = refreshEntryIfStale(file, cachedHit)
                if (validated.binaryMd5 == docHash || validated.filenameMd5 == docHash) {
                    val existing = metadataStore.queryBookByPath(validated.path)
                    if (existing != null) {
                        unindexedMisses.remove(docHash)
                        return writeIfNeeded(existing, mapping, payload)
                    }
                }
            } else {
                hashCache.deleteByPath(cachedHit.path)
            }
        }

        // 1b. Negative-lookup fast path: avoid re-scanning the entire Onyx library on every
        //     page turn for a book that Onyx has not indexed. Re-checks automatically after
        //     UNINDEXED_RECHECK_INTERVAL_MS (e.g. after user runs Onyx Library -> Rescan).
        val lastMissAt = unindexedMisses[docHash]
        if (lastMissAt != null && now.isWithin(lastMissAt, UNINDEXED_RECHECK_INTERVAL_MS)) {
            return OnyxWriteResult.NotFoundInOnyx(docHash)
        }

        // 2. Cache miss: query Onyx Metadata and hash any uncached/modified indexed files.
        val queryResult = metadataStore.queryIndexedBooks()
        val books = when (queryResult) {
            is OnyxQueryResult.Unavailable -> return OnyxWriteResult.ProviderUnavailable(queryResult.reason)
            is OnyxQueryResult.Success -> queryResult.books
        }

        val storageGranted = hasStorageAccess()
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

            val binaryHash: BookHash? = if (
                existingCache != null &&
                existingCache.fileSize == fileSize &&
                existingCache.lastModified == lastMod &&
                existingCache.binaryMd5 != null
            ) {
                existingCache.binaryMd5
            } else if (storageGranted) {
                try {
                    PartialMd5Hasher.computePartialMd5(file)
                } catch (e: Exception) {
                    readErrors++
                    logWarning("Cannot hash ${book.nativeAbsolutePath}: ${e.message}")
                    null
                }
            } else {
                null
            }

            val cacheEntryMatches = existingCache != null &&
                existingCache.fileSize == fileSize &&
                existingCache.lastModified == lastMod &&
                existingCache.binaryMd5 == binaryHash &&
                existingCache.filenameMd5 == filenameHash
            if (!cacheEntryMatches && (binaryHash != null || existingCache == null)) {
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
            if (!storageGranted) {
                return OnyxWriteResult.PermissionMissing(
                    "All Files Access permission required to match book partial-MD5 hash"
                )
            }
            if (readErrors > 0) {
                return OnyxWriteResult.PermissionMissing(
                    "Unable to read $readErrors indexed book file(s) — check All Files Access permission"
                )
            }
            recordUnindexedMiss(docHash, now)
            return OnyxWriteResult.NotFoundInOnyx(docHash)
        }

        unindexedMisses.remove(docHash)
        return writeIfNeeded(target, mapping, payload)
    }

    private fun recordUnindexedMiss(docHash: BookHash, now: EpochMillis) {
        unindexedMisses.remove(docHash)
        unindexedMisses[docHash] = now
        if (unindexedMisses.size > MAX_NEGATIVE_CACHE_ENTRIES) {
            val eldest = unindexedMisses.entries.iterator().next().key
            unindexedMisses.remove(eldest)
        }
    }

    private fun refreshEntryIfStale(file: File, cached: CachedBookHash): CachedBookHash {
        val currentSize = file.length()
        val currentMod = file.lastModified()
        val statUnchanged = currentSize == cached.fileSize && currentMod == cached.lastModified
        val storageGranted = hasStorageAccess()

        // If stat is unchanged and we either already have a binary hash or cannot
        // read files right now, preserve the cached entry instead of clobbering it.
        if (statUnchanged && (cached.binaryMd5 != null || !storageGranted)) {
            return cached
        }

        val binaryMd5 = if (storageGranted) {
            try {
                PartialMd5Hasher.computePartialMd5(file)
            } catch (_: Exception) {
                if (statUnchanged) cached.binaryMd5 else null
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
        payload: KosyncProtocol.ProgressPayload
    ): OnyxWriteResult {
        val title = book.name?.takeIf { it.isNotBlank() } ?: File(book.nativeAbsolutePath).name

        val sameStatus = book.readingStatus == mapping.readingStatus
        val sameProgress = book.progress == mapping.progressText
        val sameTimestamp = mapping.lastAccess == null || (
            book.lastAccess != null &&
                book.lastAccess.isWithin(mapping.lastAccess, TIMESTAMP_DEDUPE_TOLERANCE_MS)
            )
        if (sameStatus && sameProgress && sameTimestamp) {
            return OnyxWriteResult.Unchanged(title, book.nativeAbsolutePath)
        }

        return when (val outcome = metadataStore.updateBookProgress(book.nativeAbsolutePath, mapping)) {
            is OnyxUpdateOutcome.Updated -> OnyxWriteResult.Updated(
                bookTitle = title,
                path = book.nativeAbsolutePath,
                progressText = mapping.progressText,
                readingStatus = mapping.readingStatus
            )
            is OnyxUpdateOutcome.NotFound -> OnyxWriteResult.NotFoundInOnyx(payload.document)
            is OnyxUpdateOutcome.Failed -> OnyxWriteResult.ProviderUnavailable(outcome.reason)
        }
    }

    companion object {
        private const val TAG = "OnyxBookSyncWriter"
        internal const val TIMESTAMP_DEDUPE_TOLERANCE_MS = 10 * 60 * 1_000L
        internal const val UNINDEXED_RECHECK_INTERVAL_MS = 5 * 60 * 1_000L
        private const val MAX_NEGATIVE_CACHE_ENTRIES = 64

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
