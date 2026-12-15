package com.booxkosync.bridge.onyx

import com.booxkosync.bridge.domain.BookHash
import com.booxkosync.bridge.domain.EpochMillis
import com.booxkosync.bridge.domain.EpochSeconds
import com.booxkosync.bridge.domain.OnyxReadingStatus
import com.booxkosync.bridge.domain.ProgressFraction
import com.booxkosync.bridge.hash.PartialMd5Hasher
import com.booxkosync.bridge.kosync.KosyncProtocol
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.io.File

class InMemoryBookHashCache : BookHashCache {
    private val byPath = linkedMapOf<String, CachedBookHash>()

    override fun findPathByHash(documentHash: BookHash): CachedBookHash? {
        byPath.values.firstOrNull { it.binaryMd5 == documentHash }?.let { return it }
        return byPath.values.firstOrNull { it.filenameMd5 == documentHash }
    }

    override fun getByPath(path: String): CachedBookHash? = byPath[path]

    override fun upsert(entry: CachedBookHash) {
        byPath[entry.path] = entry
    }

    override fun deleteByPath(path: String) {
        byPath.remove(path)
    }
}

class FakeOnyxMetadataRepository : OnyxMetadataRepository {
    val books = linkedMapOf<String, OnyxBookRecord>()
    var queryUnavailableReason: String? = null
    var updateOutcomeOverride: OnyxUpdateOutcome? = null
    val recordedUpdates = mutableListOf<Pair<String, KosyncProtocol.OnyxProgressMapping>>()

    override fun queryIndexedBooks(): OnyxQueryResult {
        queryUnavailableReason?.let { return OnyxQueryResult.Unavailable(it) }
        return OnyxQueryResult.Success(books.values.toList())
    }

    override fun queryBookByPath(nativeAbsolutePath: String): OnyxBookRecord? = books[nativeAbsolutePath]

    override fun updateBookProgress(
        nativeAbsolutePath: String,
        mapping: KosyncProtocol.OnyxProgressMapping
    ): OnyxUpdateOutcome {
        recordedUpdates.add(nativeAbsolutePath to mapping)
        updateOutcomeOverride?.let { return it }
        val existing = books[nativeAbsolutePath] ?: return OnyxUpdateOutcome.NotFound
        books[nativeAbsolutePath] = existing.copy(
            progress = mapping.progressText,
            readingStatus = mapping.readingStatus,
            lastAccess = mapping.lastAccess ?: existing.lastAccess
        )
        return OnyxUpdateOutcome.Updated(1)
    }
}

class OnyxBookSyncWriterTest {

    @get:Rule
    val tempFolder = TemporaryFolder()

    private fun pct(v: Double): ProgressFraction = requireNotNull(ProgressFraction.of(v))

    private fun bookRecord(
        file: File,
        name: String? = "Dune",
        progress: String? = null,
        status: OnyxReadingStatus? = OnyxReadingStatus.UNOPENED,
        lastAccess: EpochMillis? = null
    ) = OnyxBookRecord(
        id = "1",
        uuid = "u1",
        name = name,
        nativeAbsolutePath = file.absolutePath,
        type = "epub",
        progress = progress,
        readingStatus = status,
        lastAccess = lastAccess
    )

    private fun payload(
        doc: BookHash,
        percentage: ProgressFraction?,
        ts: EpochSeconds? = EpochSeconds.ofPositive(1700000000L)
    ) = KosyncProtocol.ProgressPayload(
        document = doc,
        progress = "/body/p[1]",
        percentage = percentage,
        device = "BOOX",
        deviceId = null,
        timestamp = ts
    )

    @Test
    fun cacheMissScansOnyxBooksHashesFileCachesResultAndUpdatesProgress() {
        val file = tempFolder.newFile("Dune.epub").apply { writeBytes("book content 12345".toByteArray()) }
        val docHash = PartialMd5Hasher.computePartialMd5(file)
        val repo = FakeOnyxMetadataRepository().apply { books[file.absolutePath] = bookRecord(file) }
        val cache = InMemoryBookHashCache()
        val writer = OnyxBookSyncWriter(repo, cache, hasStorageAccess = { true }, clock = { EpochMillis(5000L) })

        val result = writer.applyProgress(payload(docHash, pct(0.895)), protectNewerLocal = false)
        assertTrue(result is OnyxWriteResult.Updated)
        val updated = result as OnyxWriteResult.Updated
        assertEquals("Dune", updated.bookTitle)
        assertEquals("89/100", updated.progressText)
        assertEquals(OnyxReadingStatus.READING, updated.readingStatus)
        assertNotNull(cache.getByPath(file.absolutePath))
        assertEquals(docHash, cache.getByPath(file.absolutePath)!!.binaryMd5)

        // Second identical sync hits cache fast-path and returns Unchanged (within 1000ms tolerance)
        repo.queryUnavailableReason = "should not scan full library on cache hit"
        val unchanged = writer.applyProgress(payload(docHash, pct(0.895)), protectNewerLocal = false)
        assertTrue(unchanged is OnyxWriteResult.Unchanged)
    }

    @Test
    fun transientPermissionLossPreservesValidCachedBinaryMd5InsteadOfClobbering() {
        val file = tempFolder.newFile("Foundation.epub").apply { writeBytes("foundation bytes".toByteArray()) }
        val docHash = PartialMd5Hasher.computePartialMd5(file)
        val repo = FakeOnyxMetadataRepository().apply { books[file.absolutePath] = bookRecord(file, name = null) }
        val cache = InMemoryBookHashCache()
        var granted = true
        val writer = OnyxBookSyncWriter(repo, cache, hasStorageAccess = { granted }, clock = { EpochMillis(5000L) })

        assertTrue(writer.applyProgress(payload(docHash, pct(0.20)), protectNewerLocal = false) is OnyxWriteResult.Updated)
        assertEquals(docHash, cache.getByPath(file.absolutePath)!!.binaryMd5)

        // Storage permission temporarily revoked -> cached binaryMd5 must NOT be overwritten with null
        granted = false
        val second = writer.applyProgress(payload(docHash, pct(0.50)), protectNewerLocal = false)
        assertTrue(second is OnyxWriteResult.Updated)
        assertEquals("Foundation.epub", (second as OnyxWriteResult.Updated).bookTitle)
        assertEquals(docHash, cache.getByPath(file.absolutePath)!!.binaryMd5)
    }

    @Test
    fun staleModifiedFileRecomputesHashAndDeletedCachedFileIsPurged() {
        val file = tempFolder.newFile("Hyperion.epub").apply { writeBytes("version 1".toByteArray()) }
        val oldHash = PartialMd5Hasher.computePartialMd5(file)
        val repo = FakeOnyxMetadataRepository().apply { books[file.absolutePath] = bookRecord(file, name = "Hyperion") }
        val cache = InMemoryBookHashCache()
        val writer = OnyxBookSyncWriter(repo, cache, hasStorageAccess = { true }, clock = { EpochMillis(5000L) })

        assertTrue(writer.applyProgress(payload(oldHash, pct(0.30)), protectNewerLocal = false) is OnyxWriteResult.Updated)

        // Modify file so size & hash change -> oldHash no longer matches
        file.writeBytes("version 2 with significantly longer content!".toByteArray())
        val newHash = PartialMd5Hasher.computePartialMd5(file)
        val missResult = writer.applyProgress(payload(oldHash, pct(0.40)), protectNewerLocal = false)
        assertTrue(missResult is OnyxWriteResult.NotFoundInOnyx)
        assertEquals(newHash, cache.getByPath(file.absolutePath)!!.binaryMd5)

        // Delete file -> cache entry removed cleanly
        file.delete()
        val deletedMiss = writer.applyProgress(payload(newHash, pct(0.50)), protectNewerLocal = false)
        assertTrue(deletedMiss is OnyxWriteResult.NotFoundInOnyx)
        assertNull(cache.getByPath(file.absolutePath))
    }

    @Test
    fun protectNewerLocalSkipsStaleGetAndTimestampLessGetNeverFabricatesLastAccess() {
        val file = tempFolder.newFile("Neuromancer.epub").apply { writeBytes("cyberpunk".toByteArray()) }
        val docHash = PartialMd5Hasher.computePartialMd5(file)
        val repo = FakeOnyxMetadataRepository().apply {
            books[file.absolutePath] = bookRecord(
                file,
                name = "Neuromancer",
                progress = "40/100",
                status = OnyxReadingStatus.READING,
                lastAccess = EpochMillis(2000_000L)
            )
        }
        val cache = InMemoryBookHashCache()
        val writer = OnyxBookSyncWriter(repo, cache, hasStorageAccess = { true }, clock = { EpochMillis(9999_000L) })

        // Remote GET older than local lastAccess -> SkippedLocalNewer
        val skipped = writer.applyProgress(
            payload(docHash, pct(0.50), ts = EpochSeconds.ofPositive(1000L)),
            protectNewerLocal = true
        )
        assertTrue(skipped is OnyxWriteResult.SkippedLocalNewer)
        assertEquals(0, repo.recordedUpdates.size)

        // Remote GET without timestamp -> writes progress with lastAccess = null (never fabricated clock())
        val noTs = writer.applyProgress(
            payload(docHash, pct(0.60), ts = null),
            protectNewerLocal = true
        )
        assertTrue(noTs is OnyxWriteResult.Updated)
        assertNull("GET without timestamp must not fabricate lastAccess", repo.recordedUpdates.last().second.lastAccess)
    }

    @Test
    fun matchesFilenameMd5FallbackAndHandlesPermissionProviderAndIgnoredCases() {
        val file = tempFolder.newFile("SnowCrash.epub").apply { writeBytes("hiro protagonist".toByteArray()) }
        val filenameHash = PartialMd5Hasher.computeFilenameMd5(file.absolutePath)
        val repo = FakeOnyxMetadataRepository().apply { books[file.absolutePath] = bookRecord(file, name = "Snow Crash") }
        val cache = InMemoryBookHashCache()

        // Even without storage permission, filename-mode hash matches!
        val noPermWriter = OnyxBookSyncWriter(repo, cache, hasStorageAccess = { false }, clock = { EpochMillis(5000L) })
        val fnRes = noPermWriter.applyProgress(payload(filenameHash, pct(0.996)), protectNewerLocal = false)
        assertTrue(fnRes is OnyxWriteResult.Updated)
        assertEquals(OnyxReadingStatus.FINISHED, (fnRes as OnyxWriteResult.Updated).readingStatus)
        assertEquals("1/1", fnRes.progressText)

        // Unmatched hash without storage permission -> PermissionMissing
        val unknown = BookHash.parse("00000000000000000000000000000000")!!
        assertTrue(noPermWriter.applyProgress(payload(unknown, pct(0.10)), protectNewerLocal = false) is OnyxWriteResult.PermissionMissing)

        // Zero or null percentage -> Ignored
        assertTrue(noPermWriter.applyProgress(payload(filenameHash, ProgressFraction.ZERO), protectNewerLocal = false) is OnyxWriteResult.Ignored)
        assertTrue(noPermWriter.applyProgress(payload(filenameHash, null), protectNewerLocal = false) is OnyxWriteResult.Ignored)

        // Provider unavailable on query
        repo.queryUnavailableReason = "provider dead"
        val freshWriter = OnyxBookSyncWriter(repo, InMemoryBookHashCache(), hasStorageAccess = { true })
        assertTrue(freshWriter.applyProgress(payload(filenameHash, pct(0.25)), protectNewerLocal = false) is OnyxWriteResult.ProviderUnavailable)

        // Update outcomes NotFound & Failed
        repo.queryUnavailableReason = null
        repo.updateOutcomeOverride = OnyxUpdateOutcome.NotFound
        assertTrue(noPermWriter.applyProgress(payload(filenameHash, pct(0.45)), protectNewerLocal = false) is OnyxWriteResult.NotFoundInOnyx)

        repo.updateOutcomeOverride = OnyxUpdateOutcome.Failed("binder crash")
        val failed = noPermWriter.applyProgress(payload(filenameHash, pct(0.45)), protectNewerLocal = false)
        assertTrue(failed is OnyxWriteResult.ProviderUnavailable)
        assertTrue((failed as OnyxWriteResult.ProviderUnavailable).reason.contains("binder crash"))
    }
}
