package com.booxkosync.bridge.proxy

import com.booxkosync.bridge.contract.GrimmoryContract
import com.booxkosync.bridge.contract.GrimmoryStubDispatcher
import com.booxkosync.bridge.data.BridgeConfig
import com.booxkosync.bridge.data.BridgeConfigProvider
import com.booxkosync.bridge.domain.BaseUrl
import com.booxkosync.bridge.domain.EpochMillis
import com.booxkosync.bridge.domain.EpochSeconds
import com.booxkosync.bridge.domain.KosyncAuthKey
import com.booxkosync.bridge.domain.ListenPort
import com.booxkosync.bridge.domain.LocalProgressFingerprint
import com.booxkosync.bridge.domain.OnyxReadingStatus
import com.booxkosync.bridge.domain.ProgressFraction
import com.booxkosync.bridge.hash.PartialMd5Hasher
import com.booxkosync.bridge.kosync.GeneratedKosyncContract
import com.booxkosync.bridge.kosync.OkHttpUpstreamForwarder
import com.booxkosync.bridge.onyx.FakeOnyxMetadataRepository
import com.booxkosync.bridge.onyx.InMemoryBookHashCache
import com.booxkosync.bridge.onyx.OnyxBookRecord
import com.booxkosync.bridge.onyx.OnyxBookSyncWriter
import com.booxkosync.bridge.queue.InMemoryProgressSyncStateStore
import com.booxkosync.bridge.queue.InMemorySyncStatusRecorder
import com.booxkosync.bridge.queue.InMemoryUpdateQueueStore
import com.booxkosync.bridge.queue.RetryScheduler
import com.booxkosync.bridge.queue.UpstreamQueueFlusher
import com.booxkosync.bridge.tailnet.TestTailnetEnsurers
import okhttp3.mockwebserver.MockWebServer
import org.json.JSONObject
import org.junit.Assert.assertEquals
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.util.concurrent.locks.ReentrantLock

/**
 * End-to-end regression suite for the 2026-12-28 pull + stale-push clobbering bug:
 * - Local 92% (queued / lastLocal / Onyx) vs upstream 100% (newer timestamp) on book open:
 *   client and Onyx end at 100%, stale queued 92% is discarded, stale PUT is blocked, and
 *   upstream is NEVER regressed.
 * - Reverse direction: genuinely newer local progress (both higher % and lower-% re-read)
 *   pushes cleanly upstream and updates Onyx.
 */
class TimestampPullAndClobberReproTest {

    @get:Rule
    val tempFolder = TemporaryFolder()

    private fun ts(sec: Long): EpochSeconds = requireNotNull(EpochSeconds.ofPositive(sec))
    private fun pct(v: Double): ProgressFraction = requireNotNull(ProgressFraction.of(v))

    @Test
    fun openBookPullsServer100UpdatesOnyxDespiteFileOpenLastAccessAndNeverClobbersUpstream() {
        val dispatcher = GrimmoryStubDispatcher()
        val server = MockWebServer().apply {
            this.dispatcher = dispatcher
            start()
        }
        try {
            val file = tempFolder.newFile("FinishedBook.epub").apply { writeBytes("finished book bytes".toByteArray()) }
            val docHash = PartialMd5Hasher.computePartialMd5(file)

            // Upstream server stands at 100% finished at T = 1790002000
            dispatcher.seedProgress(
                docHash.value,
                """{"document":"${docHash.value}","percentage":1.0,"progress":"/body/p[500]","device":"OtherReader","device_id":"phone-1","timestamp":1790002000}"""
            )

            // Local Boox Onyx DB shows 92%, with file-open lastAccess = T = 1790003000 (user just tapped the book!)
            val onyxRepo = FakeOnyxMetadataRepository().apply {
                books[file.absolutePath] = OnyxBookRecord(
                    id = "1",
                    uuid = "u1",
                    name = "FinishedBook",
                    nativeAbsolutePath = file.absolutePath,
                    type = "epub",
                    progress = "92/100",
                    readingStatus = OnyxReadingStatus.READING,
                    lastAccess = EpochMillis(1790003000_000L)
                )
            }
            val onyxWriter = OnyxBookSyncWriter(
                metadataStore = onyxRepo,
                hashCache = InMemoryBookHashCache(),
                hasStorageAccess = { true },
                clock = { EpochMillis(1790003000_000L) }
            )

            // Local offline queue holds stale 92% captured at T = 1790001000
            val queueStore = InMemoryUpdateQueueStore()
            queueStore.enqueueOrReplace(
                document = docHash,
                requestBody = """{"document":"${docHash.value}","percentage":0.92,"progress":"/body/p[460]","device":"Boox","device_id":"boox-1"}""",
                acceptHeader = GeneratedKosyncContract.ACCEPT_V1,
                contentType = "application/json",
                percentage = pct(0.92),
                eventTimestamp = ts(1790001000L),
                createdAt = EpochMillis(1790001000_000L),
                initialError = "offline"
            )

            val syncState = InMemoryProgressSyncStateStore()
            syncState.recordLocal(
                docHash,
                LocalProgressFingerprint(
                    progress = "/body/p[460]",
                    percentage = pct(0.92),
                    timestamp = ts(1790001000L)
                )
            )

            val status = InMemorySyncStatusRecorder()
            val cfg = object : BridgeConfigProvider {
                override fun getConfig() = BridgeConfig(
                    upstreamUrl = BaseUrl.parseOrNull(server.url(GrimmoryContract.ROUTE_PREFIX).toString()),
                    username = GrimmoryContract.FIXTURE_USERNAME,
                    authKey = KosyncAuthKey.parseHex(GrimmoryContract.FIXTURE_STORED_MD5),
                    listenPort = ListenPort.ephemeral(),
                    proxyEnabled = true,
                    booxWhitelistConfirmed = true
                )
            }

            OkHttpUpstreamForwarder(cfg, TestTailnetEnsurers.assertNeverInvokedForNonTailnet()).use { forwarder ->
                // 1. Background WorkManager flusher runs BEFORE open: must NEVER push stale 92% over server 100%!
                val flusher = UpstreamQueueFlusher(
                    configProvider = cfg,
                    statusRecorder = status,
                    queueStore = queueStore,
                    forwarder = forwarder,
                    syncStateStore = syncState,
                    onyxSink = onyxWriter,
                    clock = { EpochMillis(1790003000_000L) },
                    flushLock = ReentrantLock()
                )
                flusher.flushAll(skipIfBusy = false)

                assertEquals(
                    "Stale queued 92% MUST NOT be pushed over newer server 100%!",
                    0,
                    dispatcher.recordedRequests.count { it.method == "PUT" }
                )
                assertEquals("Stale queued 92% must be purged", 0, queueStore.count())
                assertEquals(OnyxReadingStatus.FINISHED, onyxRepo.books[file.absolutePath]!!.readingStatus)
                assertEquals("1/1", onyxRepo.books[file.absolutePath]!!.progress)

                // Re-seed stale queued 92% and reset Onyx back to 92% (lastAccess = 3000) to also test GET-first open flow!
                queueStore.enqueueOrReplace(
                    document = docHash,
                    requestBody = """{"document":"${docHash.value}","percentage":0.92,"progress":"/body/p[460]","device":"Boox","device_id":"boox-1"}""",
                    acceptHeader = GeneratedKosyncContract.ACCEPT_V1,
                    contentType = "application/json",
                    percentage = pct(0.92),
                    eventTimestamp = ts(1790001000L),
                    createdAt = EpochMillis(1790001000_000L),
                    initialError = "offline"
                )
                onyxRepo.books[file.absolutePath] = onyxRepo.books[file.absolutePath]!!.copy(
                    progress = "92/100",
                    readingStatus = OnyxReadingStatus.READING,
                    lastAccess = EpochMillis(1790003000_000L)
                )

                val engine = KosyncProxyEngine(
                    configProvider = cfg,
                    statusRecorder = status,
                    onyxSink = onyxWriter,
                    queueStore = queueStore,
                    forwarder = forwarder,
                    retryScheduler = object : RetryScheduler {
                        override fun scheduleRetry() {}
                        override fun scheduleImmediateFlush() {}
                    },
                    syncStateStore = syncState,
                    clock = { EpochMillis(1790003000_000L) },
                    flushLock = ReentrantLock()
                )

                // 2. Open-book GET pulls 100%, purges stale queued 92%, and updates Onyx to FINISHED (1/1)
                val getResp = engine.handle(
                    LocalHttpRequest(
                        method = "GET",
                        target = "/syncs/progress/${docHash.value}",
                        httpVersion = "HTTP/1.1",
                        headers = mapOf("accept" to GeneratedKosyncContract.ACCEPT_V1),
                        body = ByteArray(0)
                    )
                )
                assertEquals(200, getResp.statusCode)
                assertEquals(1.0, JSONObject(getResp.body.toString(Charsets.UTF_8)).getDouble("percentage"), 1e-6)
                assertEquals("GET must purge stale queued 92%", 0, queueStore.count())
                assertEquals(OnyxReadingStatus.FINISHED, onyxRepo.books[file.absolutePath]!!.readingStatus)
                assertEquals("1/1", onyxRepo.books[file.absolutePath]!!.progress)

                // 3. Re-sent stale 92% PUT (untimestamped Kobalt resend) MUST NOT get a fresh timestamp or clobber 100%!
                val staleResend = engine.handle(
                    LocalHttpRequest(
                        method = "PUT",
                        target = "/syncs/progress",
                        httpVersion = "HTTP/1.1",
                        headers = mapOf(
                            "accept" to GeneratedKosyncContract.ACCEPT_V1,
                            "content-type" to "application/json"
                        ),
                        body = """{"document":"${docHash.value}","percentage":0.92,"progress":"/body/p[460]","device":"Boox","device_id":"boox-1"}"""
                            .toByteArray(Charsets.UTF_8)
                    )
                )
                assertEquals(200, staleResend.statusCode)
                assertEquals("stale", staleResend.headers.firstOrNull { it.first == "X-Boox-KOSync-Dropped" }?.second)
                assertEquals(
                    "Upstream MUST have received ZERO PUTs",
                    0,
                    dispatcher.recordedRequests.count { it.method == "PUT" }
                )
            }
        } finally {
            server.shutdown()
        }
    }

    @Test
    fun reverseDirectionGenuinelyNewerLocalForwardAndLowerPercentRereadPushUpCleanly() {
        val dispatcher = GrimmoryStubDispatcher()
        val server = MockWebServer().apply {
            this.dispatcher = dispatcher
            start()
        }
        try {
            val file = tempFolder.newFile("RereadBook.epub").apply { writeBytes("reread book bytes".toByteArray()) }
            val docHash = PartialMd5Hasher.computePartialMd5(file)

            // Upstream starts at 92% at T = 1790002000
            dispatcher.seedProgress(
                docHash.value,
                """{"document":"${docHash.value}","percentage":0.92,"progress":"/body/p[460]","timestamp":1790002000}"""
            )

            val onyxRepo = FakeOnyxMetadataRepository().apply {
                books[file.absolutePath] = OnyxBookRecord(
                    id = "1",
                    uuid = "u1",
                    name = "RereadBook",
                    nativeAbsolutePath = file.absolutePath,
                    type = "epub",
                    progress = "92/100",
                    readingStatus = OnyxReadingStatus.READING,
                    lastAccess = EpochMillis(1790002000_000L)
                )
            }
            var nowMs = 1790003000_000L
            val onyxWriter = OnyxBookSyncWriter(
                metadataStore = onyxRepo,
                hashCache = InMemoryBookHashCache(),
                hasStorageAccess = { true },
                clock = { EpochMillis(nowMs) }
            )
            val syncState = InMemoryProgressSyncStateStore()
            val queueStore = InMemoryUpdateQueueStore()
            val status = InMemorySyncStatusRecorder()
            val cfg = object : BridgeConfigProvider {
                override fun getConfig() = BridgeConfig(
                    upstreamUrl = BaseUrl.parseOrNull(server.url(GrimmoryContract.ROUTE_PREFIX).toString()),
                    username = GrimmoryContract.FIXTURE_USERNAME,
                    authKey = KosyncAuthKey.parseHex(GrimmoryContract.FIXTURE_STORED_MD5),
                    listenPort = ListenPort.ephemeral(),
                    proxyEnabled = true,
                    booxWhitelistConfirmed = true
                )
            }

            OkHttpUpstreamForwarder(cfg, TestTailnetEnsurers.assertNeverInvokedForNonTailnet()).use { forwarder ->
                val engine = KosyncProxyEngine(
                    configProvider = cfg,
                    statusRecorder = status,
                    onyxSink = onyxWriter,
                    queueStore = queueStore,
                    forwarder = forwarder,
                    retryScheduler = object : RetryScheduler {
                        override fun scheduleRetry() {}
                        override fun scheduleImmediateFlush() {}
                    },
                    syncStateStore = syncState,
                    clock = { EpochMillis(nowMs) },
                    flushLock = ReentrantLock()
                )

                // 1. Pull initial 92% @ 2000
                assertEquals(
                    200,
                    engine.handle(
                        LocalHttpRequest("GET", "/syncs/progress/${docHash.value}", "HTTP/1.1", emptyMap(), ByteArray(0))
                    ).statusCode
                )

                // 2. Genuinely newer local forward progress 96% @ 3000 -> pushes upstream!
                val forwardPut = engine.handle(
                    LocalHttpRequest(
                        method = "PUT",
                        target = "/syncs/progress",
                        httpVersion = "HTTP/1.1",
                        headers = mapOf("content-type" to "application/json"),
                        body = """{"document":"${docHash.value}","percentage":0.96,"progress":"/body/p[480]"}""".toByteArray()
                    )
                )
                assertEquals(200, forwardPut.statusCode)
                assertEquals(1, dispatcher.recordedRequests.count { it.method == "PUT" })
                assertEquals("96/100", onyxRepo.books[file.absolutePath]!!.progress)

                // 3. Genuinely newer re-read back to chapter 2 (15%) @ 4000 -> MUST push upstream (no percentage block!)
                nowMs = 1790004000_000L
                val rereadPut = engine.handle(
                    LocalHttpRequest(
                        method = "PUT",
                        target = "/syncs/progress",
                        httpVersion = "HTTP/1.1",
                        headers = mapOf("content-type" to "application/json"),
                        body = """{"document":"${docHash.value}","percentage":0.15,"progress":"/body/ch2/p[1]"}""".toByteArray()
                    )
                )
                assertEquals(200, rereadPut.statusCode)
                assertEquals(2, dispatcher.recordedRequests.count { it.method == "PUT" })
                assertEquals(
                    0.15,
                    JSONObject(dispatcher.lastRequestTo(GrimmoryContract.PROGRESS_PUT_PATH)!!.body.clone().readUtf8())
                        .getDouble("percentage"),
                    1e-6
                )
                assertEquals("15/100", onyxRepo.books[file.absolutePath]!!.progress)
                assertEquals(OnyxReadingStatus.READING, onyxRepo.books[file.absolutePath]!!.readingStatus)
            }
        } finally {
            server.shutdown()
        }
    }
}
