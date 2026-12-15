package com.booxkosync.bridge.queue

import com.booxkosync.bridge.data.BridgeConfig
import com.booxkosync.bridge.data.BridgeConfigProvider
import com.booxkosync.bridge.data.SyncStatusRecorder
import com.booxkosync.bridge.data.SyncStatusSnapshot
import com.booxkosync.bridge.domain.BaseUrl
import com.booxkosync.bridge.domain.BookHash
import com.booxkosync.bridge.domain.EpochMillis
import com.booxkosync.bridge.domain.KosyncAuthKey
import com.booxkosync.bridge.domain.ListenPort
import com.booxkosync.bridge.domain.ProgressFraction
import com.booxkosync.bridge.kosync.GeneratedKosyncContract
import com.booxkosync.bridge.kosync.OkHttpUpstreamForwarder
import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import java.util.concurrent.locks.ReentrantLock

class InMemoryUpdateQueueStore : UpdateQueueStore {
    private var nextId = 1L
    private val items = mutableListOf<QueuedUpdate>()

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
        if (document != null) {
            items.removeAll { it.document == document }
        }
        items.add(
            QueuedUpdate(
                id = nextId++,
                document = document,
                requestBody = requestBody,
                acceptHeader = acceptHeader,
                contentType = contentType,
                percentage = percentage,
                createdAt = createdAt,
                attemptCount = 0,
                lastError = initialError
            )
        )
        return items.size
    }

    @Synchronized
    override fun listPending(): List<QueuedUpdate> = items.sortedWith(compareBy({ it.createdAt.value }, { it.id }))

    @Synchronized
    override fun findLatestForDocument(document: BookHash): QueuedUpdate? {
        return items.filter { it.document == document }
            .maxWithOrNull(compareBy({ it.createdAt.value }, { it.id }))
    }

    @Synchronized
    override fun containsId(id: Long): Boolean = items.any { it.id == id }

    @Synchronized
    override fun remove(id: Long): Int {
        items.removeAll { it.id == id }
        return items.size
    }

    @Synchronized
    override fun removeByDocument(document: BookHash): Int {
        items.removeAll { it.document == document }
        return items.size
    }

    @Synchronized
    override fun recordAttemptFailure(id: Long, error: String) {
        val idx = items.indexOfFirst { it.id == id }
        if (idx >= 0) {
            val cur = items[idx]
            items[idx] = cur.copy(attemptCount = cur.attemptCount + 1, lastError = error)
        }
    }

    @Synchronized
    override fun count(): Int = items.size
}

class InMemoryProgressBaselineStore : ProgressBaselineStore {
    private val baselines = mutableMapOf<BookHash, ProgressFraction>()

    @Synchronized
    override fun getBaseline(document: BookHash): ProgressFraction? = baselines[document]

    @Synchronized
    override fun recordForwardProgress(
        document: BookHash,
        percentage: ProgressFraction,
        updatedAt: EpochMillis
    ): ProgressFraction {
        val existing = baselines[document]
        val next = if (existing != null && existing >= percentage) existing else percentage
        baselines[document] = next
        return next
    }
}

class InMemorySyncStatusRecorder : SyncStatusRecorder {
    private var lastSyncTime: EpochMillis? = null
    private var lastForwardedSummary: String = ""
    private var queuedCount: Int = 0
    private var lastError: String = ""

    @Synchronized
    override fun recordForwarded(timestamp: EpochMillis, summary: String, queuedCount: Int) {
        lastSyncTime = timestamp
        lastForwardedSummary = summary
        this.queuedCount = queuedCount
        lastError = ""
    }

    @Synchronized
    override fun recordQueued(timestamp: EpochMillis, summary: String, queuedCount: Int, error: String) {
        lastSyncTime = timestamp
        lastForwardedSummary = summary
        this.queuedCount = queuedCount
        lastError = error
    }

    @Synchronized
    override fun recordError(error: String, queuedCount: Int?) {
        lastError = error
        if (queuedCount != null) this.queuedCount = queuedCount
    }

    @Synchronized
    override fun updateQueuedCount(queuedCount: Int) {
        this.queuedCount = queuedCount
    }

    @Synchronized
    override fun getStatus(): SyncStatusSnapshot = SyncStatusSnapshot(
        lastSyncTime = lastSyncTime,
        lastForwardedSummary = lastForwardedSummary,
        queuedCount = queuedCount,
        lastError = lastError
    )
}

class UpstreamQueueFlusherTest {

    private lateinit var server: MockWebServer

    private val defaultKey = requireNotNull(KosyncAuthKey.parseHex("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"))

    @Before
    fun setUp() {
        server = MockWebServer()
        server.start()
    }

    @After
    fun tearDown() {
        server.shutdown()
    }

    private fun hash(s: String): BookHash = requireNotNull(BookHash.parse(s))
    private fun pct(v: Double): ProgressFraction = requireNotNull(ProgressFraction.of(v))

    private fun provider(
        url: BaseUrl? = BaseUrl.parseOrNull(server.url("").toString()),
        user: String = "alice",
        key: KosyncAuthKey? = defaultKey
    ): BridgeConfigProvider = object : BridgeConfigProvider {
        override fun getConfig() = BridgeConfig(
            upstreamUrl = url,
            username = user,
            authKey = key,
            listenPort = ListenPort.DEFAULT,
            proxyEnabled = true,
            booxWhitelistConfirmed = true
        )
    }

    @Test
    fun coalescesUpdatesPerDocumentFlushesInOrderAndAdvancesBaseline() {
        val queue = InMemoryUpdateQueueStore()
        val baselines = InMemoryProgressBaselineStore()
        queue.enqueueOrReplace(
            document = hash("doc1"),
            requestBody = """{"document":"doc1","percentage":0.2}""",
            acceptHeader = GeneratedKosyncContract.ACCEPT_V1,
            contentType = "application/json",
            percentage = pct(0.2),
            createdAt = EpochMillis(1000L),
            initialError = "offline"
        )
        val countAfterCoalesce = queue.enqueueOrReplace(
            document = hash("doc1"),
            requestBody = """{"document":"doc1","percentage":0.5}""",
            acceptHeader = GeneratedKosyncContract.ACCEPT_V1,
            contentType = "application/json",
            percentage = pct(0.5),
            createdAt = EpochMillis(2000L),
            initialError = "offline"
        )
        assertEquals(1, countAfterCoalesce)

        val countWithTwo = queue.enqueueOrReplace(
            document = hash("doc2"),
            requestBody = """{"document":"doc2","percentage":0.8}""",
            acceptHeader = GeneratedKosyncContract.ACCEPT_V1,
            contentType = "application/json",
            percentage = pct(0.8),
            createdAt = EpochMillis(3000L),
            initialError = "offline"
        )
        assertEquals(2, countWithTwo)

        server.enqueue(MockResponse().setResponseCode(200).setBody("""{"document":"doc1","timestamp":2}"""))
        server.enqueue(MockResponse().setResponseCode(200).setBody("""{"document":"doc2","timestamp":3}"""))

        val status = InMemorySyncStatusRecorder()
        val cfg = provider()
        OkHttpUpstreamForwarder(cfg).use { forwarder ->
            val flusher = UpstreamQueueFlusher(
                configProvider = cfg,
                statusRecorder = status,
                queueStore = queue,
                forwarder = forwarder,
                baselineStore = baselines,
                clock = { EpochMillis(5000L) },
                flushLock = ReentrantLock()
            )

            val result = flusher.flushAll(skipIfBusy = false)
            assertTrue(result is FlushOutcome.AllFlushed)
            assertEquals(2, (result as FlushOutcome.AllFlushed).flushedCount)
            assertEquals(0, queue.count())
            assertEquals(0, status.getStatus().queuedCount)
            assertEquals("", status.getStatus().lastError)
            assertEquals(pct(0.5), baselines.getBaseline(hash("doc1")))
            assertEquals(pct(0.8), baselines.getBaseline(hash("doc2")))

            val req1 = server.takeRequest()
            assertEquals(GeneratedKosyncContract.PROGRESS_PUT_PATH, req1.path)
            assertEquals("""{"document":"doc1","percentage":0.5}""", req1.body.readUtf8())
            assertEquals("alice", req1.getHeader(GeneratedKosyncContract.HEADER_USER))
            assertEquals(defaultKey.hex, req1.getHeader(GeneratedKosyncContract.HEADER_KEY))

            val req2 = server.takeRequest()
            assertEquals("""{"document":"doc2","percentage":0.8}""", req2.body.readUtf8())
        }
    }

    @Test
    fun keepsQueuedProgressOn5xxAnd429AndNetworkErrorAndSignalsRetry() {
        val queue = InMemoryUpdateQueueStore()
        val baselines = InMemoryProgressBaselineStore()
        queue.enqueueOrReplace(
            document = hash("doc1"),
            requestBody = """{"document":"doc1","percentage":0.4}""",
            acceptHeader = null,
            contentType = null,
            percentage = pct(0.4),
            createdAt = EpochMillis(1000L),
            initialError = "offline"
        )

        val status = InMemorySyncStatusRecorder()
        val cfg = provider()
        OkHttpUpstreamForwarder(cfg).use { forwarder ->
            val flusher = UpstreamQueueFlusher(cfg, status, queue, forwarder, baselines, flushLock = ReentrantLock())

            server.enqueue(MockResponse().setResponseCode(503).setBody("Service Unavailable"))
            assertTrue(flusher.flushAll(skipIfBusy = false) is FlushOutcome.RetryableFailure)
            assertEquals(1, queue.count())
            assertEquals(1, queue.listPending().first().attemptCount)
            assertTrue(status.getStatus().lastError.contains("503"))

            server.enqueue(MockResponse().setResponseCode(429).setBody("Too Many Requests"))
            assertTrue(flusher.flushAll(skipIfBusy = false) is FlushOutcome.RetryableFailure)
            assertEquals(2, queue.listPending().first().attemptCount)
            assertTrue(status.getStatus().lastError.contains("429"))
        }

        // Network unreachable error
        val dead = MockWebServer().apply { start() }
        val deadUrl = BaseUrl.parseOrNull(dead.url("").toString())
        dead.shutdown()
        val deadCfg = provider(url = deadUrl)
        OkHttpUpstreamForwarder(deadCfg).use { forwarder ->
            val flusher = UpstreamQueueFlusher(deadCfg, status, queue, forwarder, baselines, flushLock = ReentrantLock())
            val netResult = flusher.flushAll(skipIfBusy = false)
            assertTrue(netResult is FlushOutcome.RetryableFailure)
            assertTrue(status.getStatus().lastError.contains("unreachable"))
        }
    }

    @Test
    fun neverDropsProgressOn401AndDeliversAfterConfigCredentialsAreFixed() {
        val queue = InMemoryUpdateQueueStore()
        val baselines = InMemoryProgressBaselineStore()
        queue.enqueueOrReplace(
            document = hash("doc1"),
            requestBody = """{"document":"doc1","percentage":0.4}""",
            acceptHeader = null,
            contentType = null,
            percentage = pct(0.4),
            createdAt = EpochMillis(1000L),
            initialError = "offline"
        )

        var configuredUser = "alice-typo"
        var configuredKey = requireNotNull(KosyncAuthKey.parseHex("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"))
        val status = InMemorySyncStatusRecorder()
        val cfg = object : BridgeConfigProvider {
            override fun getConfig() = BridgeConfig(
                upstreamUrl = BaseUrl.parseOrNull(server.url("").toString()),
                username = configuredUser,
                authKey = configuredKey,
                listenPort = ListenPort.DEFAULT,
                proxyEnabled = true,
                booxWhitelistConfirmed = true
            )
        }
        OkHttpUpstreamForwarder(cfg).use { forwarder ->
            val flusher = UpstreamQueueFlusher(cfg, status, queue, forwarder, baselines, flushLock = ReentrantLock())

            server.enqueue(MockResponse().setResponseCode(401).setBody("Unauthorized"))
            val first = flusher.flushAll(skipIfBusy = false)
            assertTrue(first is FlushOutcome.NonRetryableFailure)
            assertEquals(1, queue.count())
            val firstSent = server.takeRequest()
            assertEquals("alice-typo", firstSent.getHeader(GeneratedKosyncContract.HEADER_USER))
            assertEquals("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", firstSent.getHeader(GeneratedKosyncContract.HEADER_KEY))

            configuredUser = "alice"
            configuredKey = defaultKey
            server.enqueue(MockResponse().setResponseCode(200).setBody("""{"document":"doc1","timestamp":10}"""))
            val second = flusher.flushAll(skipIfBusy = false)
            assertTrue(second is FlushOutcome.AllFlushed)
            assertEquals(0, queue.count())
            val secondSent = server.takeRequest()
            assertEquals("alice", secondSent.getHeader(GeneratedKosyncContract.HEADER_USER))
            assertEquals(defaultKey.hex, secondSent.getHeader(GeneratedKosyncContract.HEADER_KEY))
        }
    }

    @Test
    fun handlesEmptyQueueUnconfiguredUrlBusyLockAndDropsRegressedQueuedItems() {
        val queue = InMemoryUpdateQueueStore()
        val baselines = InMemoryProgressBaselineStore()
        val status = InMemorySyncStatusRecorder()
        val lock = ReentrantLock()

        // Empty queue
        val cfg = provider()
        OkHttpUpstreamForwarder(cfg).use { forwarder ->
            val flusher = UpstreamQueueFlusher(cfg, status, queue, forwarder, baselines, flushLock = lock)
            assertEquals(FlushOutcome.AllFlushed(0), flusher.flushAll(skipIfBusy = false))

            // Busy lock with skipIfBusy = true returns AlreadyInProgress immediately
            val lockHeld = java.util.concurrent.CountDownLatch(1)
            val releaseLock = java.util.concurrent.CountDownLatch(1)
            val holder = Thread {
                lock.lock()
                try {
                    lockHeld.countDown()
                    releaseLock.await()
                } finally {
                    lock.unlock()
                }
            }
            holder.start()
            lockHeld.await()
            try {
                assertEquals(FlushOutcome.AlreadyInProgress, flusher.flushAll(skipIfBusy = true))
            } finally {
                releaseLock.countDown()
                holder.join(2_000)
            }

            // Queued item below persisted baseline is dropped and NEVER sent upstream
            baselines.recordForwardProgress(hash("doc1"), pct(0.89), EpochMillis(1000L))
            queue.enqueueOrReplace(
                document = hash("doc1"),
                requestBody = """{"document":"doc1","percentage":0.0}""",
                acceptHeader = GeneratedKosyncContract.ACCEPT_V1,
                contentType = "application/json",
                percentage = ProgressFraction.ZERO,
                createdAt = EpochMillis(2000L),
                initialError = "offline"
            )
            val res = flusher.flushAll(skipIfBusy = false)
            assertEquals(FlushOutcome.AllFlushed(0), res)
            assertEquals(0, queue.count())
            assertEquals(0, server.requestCount)
            assertTrue(status.getStatus().lastError.contains("0%"))
            assertTrue(status.getStatus().lastError.contains("89%"))
        }

        // Unconfigured upstream URL returns NonRetryableFailure without sending
        queue.enqueueOrReplace(
            document = hash("doc2"),
            requestBody = """{"document":"doc2","percentage":0.5}""",
            acceptHeader = null,
            contentType = null,
            percentage = pct(0.5),
            createdAt = EpochMillis(3000L),
            initialError = "no url"
        )
        val noUrlCfg = provider(url = null)
        OkHttpUpstreamForwarder(noUrlCfg).use { forwarder ->
            val flusher = UpstreamQueueFlusher(noUrlCfg, status, queue, forwarder, baselines, flushLock = ReentrantLock())
            val res = flusher.flushAll(skipIfBusy = false)
            assertTrue(res is FlushOutcome.NonRetryableFailure)
            assertEquals(1, queue.count())
            assertTrue(status.getStatus().lastError.contains("not configured"))
        }
    }

    @Test
    fun flushesMetadataAndArbitraryUnknownFieldsByteForByte() {
        val queue = InMemoryUpdateQueueStore()
        val baselines = InMemoryProgressBaselineStore()
        val rawBody = """{"document":"59d481d168cca6267322f150c5f6a2a3","progress":"/body/p[15]/text().0","percentage":0.65,"device":"Kobalt","device_id":"d1","metadata":{"filename":"Café/Dune.epub","title":"Dune","authors":"Frank Herbert"},"custom_extra":{"nested":[1,2.50,null],"flag":true}}"""
        queue.enqueueOrReplace(
            document = hash("59d481d168cca6267322f150c5f6a2a3"),
            requestBody = rawBody,
            acceptHeader = GeneratedKosyncContract.ACCEPT_V1,
            contentType = "application/json; charset=utf-8",
            percentage = pct(0.65),
            createdAt = EpochMillis(1000L),
            initialError = "offline"
        )
        server.enqueue(MockResponse().setResponseCode(200).setBody("""{"status":"progress updated"}"""))

        val status = InMemorySyncStatusRecorder()
        val cfg = provider()
        OkHttpUpstreamForwarder(cfg).use { forwarder ->
            val flusher = UpstreamQueueFlusher(cfg, status, queue, forwarder, baselines, flushLock = ReentrantLock())
            assertEquals(FlushOutcome.AllFlushed(1), flusher.flushAll(skipIfBusy = false))
            val req = server.takeRequest()
            assertEquals(rawBody, req.body.readUtf8())
            assertEquals(pct(0.65), baselines.getBaseline(hash("59d481d168cca6267322f150c5f6a2a3")))
        }
    }
}
