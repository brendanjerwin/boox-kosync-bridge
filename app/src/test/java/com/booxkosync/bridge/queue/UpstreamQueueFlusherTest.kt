package com.booxkosync.bridge.queue

import com.booxkosync.bridge.data.BridgeConfig
import com.booxkosync.bridge.data.BridgeConfigProvider
import com.booxkosync.bridge.data.SyncStatusRecorder
import com.booxkosync.bridge.data.SyncStatusSnapshot
import com.booxkosync.bridge.domain.BaseUrl
import com.booxkosync.bridge.domain.BookHash
import com.booxkosync.bridge.domain.EndpointReachabilityProbe
import com.booxkosync.bridge.domain.EpochMillis
import com.booxkosync.bridge.domain.EpochSeconds
import com.booxkosync.bridge.domain.KosyncAuthKey
import com.booxkosync.bridge.domain.ListenPort
import com.booxkosync.bridge.domain.LocalProgressFingerprint
import com.booxkosync.bridge.domain.ProgressFraction
import com.booxkosync.bridge.domain.ProgressSnapshot
import com.booxkosync.bridge.domain.ProgressSyncStateStore
import com.booxkosync.bridge.domain.ReachabilityProbeResult
import com.booxkosync.bridge.domain.ServerEndpoint
import com.booxkosync.bridge.domain.SyncedBookState
import com.booxkosync.bridge.domain.TailnetConnectionBudget
import com.booxkosync.bridge.domain.TailnetConnectionPolicy
import com.booxkosync.bridge.domain.TailscaleConnectRequestResult
import com.booxkosync.bridge.domain.TailscaleTunnelRequester
import com.booxkosync.bridge.domain.VpnTransportState
import com.booxkosync.bridge.kosync.GeneratedKosyncContract
import com.booxkosync.bridge.kosync.KosyncProtocol
import com.booxkosync.bridge.kosync.OkHttpUpstreamForwarder
import com.booxkosync.bridge.onyx.OnyxLibrarySink
import com.booxkosync.bridge.onyx.OnyxWriteResult
import com.booxkosync.bridge.tailnet.TestTailnetEnsurers
import okhttp3.Dns
import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import java.net.InetAddress
import java.util.concurrent.CopyOnWriteArrayList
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
        eventTimestamp: EpochSeconds?,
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
                eventTimestamp = eventTimestamp,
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

class InMemoryProgressSyncStateStore : ProgressSyncStateStore {
    private val states = mutableMapOf<BookHash, SyncedBookState>()

    @Synchronized
    override fun getState(document: BookHash): SyncedBookState? = states[document]

    @Synchronized
    override fun recordRemote(snapshot: ProgressSnapshot) {
        val incomingTs = snapshot.timestamp ?: return
        val existing = states[snapshot.document]
        val existingTs = existing?.lastRemote?.timestamp
        if (existingTs != null && incomingTs < existingTs) return
        states[snapshot.document] = SyncedBookState(
            document = snapshot.document,
            lastRemote = snapshot,
            lastLocal = existing?.lastLocal
        )
    }

    @Synchronized
    override fun recordLocal(document: BookHash, local: LocalProgressFingerprint) {
        val existing = states[document]
        val existingTs = existing?.lastLocal?.timestamp
        if (existingTs != null && local.timestamp < existingTs) return
        states[document] = SyncedBookState(
            document = document,
            lastRemote = existing?.lastRemote,
            lastLocal = local
        )
    }
}

class RecordingOnyxLibrarySink : OnyxLibrarySink {
    val calls = CopyOnWriteArrayList<Pair<KosyncProtocol.ProgressPayload, EpochSeconds?>>()

    override fun applyProgress(
        payload: KosyncProtocol.ProgressPayload,
        lastSyncedTimestamp: EpochSeconds?
    ): OnyxWriteResult {
        calls.add(payload to lastSyncedTimestamp)
        val mapping = KosyncProtocol.mapPercentageToOnyx(payload.percentage, payload.timestamp?.toMillis())
            ?: return OnyxWriteResult.Ignored("no positive percentage")
        return OnyxWriteResult.Updated(
            bookTitle = "TestBook",
            path = "/books/test.epub",
            progressText = mapping.progressText,
            readingStatus = mapping.readingStatus
        )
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
    private val nonTailnetEnsurer = TestTailnetEnsurers.assertNeverInvokedForNonTailnet()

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
    private fun ts(sec: Long): EpochSeconds = requireNotNull(EpochSeconds.ofPositive(sec))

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
    fun coalescesUpdatesPerDocumentPreflightsRemoteAndFlushesInOrder() {
        val queue = InMemoryUpdateQueueStore()
        val syncState = InMemoryProgressSyncStateStore()
        val onyx = RecordingOnyxLibrarySink()
        queue.enqueueOrReplace(
            document = hash("doc1"),
            requestBody = """{"document":"doc1","percentage":0.2}""",
            acceptHeader = GeneratedKosyncContract.ACCEPT_V1,
            contentType = "application/json",
            percentage = pct(0.2),
            eventTimestamp = ts(1000L),
            createdAt = EpochMillis(1_000_000L),
            initialError = "offline"
        )
        val countAfterCoalesce = queue.enqueueOrReplace(
            document = hash("doc1"),
            requestBody = """{"document":"doc1","percentage":0.5}""",
            acceptHeader = GeneratedKosyncContract.ACCEPT_V1,
            contentType = "application/json",
            percentage = pct(0.5),
            eventTimestamp = ts(2000L),
            createdAt = EpochMillis(2_000_000L),
            initialError = "offline"
        )
        assertEquals(1, countAfterCoalesce)

        val countWithTwo = queue.enqueueOrReplace(
            document = hash("doc2"),
            requestBody = """{"document":"doc2","percentage":0.8}""",
            acceptHeader = GeneratedKosyncContract.ACCEPT_V1,
            contentType = "application/json",
            percentage = pct(0.8),
            eventTimestamp = ts(3000L),
            createdAt = EpochMillis(3_000_000L),
            initialError = "offline"
        )
        assertEquals(2, countWithTwo)

        // Pre-flight GET + PUT for doc1, then pre-flight GET + PUT for doc2
        server.enqueue(MockResponse().setResponseCode(200).setBody("{}"))
        server.enqueue(MockResponse().setResponseCode(200).setBody("""{"document":"doc1","timestamp":2000}"""))
        server.enqueue(MockResponse().setResponseCode(404).setBody("""{"message":"No progress"}"""))
        server.enqueue(MockResponse().setResponseCode(200).setBody("""{"document":"doc2","timestamp":3000}"""))

        val status = InMemorySyncStatusRecorder()
        val cfg = provider()
        OkHttpUpstreamForwarder(cfg, nonTailnetEnsurer).use { forwarder ->
            val flusher = UpstreamQueueFlusher(
                configProvider = cfg,
                statusRecorder = status,
                queueStore = queue,
                forwarder = forwarder,
                syncStateStore = syncState,
                onyxSink = onyx,
                clock = { EpochMillis(5_000_000L) },
                flushLock = ReentrantLock()
            )

            val result = flusher.flushAll(skipIfBusy = false)
            assertTrue(result is FlushOutcome.AllFlushed)
            assertEquals(2, (result as FlushOutcome.AllFlushed).flushedCount)
            assertEquals(0, queue.count())
            assertEquals(0, status.getStatus().queuedCount)
            assertEquals("", status.getStatus().lastError)
            assertEquals(ts(2000L), syncState.getState(hash("doc1"))!!.lastRemote!!.timestamp)
            assertEquals(ts(3000L), syncState.getState(hash("doc2"))!!.lastRemote!!.timestamp)

            val get1 = server.takeRequest()
            assertEquals("GET", get1.method)
            assertEquals("/syncs/progress/doc1", get1.path)
            val put1 = server.takeRequest()
            assertEquals("PUT", put1.method)
            assertEquals(GeneratedKosyncContract.PROGRESS_PUT_PATH, put1.path)
            assertEquals("""{"document":"doc1","percentage":0.5}""", put1.body.readUtf8())
            assertEquals("alice", put1.getHeader(GeneratedKosyncContract.HEADER_USER))
            assertEquals(defaultKey.hex, put1.getHeader(GeneratedKosyncContract.HEADER_KEY))

            val get2 = server.takeRequest()
            assertEquals("GET", get2.method)
            assertEquals("/syncs/progress/doc2", get2.path)
            val put2 = server.takeRequest()
            assertEquals("PUT", put2.method)
            assertEquals("""{"document":"doc2","percentage":0.8}""", put2.body.readUtf8())
        }
    }

    @Test
    fun preflightGetPreventsStaleQueued92FromClobberingNewerServer100AndUpdatesOnyx() {
        val queue = InMemoryUpdateQueueStore()
        val syncState = InMemoryProgressSyncStateStore() // Empty local remote cache!
        val onyx = RecordingOnyxLibrarySink()
        val doc = hash("deadbeef0123456789abcdef01234567")

        queue.enqueueOrReplace(
            document = doc,
            requestBody = """{"document":"${doc.value}","percentage":0.92,"progress":"/body/p[460]"}""",
            acceptHeader = GeneratedKosyncContract.ACCEPT_V1,
            contentType = "application/json",
            percentage = pct(0.92),
            eventTimestamp = ts(1000L),
            createdAt = EpochMillis(1_000_000L),
            initialError = "offline"
        )

        // Upstream stands at 100% finished with newer timestamp 2000
        server.enqueue(
            MockResponse().setResponseCode(200).setBody(
                """{"document":"${doc.value}","percentage":1.0,"progress":"/body/p[500]","timestamp":2000}"""
            )
        )

        val status = InMemorySyncStatusRecorder()
        val cfg = provider()
        OkHttpUpstreamForwarder(cfg, nonTailnetEnsurer).use { forwarder ->
            val flusher = UpstreamQueueFlusher(cfg, status, queue, forwarder, syncState, onyx, flushLock = ReentrantLock())
            val outcome = flusher.flushAll(skipIfBusy = false)

            assertEquals(FlushOutcome.AllFlushed(0), outcome)
            assertEquals("Stale queued 92% must be purged", 0, queue.count())
            assertEquals("Only pre-flight GET may be sent — ZERO PUTs!", 1, server.requestCount)
            assertEquals("GET", server.takeRequest().method)
            assertEquals(ts(2000L), syncState.getState(doc)!!.lastRemote!!.timestamp)
            assertEquals(pct(1.0), syncState.getState(doc)!!.lastRemote!!.percentage)
            assertEquals(1, onyx.calls.size)
            assertEquals(pct(1.0), onyx.calls.single().first.percentage)
            assertEquals(ts(2000L), onyx.calls.single().first.timestamp)
        }
    }

    @Test
    fun preflightGetAllowsStrictlyNewerQueuedUpdateIncludingLowerPercentReread() {
        val queue = InMemoryUpdateQueueStore()
        val syncState = InMemoryProgressSyncStateStore()
        val onyx = RecordingOnyxLibrarySink()
        val docReread = hash("11111111111111111111111111111111")
        val docForward = hash("22222222222222222222222222222222")

        // Queued re-read: 15% at ts=3000 (newer than server's 100% at ts=2000)
        queue.enqueueOrReplace(
            document = docReread,
            requestBody = """{"document":"${docReread.value}","percentage":0.15,"progress":"/body/ch2/p[1]"}""",
            acceptHeader = GeneratedKosyncContract.ACCEPT_V1,
            contentType = "application/json",
            percentage = pct(0.15),
            eventTimestamp = ts(3000L),
            createdAt = EpochMillis(3_000_000L),
            initialError = "offline"
        )
        // Queued forward read: 95% at ts=3001 (newer than server's 92% at ts=2000)
        queue.enqueueOrReplace(
            document = docForward,
            requestBody = """{"document":"${docForward.value}","percentage":0.95,"progress":"/body/p[475]"}""",
            acceptHeader = GeneratedKosyncContract.ACCEPT_V1,
            contentType = "application/json",
            percentage = pct(0.95),
            eventTimestamp = ts(3001L),
            createdAt = EpochMillis(3_001_000L),
            initialError = "offline"
        )

        // Pre-flight GET + PUT for docReread
        server.enqueue(MockResponse().setResponseCode(200).setBody("""{"document":"${docReread.value}","percentage":1.0,"progress":"/body/p[500]","timestamp":2000}"""))
        server.enqueue(MockResponse().setResponseCode(200).setBody("""{"document":"${docReread.value}","timestamp":3000}"""))
        // Pre-flight GET + PUT for docForward
        server.enqueue(MockResponse().setResponseCode(200).setBody("""{"document":"${docForward.value}","percentage":0.92,"progress":"/body/p[460]","timestamp":2000}"""))
        server.enqueue(MockResponse().setResponseCode(200).setBody("""{"document":"${docForward.value}","timestamp":3001}"""))

        val status = InMemorySyncStatusRecorder()
        val cfg = provider()
        OkHttpUpstreamForwarder(cfg, nonTailnetEnsurer).use { forwarder ->
            val flusher = UpstreamQueueFlusher(cfg, status, queue, forwarder, syncState, onyx, flushLock = ReentrantLock())
            assertEquals(FlushOutcome.AllFlushed(2), flusher.flushAll(skipIfBusy = false))
            assertEquals(0, queue.count())
            assertEquals(4, server.requestCount)
            assertEquals("GET", server.takeRequest().method)
            val rereadPut = server.takeRequest()
            assertEquals("PUT", rereadPut.method)
            assertTrue(rereadPut.body.readUtf8().contains("0.15"))
            assertEquals("GET", server.takeRequest().method)
            val forwardPut = server.takeRequest()
            assertEquals("PUT", forwardPut.method)
            assertTrue(forwardPut.body.readUtf8().contains("0.95"))
        }
    }

    @Test
    fun failsExplicitlyWithoutDroppingWhenQueuedItemOrRemoteLacksUsableTimestamp() {
        val status = InMemorySyncStatusRecorder()
        val cfg = provider()
        val onyx = RecordingOnyxLibrarySink()
        val doc = hash("33333333333333333333333333333333")

        // 1. Queued item missing eventTimestamp -> NonRetryableFailure, ZERO requests, item kept
        val queueMissingLocal = InMemoryUpdateQueueStore()
        queueMissingLocal.enqueueOrReplace(
            document = doc,
            requestBody = """{"document":"${doc.value}","percentage":0.5}""",
            acceptHeader = GeneratedKosyncContract.ACCEPT_V1,
            contentType = "application/json",
            percentage = pct(0.5),
            eventTimestamp = null,
            createdAt = EpochMillis(500L),
            initialError = "legacy"
        )
        OkHttpUpstreamForwarder(cfg, nonTailnetEnsurer).use { forwarder ->
            val flusher = UpstreamQueueFlusher(
                cfg, status, queueMissingLocal, forwarder, InMemoryProgressSyncStateStore(), onyx, flushLock = ReentrantLock()
            )
            val res = flusher.flushAll(skipIfBusy = false)
            assertTrue(res is FlushOutcome.NonRetryableFailure)
            assertEquals(1, queueMissingLocal.count())
            assertEquals(0, server.requestCount)
            assertTrue(status.getStatus().lastError.contains("timestamp", ignoreCase = true))
        }

        // 2. Remote returns reading progress without timestamp -> NonRetryableFailure, ZERO PUTs, item kept
        val queueValid = InMemoryUpdateQueueStore()
        queueValid.enqueueOrReplace(
            document = doc,
            requestBody = """{"document":"${doc.value}","percentage":0.5}""",
            acceptHeader = GeneratedKosyncContract.ACCEPT_V1,
            contentType = "application/json",
            percentage = pct(0.5),
            eventTimestamp = ts(3000L),
            createdAt = EpochMillis(3_000_000L),
            initialError = "offline"
        )
        server.enqueue(MockResponse().setResponseCode(200).setBody("""{"document":"${doc.value}","percentage":1.0,"progress":"/body/p[500]"}"""))
        OkHttpUpstreamForwarder(cfg, nonTailnetEnsurer).use { forwarder ->
            val flusher = UpstreamQueueFlusher(
                cfg, status, queueValid, forwarder, InMemoryProgressSyncStateStore(), onyx, flushLock = ReentrantLock()
            )
            val res = flusher.flushAll(skipIfBusy = false)
            assertTrue(res is FlushOutcome.NonRetryableFailure)
            assertEquals(1, queueValid.count())
            assertEquals(1, server.requestCount)
            assertEquals("GET", server.takeRequest().method)
            assertTrue(status.getStatus().lastError.contains("timestamp", ignoreCase = true))
        }
    }

    @Test
    fun keepsQueuedProgressOn5xxAnd429AndNetworkErrorAndSignalsRetry() {
        val queue = InMemoryUpdateQueueStore()
        val syncState = InMemoryProgressSyncStateStore()
        val onyx = RecordingOnyxLibrarySink()
        queue.enqueueOrReplace(
            document = hash("doc1"),
            requestBody = """{"document":"doc1","percentage":0.4}""",
            acceptHeader = null,
            contentType = null,
            percentage = pct(0.4),
            eventTimestamp = ts(1000L),
            createdAt = EpochMillis(1_000_000L),
            initialError = "offline"
        )

        val status = InMemorySyncStatusRecorder()
        val cfg = provider()
        OkHttpUpstreamForwarder(cfg, nonTailnetEnsurer).use { forwarder ->
            val flusher = UpstreamQueueFlusher(cfg, status, queue, forwarder, syncState, onyx, flushLock = ReentrantLock())

            // 503 on pre-flight GET -> retryable
            server.enqueue(MockResponse().setResponseCode(503).setBody("Service Unavailable"))
            assertTrue(flusher.flushAll(skipIfBusy = false) is FlushOutcome.RetryableFailure)
            assertEquals(1, queue.count())
            assertEquals(1, queue.listPending().first().attemptCount)
            assertTrue(status.getStatus().lastError.contains("503"))

            // 200 {} on pre-flight GET, then 429 on PUT -> retryable
            server.enqueue(MockResponse().setResponseCode(200).setBody("{}"))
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
        OkHttpUpstreamForwarder(deadCfg, nonTailnetEnsurer).use { forwarder ->
            val flusher = UpstreamQueueFlusher(deadCfg, status, queue, forwarder, syncState, onyx, flushLock = ReentrantLock())
            val netResult = flusher.flushAll(skipIfBusy = false)
            assertTrue(netResult is FlushOutcome.RetryableFailure)
            assertTrue(status.getStatus().lastError.contains("unreachable"))
        }
    }

    @Test
    fun neverDropsProgressOn401AndDeliversAfterConfigCredentialsAreFixed() {
        val queue = InMemoryUpdateQueueStore()
        val syncState = InMemoryProgressSyncStateStore()
        val onyx = RecordingOnyxLibrarySink()
        queue.enqueueOrReplace(
            document = hash("doc1"),
            requestBody = """{"document":"doc1","percentage":0.4}""",
            acceptHeader = null,
            contentType = null,
            percentage = pct(0.4),
            eventTimestamp = ts(1000L),
            createdAt = EpochMillis(1_000_000L),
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
        OkHttpUpstreamForwarder(cfg, nonTailnetEnsurer).use { forwarder ->
            val flusher = UpstreamQueueFlusher(cfg, status, queue, forwarder, syncState, onyx, flushLock = ReentrantLock())

            server.enqueue(MockResponse().setResponseCode(401).setBody("Unauthorized"))
            val first = flusher.flushAll(skipIfBusy = false)
            assertTrue(first is FlushOutcome.NonRetryableFailure)
            assertEquals(1, queue.count())
            val firstSent = server.takeRequest()
            assertEquals("alice-typo", firstSent.getHeader(GeneratedKosyncContract.HEADER_USER))
            assertEquals("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", firstSent.getHeader(GeneratedKosyncContract.HEADER_KEY))

            configuredUser = "alice"
            configuredKey = defaultKey
            server.enqueue(MockResponse().setResponseCode(200).setBody("{}"))
            server.enqueue(MockResponse().setResponseCode(200).setBody("""{"document":"doc1","timestamp":1000}"""))
            val second = flusher.flushAll(skipIfBusy = false)
            assertTrue(second is FlushOutcome.AllFlushed)
            assertEquals(0, queue.count())
            val secondGet = server.takeRequest()
            assertEquals("GET", secondGet.method)
            val secondPut = server.takeRequest()
            assertEquals("PUT", secondPut.method)
            assertEquals("alice", secondPut.getHeader(GeneratedKosyncContract.HEADER_USER))
            assertEquals(defaultKey.hex, secondPut.getHeader(GeneratedKosyncContract.HEADER_KEY))
        }
    }

    @Test
    fun handlesEmptyQueueUnconfiguredUrlBusyLockAndDropsStaleQueuedItemsFromKnownRemote() {
        val queue = InMemoryUpdateQueueStore()
        val syncState = InMemoryProgressSyncStateStore()
        val onyx = RecordingOnyxLibrarySink()
        val status = InMemorySyncStatusRecorder()
        val lock = ReentrantLock()

        val cfg = provider()
        OkHttpUpstreamForwarder(cfg, nonTailnetEnsurer).use { forwarder ->
            val flusher = UpstreamQueueFlusher(cfg, status, queue, forwarder, syncState, onyx, flushLock = lock)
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

            // Queued item older than already-known remote timestamp is discarded WITHOUT hitting upstream
            syncState.recordRemote(
                ProgressSnapshot(
                    document = hash("doc1"),
                    progress = "/body/p[500]",
                    percentage = pct(1.0),
                    timestamp = ts(2000L),
                    rawBody = """{"document":"doc1","percentage":1.0,"progress":"/body/p[500]","timestamp":2000}"""
                )
            )
            queue.enqueueOrReplace(
                document = hash("doc1"),
                requestBody = """{"document":"doc1","percentage":0.92}""",
                acceptHeader = GeneratedKosyncContract.ACCEPT_V1,
                contentType = "application/json",
                percentage = pct(0.92),
                eventTimestamp = ts(1000L),
                createdAt = EpochMillis(1_000_000L),
                initialError = "offline"
            )
            val res = flusher.flushAll(skipIfBusy = false)
            assertEquals(FlushOutcome.AllFlushed(0), res)
            assertEquals(0, queue.count())
            assertEquals(0, server.requestCount)
            assertTrue(status.getStatus().lastError.contains("100%"))
        }

        // Unconfigured upstream URL returns NonRetryableFailure without sending
        queue.enqueueOrReplace(
            document = hash("doc2"),
            requestBody = """{"document":"doc2","percentage":0.5}""",
            acceptHeader = null,
            contentType = null,
            percentage = pct(0.5),
            eventTimestamp = ts(3000L),
            createdAt = EpochMillis(3_000_000L),
            initialError = "no url"
        )
        val noUrlCfg = provider(url = null)
        OkHttpUpstreamForwarder(noUrlCfg, nonTailnetEnsurer).use { forwarder ->
            val flusher = UpstreamQueueFlusher(noUrlCfg, status, queue, forwarder, syncState, onyx, flushLock = ReentrantLock())
            val res = flusher.flushAll(skipIfBusy = false)
            assertTrue(res is FlushOutcome.NonRetryableFailure)
            assertEquals(1, queue.count())
            assertTrue(status.getStatus().lastError.contains("not configured"))
        }
    }

    @Test
    fun flushesMetadataAndArbitraryUnknownFieldsByteForByte() {
        val queue = InMemoryUpdateQueueStore()
        val syncState = InMemoryProgressSyncStateStore()
        val onyx = RecordingOnyxLibrarySink()
        val rawBody = """{"document":"59d481d168cca6267322f150c5f6a2a3","progress":"/body/p[15]/text().0","percentage":0.65,"device":"Kobalt","device_id":"d1","metadata":{"filename":"Café/Dune.epub","title":"Dune","authors":"Frank Herbert"},"custom_extra":{"nested":[1,2.50,null],"flag":true}}"""
        queue.enqueueOrReplace(
            document = hash("59d481d168cca6267322f150c5f6a2a3"),
            requestBody = rawBody,
            acceptHeader = GeneratedKosyncContract.ACCEPT_V1,
            contentType = "application/json; charset=utf-8",
            percentage = pct(0.65),
            eventTimestamp = ts(1000L),
            createdAt = EpochMillis(1_000_000L),
            initialError = "offline"
        )
        server.enqueue(MockResponse().setResponseCode(404).setBody("""{"message":"No progress"}"""))
        server.enqueue(MockResponse().setResponseCode(200).setBody("""{"status":"progress updated"}"""))

        val status = InMemorySyncStatusRecorder()
        val cfg = provider()
        OkHttpUpstreamForwarder(cfg, nonTailnetEnsurer).use { forwarder ->
            val flusher = UpstreamQueueFlusher(cfg, status, queue, forwarder, syncState, onyx, flushLock = ReentrantLock())
            assertEquals(FlushOutcome.AllFlushed(1), flusher.flushAll(skipIfBusy = false))
            assertEquals("GET", server.takeRequest().method)
            val putReq = server.takeRequest()
            assertEquals("PUT", putReq.method)
            assertEquals(rawBody, putReq.body.readUtf8())
            assertEquals(pct(0.65), syncState.getState(hash("59d481d168cca6267322f150c5f6a2a3"))!!.lastRemote!!.percentage)
        }
    }

    @Test
    fun keepsQueuedUpdateForBackoffRetryWhenTailnetBudgetExpiresThenFlushesWhenTunnelRises() {
        val queue = InMemoryUpdateQueueStore()
        val syncState = InMemoryProgressSyncStateStore()
        val onyx = RecordingOnyxLibrarySink()
        val status = InMemorySyncStatusRecorder()
        val doc = hash("feedface0123456789abcdef01234567")
        val rawBody = """{"document":"${doc.value}","percentage":0.72}"""
        queue.enqueueOrReplace(
            document = doc,
            requestBody = rawBody,
            acceptHeader = GeneratedKosyncContract.ACCEPT_V1,
            contentType = "application/json",
            percentage = pct(0.72),
            eventTimestamp = ts(1000L),
            createdAt = EpochMillis(1_000_000L),
            initialError = "offline"
        )

        val tailnetCfg = provider(url = BaseUrl.parseOrNull("http://sync.tail1234.ts.net:${server.port}"))
        val loopbackDnsClient = OkHttpUpstreamForwarder.defaultClient().newBuilder()
            .dns(object : Dns {
                override fun lookup(hostname: String): List<InetAddress> =
                    listOf(InetAddress.getByName("127.0.0.1"))
            })
            .build()

        try {
            // 1. Tailnet bring-up times out -> item remains queued and flusher signals RetryableFailure
            var now = 0L
            val timedOutPolicy = TailnetConnectionPolicy(
                tunnelRequester = object : TailscaleTunnelRequester {
                    override fun currentVpnTransportState() = VpnTransportState.INACTIVE
                    override fun requestConnect() = TailscaleConnectRequestResult.Requested
                },
                reachabilityProbe = object : EndpointReachabilityProbe {
                    override fun probe(endpoint: ServerEndpoint, timeoutMs: Long): ReachabilityProbeResult {
                        now += timeoutMs
                        return ReachabilityProbeResult.Unreachable("tailscale starting")
                    }
                },
                budget = TailnetConnectionBudget(500L, 200L, 100L, 200L, 0.0),
                monotonicTimeMs = { now },
                sleeper = { now += it },
                jitterSource = { 0.0 },
                singleFlightLock = ReentrantLock()
            )
            OkHttpUpstreamForwarder(tailnetCfg, timedOutPolicy, client = loopbackDnsClient).use { forwarder ->
                val flusher = UpstreamQueueFlusher(tailnetCfg, status, queue, forwarder, syncState, onyx, flushLock = ReentrantLock())
                val res = flusher.flushAll(skipIfBusy = false)
                assertTrue("must retry rather than drop on tailnet timeout", res is FlushOutcome.RetryableFailure)
                assertEquals(1, queue.count())
                assertEquals(1, queue.listPending().single().attemptCount)
                assertTrue(status.getStatus().lastError.contains("tailscale starting"))
            }

            // 2. Subsequent retry brings tunnel up -> pre-flight GET + PUT flush and update syncState
            val connectingPolicy = TailnetConnectionPolicy(
                tunnelRequester = object : TailscaleTunnelRequester {
                    override fun currentVpnTransportState() = VpnTransportState.INACTIVE
                    override fun requestConnect() = TailscaleConnectRequestResult.Requested
                },
                reachabilityProbe = object : EndpointReachabilityProbe {
                    override fun probe(endpoint: ServerEndpoint, timeoutMs: Long) = ReachabilityProbeResult.Reachable
                },
                budget = TailnetConnectionBudget.DEFAULT,
                monotonicTimeMs = { 0L },
                sleeper = {},
                jitterSource = { 0.0 },
                singleFlightLock = ReentrantLock()
            )
            server.enqueue(MockResponse().setResponseCode(404).setBody("""{"message":"No progress"}"""))
            server.enqueue(MockResponse().setResponseCode(200).setBody("""{"document":"${doc.value}","timestamp":1000}"""))
            OkHttpUpstreamForwarder(tailnetCfg, connectingPolicy, client = loopbackDnsClient).use { forwarder ->
                val flusher = UpstreamQueueFlusher(tailnetCfg, status, queue, forwarder, syncState, onyx, flushLock = ReentrantLock())
                assertEquals(FlushOutcome.AllFlushed(1), flusher.flushAll(skipIfBusy = false))
                assertEquals(0, queue.count())
                assertEquals(pct(0.72), syncState.getState(doc)!!.lastRemote!!.percentage)
                assertEquals("GET", server.takeRequest().method)
                assertEquals(rawBody, server.takeRequest().body.readUtf8())
            }
        } finally {
            OkHttpUpstreamForwarder.shutdownClient(loopbackDnsClient)
        }
    }
}
