package com.booxkosync.bridge.queue

import com.booxkosync.bridge.data.BridgeConfig
import com.booxkosync.bridge.data.BridgeConfigProvider
import com.booxkosync.bridge.data.SyncStatusRecorder
import com.booxkosync.bridge.data.SyncStatusSnapshot
import com.booxkosync.bridge.kosync.GeneratedKosyncContract
import com.booxkosync.bridge.kosync.OkHttpUpstreamForwarder
import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test

class InMemoryUpdateQueueStore : UpdateQueueStore {
    private var nextId = 1L
    private val items = mutableListOf<QueuedUpdate>()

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
        val doc = document.lowercase()
        if (doc.isNotBlank()) {
            items.removeAll { it.document == doc }
        }
        items.add(
            QueuedUpdate(
                id = nextId++,
                document = doc,
                requestBody = requestBody,
                acceptHeader = acceptHeader,
                contentType = contentType,
                percentage = percentage,
                createdAtMs = createdAtMs,
                attemptCount = 0,
                lastError = initialError
            )
        )
        return items.size
    }

    @Synchronized
    override fun listPending(): List<QueuedUpdate> = items.sortedWith(compareBy({ it.createdAtMs }, { it.id }))

    @Synchronized
    override fun findLatestForDocument(document: String): QueuedUpdate? {
        val doc = document.lowercase()
        return items.filter { it.document == doc }
            .maxWithOrNull(compareBy({ it.createdAtMs }, { it.id }))
    }

    @Synchronized
    override fun remove(id: Long): Int {
        items.removeAll { it.id == id }
        return items.size
    }

    @Synchronized
    override fun removeByDocument(document: String): Int {
        val doc = document.lowercase()
        items.removeAll { it.document == doc }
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

class InMemorySyncStatusRecorder : SyncStatusRecorder {
    private var lastSyncTimeMs: Long = 0L
    private var lastForwardedSummary: String = ""
    private var queuedCount: Int = 0
    private var lastError: String = ""

    override fun recordForwarded(timestampMs: Long, summary: String, queuedCount: Int) {
        lastSyncTimeMs = timestampMs
        lastForwardedSummary = summary
        this.queuedCount = queuedCount
        lastError = ""
    }

    override fun recordQueued(timestampMs: Long, summary: String, queuedCount: Int, error: String) {
        lastSyncTimeMs = timestampMs
        lastForwardedSummary = summary
        this.queuedCount = queuedCount
        lastError = error
    }

    override fun recordError(error: String, queuedCount: Int?) {
        lastError = error
        if (queuedCount != null) this.queuedCount = queuedCount
    }

    override fun updateQueuedCount(queuedCount: Int) {
        this.queuedCount = queuedCount
    }

    override fun getStatus(): SyncStatusSnapshot = SyncStatusSnapshot(
        lastSyncTimeMs = lastSyncTimeMs,
        lastForwardedSummary = lastForwardedSummary,
        queuedCount = queuedCount,
        lastError = lastError
    )
}

class UpstreamQueueFlusherTest {

    private lateinit var server: MockWebServer

    @Before
    fun setUp() {
        server = MockWebServer()
        server.start()
    }

    @After
    fun tearDown() {
        server.shutdown()
    }

    @Test
    fun coalescesUpdatesPerDocumentAndFlushesInOrder() {
        val queue = InMemoryUpdateQueueStore()
        queue.enqueueOrReplace(
            document = "doc1",
            requestBody = """{"document":"doc1","percentage":0.2}""",
            acceptHeader = GeneratedKosyncContract.ACCEPT_V1,
            contentType = "application/json",
            percentage = 0.2,
            createdAtMs = 1000L,
            initialError = "offline"
        )
        // Newer update for doc1 replaces older one
        val countAfterCoalesce = queue.enqueueOrReplace(
            document = "doc1",
            requestBody = """{"document":"doc1","percentage":0.5}""",
            acceptHeader = GeneratedKosyncContract.ACCEPT_V1,
            contentType = "application/json",
            percentage = 0.5,
            createdAtMs = 2000L,
            initialError = "offline"
        )
        assertEquals(1, countAfterCoalesce)

        // Different book stays queued alongside doc1
        val countWithTwo = queue.enqueueOrReplace(
            document = "doc2",
            requestBody = """{"document":"doc2","percentage":0.8}""",
            acceptHeader = GeneratedKosyncContract.ACCEPT_V1,
            contentType = "application/json",
            percentage = 0.8,
            createdAtMs = 3000L,
            initialError = "offline"
        )
        assertEquals(2, countWithTwo)

        server.enqueue(MockResponse().setResponseCode(200).setBody("""{"document":"doc1","timestamp":2}"""))
        server.enqueue(MockResponse().setResponseCode(200).setBody("""{"document":"doc2","timestamp":3}"""))

        val status = InMemorySyncStatusRecorder()
        val configProvider = object : BridgeConfigProvider {
            override fun getConfig() = BridgeConfig(
                upstreamUrl = server.url("").toString(),
                username = "alice",
                authKey = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                listenPort = 8080,
                proxyEnabled = true,
                booxWhitelistConfirmed = true
            )
        }

        val flusher = UpstreamQueueFlusher(
            configProvider = configProvider,
            statusRecorder = status,
            queueStore = queue,
            forwarder = OkHttpUpstreamForwarder(configProvider),
            clockMs = { 5000L }
        )

        val result = flusher.flushAll()
        assertTrue(result is FlushOutcome.AllFlushed)
        assertEquals(2, (result as FlushOutcome.AllFlushed).flushedCount)
        assertEquals(0, queue.count())
        assertEquals(0, status.getStatus().queuedCount)
        assertEquals("", status.getStatus().lastError)

        val req1 = server.takeRequest()
        assertEquals(GeneratedKosyncContract.PROGRESS_PUT_PATH, req1.path)
        assertEquals("""{"document":"doc1","percentage":0.5}""", req1.body.readUtf8())
        assertEquals("alice", req1.getHeader(GeneratedKosyncContract.HEADER_USER))
        assertEquals("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", req1.getHeader(GeneratedKosyncContract.HEADER_KEY))

        val req2 = server.takeRequest()
        assertEquals("""{"document":"doc2","percentage":0.8}""", req2.body.readUtf8())
    }

    @Test
    fun keepsQueuedProgressOn5xxAndSignalsRetry() {
        val queue = InMemoryUpdateQueueStore()
        queue.enqueueOrReplace(
            document = "doc1",
            requestBody = """{"document":"doc1","percentage":0.4}""",
            acceptHeader = null,
            contentType = null,
            percentage = 0.4,
            createdAtMs = 1000L,
            initialError = "offline"
        )

        server.enqueue(MockResponse().setResponseCode(503).setBody("Service Unavailable"))

        val status = InMemorySyncStatusRecorder()
        val configProvider = object : BridgeConfigProvider {
            override fun getConfig() = BridgeConfig(
                upstreamUrl = server.url("").toString(),
                username = "alice",
                authKey = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                listenPort = 8080,
                proxyEnabled = true,
                booxWhitelistConfirmed = true
            )
        }

        val flusher = UpstreamQueueFlusher(configProvider, status, queue, OkHttpUpstreamForwarder(configProvider))
        val result = flusher.flushAll()
        assertTrue(result is FlushOutcome.RetryableFailure)
        assertEquals(1, queue.count())
        assertEquals(1, queue.listPending().first().attemptCount)
        assertTrue(status.getStatus().lastError.contains("503"))
    }

    @Test
    fun neverDropsProgressOn401AndDeliversAfterConfigCredentialsAreFixed() {
        val queue = InMemoryUpdateQueueStore()
        queue.enqueueOrReplace(
            document = "doc1",
            requestBody = """{"document":"doc1","percentage":0.4}""",
            acceptHeader = null,
            contentType = null,
            percentage = 0.4,
            createdAtMs = 1000L,
            initialError = "offline"
        )

        var configuredUser = "alice-typo"
        var configuredKey = "badkey"
        val status = InMemorySyncStatusRecorder()
        val configProvider = object : BridgeConfigProvider {
            override fun getConfig() = BridgeConfig(
                upstreamUrl = server.url("").toString(),
                username = configuredUser,
                authKey = configuredKey,
                listenPort = 8080,
                proxyEnabled = true,
                booxWhitelistConfirmed = true
            )
        }
        val flusher = UpstreamQueueFlusher(configProvider, status, queue, OkHttpUpstreamForwarder(configProvider))

        // First flush fails with 401 -> item stays queued
        server.enqueue(MockResponse().setResponseCode(401).setBody("Unauthorized"))
        val first = flusher.flushAll()
        assertTrue(first is FlushOutcome.NonRetryableFailure)
        assertEquals(1, queue.count())
        val firstSent = server.takeRequest()
        assertEquals("alice-typo", firstSent.getHeader(GeneratedKosyncContract.HEADER_USER))
        assertEquals("badkey", firstSent.getHeader(GeneratedKosyncContract.HEADER_KEY))

        // Owner fixes credentials in Bridge settings -> next flush uses the new config
        configuredUser = "alice"
        configuredKey = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
        server.enqueue(MockResponse().setResponseCode(200).setBody("""{"document":"doc1","timestamp":10}"""))
        val second = flusher.flushAll()
        assertTrue(second is FlushOutcome.AllFlushed)
        assertEquals(0, queue.count())
        val secondSent = server.takeRequest()
        assertEquals("alice", secondSent.getHeader(GeneratedKosyncContract.HEADER_USER))
        assertEquals("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", secondSent.getHeader(GeneratedKosyncContract.HEADER_KEY))
    }
}
