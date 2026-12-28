package com.booxkosync.bridge.live

import com.booxkosync.bridge.contract.GrimmoryContract
import com.booxkosync.bridge.contract.KosyncMetadataContract
import com.booxkosync.bridge.data.BridgeConfig
import com.booxkosync.bridge.data.BridgeConfigProvider
import com.booxkosync.bridge.domain.BaseUrl
import com.booxkosync.bridge.domain.EnsureTailnetOutcome
import com.booxkosync.bridge.domain.EpochMillis
import com.booxkosync.bridge.domain.EpochSeconds
import com.booxkosync.bridge.domain.KosyncAuthKey
import com.booxkosync.bridge.domain.ListenPort
import com.booxkosync.bridge.domain.TailnetAddress
import com.booxkosync.bridge.domain.TailnetConnectionEnsurer
import com.booxkosync.bridge.hash.PartialMd5Hasher
import com.booxkosync.bridge.kosync.AuthTestResult
import com.booxkosync.bridge.kosync.GeneratedKosyncContract
import com.booxkosync.bridge.kosync.KosyncProtocol
import com.booxkosync.bridge.kosync.OkHttpUpstreamForwarder
import com.booxkosync.bridge.onyx.OnyxLibrarySink
import com.booxkosync.bridge.onyx.OnyxWriteResult
import com.booxkosync.bridge.proxy.KosyncProxyEngine
import com.booxkosync.bridge.proxy.LoopbackProxyServer
import com.booxkosync.bridge.queue.FlushOutcome
import com.booxkosync.bridge.queue.InMemoryProgressSyncStateStore
import com.booxkosync.bridge.queue.InMemorySyncStatusRecorder
import com.booxkosync.bridge.queue.InMemoryUpdateQueueStore
import com.booxkosync.bridge.queue.RetryScheduler
import com.booxkosync.bridge.queue.UpstreamQueueFlusher
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import okio.Buffer
import org.json.JSONArray
import org.json.JSONObject
import java.io.File
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.locks.ReentrantLock

/**
 * Opt-in live verification harness (NOT a JUnit @Test — never runs in CI).
 *
 * Exercises the app's REAL production classes ([KosyncProtocol],
 * [OkHttpUpstreamForwarder], [LoopbackProxyServer], [KosyncProxyEngine])
 * against a live self-hosted Grimmory server using two strictly separated
 * credential sets provided via local env files (never committed):
 *
 *  - `[KOSYNC_CREDS]`: KOReader-sync credentials from the file pointed to by
 *    env var `KOSYNC_CREDS_FILE` (or direct env vars `KOSYNC_USER`,
 *    `KOSYNC_PASSWORD`), used ONLY on `/api/koreader/...` via
 *    `x-auth-user` / `x-auth-key`.
 *  - `[GRIMMORY_ACCOUNT_CREDS]`: Grimmory account credentials from the file
 *    pointed to by env var `GRIMMORY_ACCOUNT_ENV_FILE` (or direct env vars
 *    `GRIMMORY_BASE_URL`, `GRIMMORY_USERNAME`, `GRIMMORY_PASSWORD`), used ONLY
 *    on Grimmory's native REST API (`/api/v1/...`) via JWT Bearer auth to read
 *    back server-side persisted state.
 *
 * Security: NEVER prints any password, MD5 auth key, or JWT token.
 */
object LiveGrimmoryHarness {

    private fun loadEnvMap(fileEnvVar: String): Map<String, String> {
        val filePath = System.getenv(fileEnvVar)?.trim().takeUnless { it.isNullOrEmpty() }
            ?: return emptyMap()
        return parseEnvFile(File(filePath))
    }

    private fun parseEnvFile(file: File): Map<String, String> {
        require(file.exists() && file.isFile) { "Missing env file: ${file.absolutePath}" }
        val out = LinkedHashMap<String, String>()
        file.readLines(Charsets.UTF_8).forEach { raw ->
            var line = raw.trim()
            if (line.isEmpty() || line.startsWith("#")) return@forEach
            if (line.startsWith("export ")) line = line.removePrefix("export ").trim()
            val eq = line.indexOf('=')
            if (eq <= 0) return@forEach
            val key = line.substring(0, eq).trim()
            var value = line.substring(eq + 1).trim()
            if (value.length >= 2 && value.first() == value.last() && (value.first() == '"' || value.first() == '\'')) {
                value = value.substring(1, value.length - 1)
            }
            out[key] = value
        }
        return out
    }

    @JvmStatic
    fun main(args: Array<String>) {
        val kosyncEnv = loadEnvMap("KOSYNC_CREDS_FILE")
        val accountEnv = loadEnvMap("GRIMMORY_ACCOUNT_ENV_FILE")

        fun requireSetting(map: Map<String, String>, key: String, fileVar: String): String =
            map[key]?.takeIf { it.isNotBlank() }
                ?: System.getenv(key)?.takeIf { it.isNotBlank() }
                ?: error("$key missing (set $fileVar=/path/to/env or export $key)")

        val grimmoryRoot = requireSetting(accountEnv, "GRIMMORY_BASE_URL", "GRIMMORY_ACCOUNT_ENV_FILE")
            .trim()
            .trimEnd('/')
        val canonicalKosyncUrl = "$grimmoryRoot${GrimmoryContract.ROUTE_PREFIX}"
        val canonicalBaseUrl = requireNotNull(BaseUrl.parseOrNull(canonicalKosyncUrl))

        val kosyncUser = requireSetting(kosyncEnv, "KOSYNC_USER", "KOSYNC_CREDS_FILE")
        val kosyncPassword = requireSetting(kosyncEnv, "KOSYNC_PASSWORD", "KOSYNC_CREDS_FILE")
        val kosyncAuthKey = KosyncAuthKey.fromPlaintextPassword(kosyncPassword)

        val accountUser = requireSetting(accountEnv, "GRIMMORY_USERNAME", "GRIMMORY_ACCOUNT_ENV_FILE")
        val accountPassword = requireSetting(accountEnv, "GRIMMORY_PASSWORD", "GRIMMORY_ACCOUNT_ENV_FILE")

        println("[LIVE] Target Grimmory root: $grimmoryRoot")
        println("[KOSYNC_CREDS] Loaded KOReader-sync user='$kosyncUser' (key=$kosyncAuthKey)")
        println("[GRIMMORY_ACCOUNT_CREDS] Loaded Grimmory account user='$accountUser'")

        // Desktop JVM harness runs outside Android where the host manages any Tailscale tunnel.
        val hostTailnetEnsurer = object : TailnetConnectionEnsurer {
            override fun ensureConnection(baseUrl: BaseUrl): EnsureTailnetOutcome =
                if (TailnetAddress.isTailnet(baseUrl)) {
                    EnsureTailnetOutcome.AlreadyConnected
                } else {
                    EnsureTailnetOutcome.NotTailnet
                }
        }

        // 1. [KOSYNC_CREDS] Verify strictly generic verifyCredentials behavior
        val canonicalRes = OkHttpUpstreamForwarder.verifyCredentials(canonicalKosyncUrl, kosyncUser, kosyncAuthKey, hostTailnetEnsurer)
        println("[KOSYNC_CREDS] verifyCredentials(canonical) => $canonicalRes")
        check(canonicalRes is AuthTestResult.Success && canonicalRes.normalizedBaseUrl == null)

        val pastedRes = OkHttpUpstreamForwarder.verifyCredentials("$canonicalKosyncUrl/users/auth", kosyncUser, kosyncAuthKey, hostTailnetEnsurer)
        println("[KOSYNC_CREDS] verifyCredentials(pasted /users/auth) => $pastedRes")
        check(pastedRes is AuthTestResult.Success && pastedRes.normalizedBaseUrl == canonicalBaseUrl)

        for ((label, wrongUrl, expectedToken) in listOf(
            Triple("wrong /api/kosync", "$grimmoryRoot/api/kosync", "401"),
            Triple("wrong /api/v1", "$grimmoryRoot/api/v1", "401"),
            Triple("bare root HTML", grimmoryRoot, "HTML instead of KOSync JSON")
        )) {
            val res = OkHttpUpstreamForwarder.verifyCredentials(wrongUrl, kosyncUser, kosyncAuthKey, hostTailnetEnsurer)
            println("[KOSYNC_CREDS] verifyCredentials($label) => $res")
            check(res is AuthTestResult.Failure && res.normalizedBaseUrl == null && res.message.contains(expectedToken))
            check(!res.message.contains(kosyncAuthKey.hex))
        }

        // 2. [GRIMMORY_ACCOUNT_CREDS] Native REST API login & read-back setup
        val nativeClient = OkHttpClient()
        val loginBody = JSONObject().put("username", accountUser).put("password", accountPassword).toString()
        val accessToken = nativeClient.newCall(
            Request.Builder()
                .url("$grimmoryRoot/api/v1/auth/login")
                .post(loginBody.toRequestBody("application/json".toMediaType()))
                .build()
        ).execute().use { resp ->
            val text = resp.body?.string().orEmpty()
            check(resp.code == 200) { "[GRIMMORY_ACCOUNT_CREDS] Native login failed HTTP ${resp.code}" }
            JSONObject(text).getString("accessToken")
        }
        println("[GRIMMORY_ACCOUNT_CREDS] Native /api/v1/auth/login => HTTP 200 (JWT acquired)")

        fun nativeGet(path: String): Pair<Int, String> {
            return nativeClient.newCall(
                Request.Builder()
                    .url("$grimmoryRoot$path")
                    .header("Authorization", "Bearer $accessToken")
                    .get()
                    .build()
            ).execute().use { resp -> resp.code to (resp.body?.string().orEmpty()) }
        }

        val (booksCode, booksBody) = nativeGet("/api/v1/books?withDescription=false")
        check(booksCode == 200)
        val booksArr = JSONArray(booksBody)
        var pickedBookId: Long? = null
        var pickedTitle = ""
        var pickedLastRead = ""
        for (i in 0 until booksArr.length()) {
            val b = booksArr.optJSONObject(i) ?: continue
            if (b.isNull("koreaderProgress")) continue
            val lastRead = b.optString("lastReadTime", "")
            val id = b.optLong("id", -1L)
            if (id <= 0) continue
            if (pickedBookId == null || lastRead > pickedLastRead) {
                pickedBookId = id
                pickedTitle = b.optJSONObject("metadata")?.optString("title", "book#$id") ?: "book#$id"
                pickedLastRead = lastRead
            }
        }

        var targetBookHash: String? = null
        if (pickedBookId != null) {
            val tmpFile = File.createTempFile("grimmory-live-book-", ".bin")
            try {
                nativeClient.newCall(
                    Request.Builder()
                        .url("$grimmoryRoot/api/v1/books/$pickedBookId/download")
                        .header("Authorization", "Bearer $accessToken")
                        .get()
                        .build()
                ).execute().use { resp ->
                    check(resp.code == 200)
                    resp.body!!.byteStream().use { input ->
                        tmpFile.outputStream().use { output -> input.copyTo(output) }
                    }
                }
                targetBookHash = PartialMd5Hasher.computePartialMd5(tmpFile).value
                println("[GRIMMORY_ACCOUNT_CREDS] Book id=$pickedBookId title='$pickedTitle' partialMd5=$targetBookHash")
            } finally {
                tmpFile.delete()
            }
        }

        // 3. [KOSYNC_CREDS] Real LoopbackProxyServer + KosyncProxyEngine + forward-only guard
        //    + live metadata pass-through (direct PUT + offline queue replay) with wire-capture
        val activeUpstreamUrl = AtomicReference<BaseUrl?>(canonicalBaseUrl)
        val configProvider = object : BridgeConfigProvider {
            override fun getConfig() = BridgeConfig(
                upstreamUrl = activeUpstreamUrl.get(),
                username = kosyncUser,
                authKey = kosyncAuthKey,
                listenPort = ListenPort.ephemeral(),
                proxyEnabled = true,
                booxWhitelistConfirmed = true
            )
        }
        val capturedUpstreamPuts = CopyOnWriteArrayList<String>()
        val wireInspectClient = OkHttpUpstreamForwarder.defaultClient().newBuilder()
            .addInterceptor { chain ->
                val req = chain.request()
                if (req.method == "PUT" && req.body != null) {
                    val buf = Buffer()
                    req.body!!.writeTo(buf)
                    capturedUpstreamPuts.add(buf.readUtf8())
                }
                chain.proceed(req)
            }
            .build()
        val onyxCalls = CopyOnWriteArrayList<KosyncProtocol.ProgressPayload>()
        val onyxSink = object : OnyxLibrarySink {
            override fun applyProgress(payload: KosyncProtocol.ProgressPayload, lastSyncedTimestamp: EpochSeconds?): OnyxWriteResult {
                onyxCalls.add(payload)
                return OnyxWriteResult.Unchanged("LiveTestBook", "/tmp/live-test")
            }
        }
        val scheduler = object : RetryScheduler {
            override fun scheduleRetry() {}
            override fun scheduleImmediateFlush() {}
        }
        val queueStore = InMemoryUpdateQueueStore()
        val statusRecorder = InMemorySyncStatusRecorder()
        val syncStateStore = InMemoryProgressSyncStateStore()
        val flushLock = ReentrantLock()
        try {
            OkHttpUpstreamForwarder(configProvider, hostTailnetEnsurer, client = wireInspectClient).use { forwarder ->
                val engine = KosyncProxyEngine(
                    configProvider = configProvider,
                    statusRecorder = statusRecorder,
                    onyxSink = onyxSink,
                    queueStore = queueStore,
                    forwarder = forwarder,
                    retryScheduler = scheduler,
                    syncStateStore = syncStateStore,
                    flushLock = flushLock
                )
                val proxy = LoopbackProxyServer(requestedPort = ListenPort.ephemeral(), requestHandler = { engine.handle(it) })
                proxy.start()
                try {
                    val port = checkNotNull(proxy.actualPort)
                    val localClient = OkHttpClient()
                    fun proxyReq(path: String): Request.Builder = Request.Builder()
                        .url("http://127.0.0.1:$port$path")
                        .header("Accept", GeneratedKosyncContract.ACCEPT_V1)
                        .header(GeneratedKosyncContract.HEADER_USER, "local-junk-reader")
                        .header(GeneratedKosyncContract.HEADER_KEY, "5d41402abc4b2a76b9719d911017c592")

                    localClient.newCall(proxyReq("/users/auth").get().build()).execute().use { resp ->
                        check(resp.code == 200 && resp.body!!.string().contains("\"authorized\":\"OK\""))
                    }

                    val zeroHash = "00000000000000000000000000000000"
                    localClient.newCall(proxyReq("/syncs/progress/$zeroHash").get().build()).execute().use { resp ->
                        val body = resp.body!!.string()
                        check(resp.code == 404 && body.contains("Book not found"))
                    }

                    if (pickedBookId != null && targetBookHash != null) {
                        val orig = localClient.newCall(proxyReq("/syncs/progress/$targetBookHash").get().build()).execute().use { resp ->
                            check(resp.code == 200)
                            JSONObject(resp.body!!.string())
                        }
                        val origPct = orig.getDouble("percentage")
                        val origProgress = orig.optString("progress").takeIf { !orig.isNull("progress") }
                        val origDevice = orig.optString("device", "Grimmory")
                        val origDeviceId = orig.optString("device_id", "Grimmory")

                        // Verify live timestamp guard: pushing an older timestamped PUT after pulling orig is DROPPED locally!
                        val origTs = orig.optLong("timestamp", 0L)
                        if (origTs > 60L) {
                            val stalePut = JSONObject()
                                .put("document", targetBookHash)
                                .put("percentage", 0.0)
                                .put("progress", "/body/DocFragment[1]/body/p[1]")
                                .put("timestamp", origTs - 60L)
                                .put("device", "ShouldBeDropped")
                                .put("device_id", "drop-test")
                                .put(
                                    KosyncMetadataContract.METADATA_FIELD,
                                    JSONObject()
                                        .put("filename", "StaleDrop.epub")
                                        .put("title", "Should Not Forward")
                                        .put("authors", "Drop Test")
                                )
                                .toString()
                            localClient.newCall(
                                proxyReq("/syncs/progress")
                                    .put(stalePut.toRequestBody("application/json".toMediaType()))
                                    .build()
                            ).execute().use { resp ->
                                check(resp.code == 200 && resp.header("X-Boox-KOSync-Dropped") == "stale")
                                println("[LOCAL_PROXY] Stale timestamped PUT cleanly dropped (header=stale, lastError='${statusRecorder.getStatus().lastError}')")
                            }
                            check(capturedUpstreamPuts.isEmpty()) { "Dropped stale PUT must never reach upstream" }
                        }

                        val (beforeCode, beforeBody) = nativeGet("/api/v1/books/$pickedBookId")
                        check(beforeCode == 200)
                        val beforeBookJson = JSONObject(beforeBody)
                        val beforeLastRead = beforeBookJson.optString("lastReadTime", "")
                        val beforeNativeTitle = beforeBookJson.optJSONObject("metadata")?.optString("title", "") ?: ""

                        val probeMarker = "BooxBridge-v015-MetaProbe"
                        val directDevice = "BooxBridge-v015-DirectMeta"
                        val directDeviceId = "boox-bridge-v015-direct"
                        val directMetaPayload = buildString {
                            append("{\"document\":\"").append(targetBookHash).append("\"")
                            if (origProgress != null) {
                                append(",\"progress\":").append(JSONObject.quote(origProgress))
                            }
                            append(",\"percentage\":").append(origPct)
                            append(",\"device\":\"").append(directDevice).append("\"")
                            append(",\"device_id\":\"").append(directDeviceId).append("\"")
                            append(",\"metadata\":{\"filename\":\"$probeMarker.epub\",\"title\":\"$probeMarker-Title\",\"authors\":\"$probeMarker-Author\"}")
                            append(",\"x_bridge_opaque_probe\":{\"version\":\"0.1.5\",\"tags\":[\"opaque\",\"a/b\"]}}")
                        }

                        try {
                            // 3a. Direct live metadata-bearing PUT -> real Grimmory
                            localClient.newCall(
                                proxyReq("/syncs/progress")
                                    .put(directMetaPayload.toRequestBody("application/json; charset=utf-8".toMediaType()))
                                    .build()
                            ).execute().use { resp ->
                                val body = resp.body!!.string()
                                check(resp.code == 200 && body.contains("progress updated")) {
                                    "[KOSYNC_CREDS] Direct metadata PUT failed: HTTP ${resp.code} $body"
                                }
                            }
                            check(capturedUpstreamPuts.last() == directMetaPayload) {
                                "Wire bytes leaving OkHttpUpstreamForwarder differed from local direct PUT!"
                            }
                            println("[KOSYNC_CREDS via PROXY] Direct metadata+unknown-field PUT delivered byte-for-byte -> HTTP 200")

                            // Read back via [KOSYNC_CREDS] GET /syncs/progress/{hash}
                            localClient.newCall(proxyReq("/syncs/progress/$targetBookHash").get().build()).execute().use { resp ->
                                check(resp.code == 200)
                                val afterKoRaw = resp.body!!.string()
                                val afterKo = JSONObject(afterKoRaw)
                                check(afterKo.optString("device") == directDevice) {
                                    "Expected device='$directDevice', got '${afterKo.optString("device")}'"
                                }
                                val koHasMeta = afterKo.has(KosyncMetadataContract.METADATA_FIELD)
                                val koHasProbe = afterKo.has("x_bridge_opaque_probe")
                                println("[KOSYNC_CREDS] GET read-back device='${afterKo.optString("device")}' hasMetadata=$koHasMeta hasOpaqueProbe=$koHasProbe")
                                check(koHasMeta == GrimmoryContract.GET_EMITS_METADATA)
                                check(!koHasProbe)
                            }

                            // Read back via [GRIMMORY_ACCOUNT_CREDS] native REST API GET /api/v1/books/{id}
                            val (afterDirectCode, afterDirectBody) = nativeGet("/api/v1/books/$pickedBookId")
                            check(afterDirectCode == 200)
                            val afterDirectJson = JSONObject(afterDirectBody)
                            val afterDirectLastRead = afterDirectJson.optString("lastReadTime", "")
                            val afterDirectNativeTitle = afterDirectJson.optJSONObject("metadata")?.optString("title", "") ?: ""
                            val nativeContainsProbe = afterDirectBody.contains(probeMarker)
                            println("[GRIMMORY_ACCOUNT_CREDS] Native read-back after direct PUT: lastReadTime '$beforeLastRead' -> '$afterDirectLastRead', nativeTitleUnchanged=${afterDirectNativeTitle == beforeNativeTitle}, probeStoredInNativeBook=$nativeContainsProbe")
                            check(afterDirectLastRead.isNotEmpty() && afterDirectLastRead != beforeLastRead)
                            check(afterDirectNativeTitle == beforeNativeTitle)
                            check(!nativeContainsProbe) { "Grimmory unexpectedly persisted probe metadata into native book record!" }

                            // 3b. Offline-queued metadata-bearing PUT -> queued GET fallback -> UpstreamQueueFlusher replay -> real Grimmory
                            Thread.sleep(1100L) // ensure ISO-second lastReadTime advances distinctly
                            val queuedDevice = "BooxBridge-v015-QueuedMeta"
                            val queuedDeviceId = "boox-bridge-v015-queued"
                            val queuedMetaPayload = buildString {
                                append("{\"document\":\"").append(targetBookHash).append("\"")
                                if (origProgress != null) {
                                    append(",\"progress\":").append(JSONObject.quote(origProgress))
                                }
                                append(",\"percentage\":").append(origPct)
                                append(",\"device\":\"").append(queuedDevice).append("\"")
                                append(",\"device_id\":\"").append(queuedDeviceId).append("\"")
                                append(",\"metadata\":{\"filename\":\"$probeMarker-Queued.epub\",\"title\":\"$probeMarker-QueuedTitle\"}")
                                append(",\"x_queued_opaque\":true}")
                            }

                            // Temporarily simulate offline (unconfigured upstream URL) so the proxy queues durably
                            activeUpstreamUrl.set(null)
                            localClient.newCall(
                                proxyReq("/syncs/progress")
                                    .put(queuedMetaPayload.toRequestBody("application/json; charset=utf-8".toMediaType()))
                                    .build()
                            ).execute().use { resp ->
                                check(resp.code == 200 && resp.header("X-Boox-KOSync-Queued") == "true")
                            }
                            check(queueStore.count() == 1)

                            // Verify queued GET fallback preserves metadata + unknown fields byte-for-byte
                            localClient.newCall(proxyReq("/syncs/progress/$targetBookHash").get().build()).execute().use { resp ->
                                check(resp.code == 200 && resp.header("X-Boox-KOSync-From-Queue") == "true")
                                val fallbackBody = resp.body!!.string()
                                check(fallbackBody.startsWith(queuedMetaPayload.removeSuffix("}") + ",\"timestamp\":")) {
                                    "Queued GET fallback altered queued metadata bytes: $fallbackBody"
                                }
                                println("[LOCAL_PROXY] Queued GET fallback preserved metadata+unknown fields byte-for-byte")
                            }

                            // Restore upstream URL and flush via real UpstreamQueueFlusher -> real Grimmory
                            activeUpstreamUrl.set(canonicalBaseUrl)
                            val flushRes = UpstreamQueueFlusher(
                                configProvider = configProvider,
                                statusRecorder = statusRecorder,
                                queueStore = queueStore,
                                forwarder = forwarder,
                                syncStateStore = syncStateStore,
                                onyxSink = onyxSink,
                                clock = { EpochMillis.now() },
                                flushLock = flushLock
                            ).flushAll(skipIfBusy = false)
                            check(flushRes == FlushOutcome.AllFlushed(1)) { "Expected AllFlushed(1), got $flushRes" }
                            check(capturedUpstreamPuts.last() == queuedMetaPayload) {
                                "Wire bytes replayed by UpstreamQueueFlusher differed from original queued PUT!"
                            }
                            println("[KOSYNC_CREDS via FLUSHER] Offline-queued metadata PUT replayed byte-for-byte -> HTTP 200")

                            // Read back queued replay via [KOSYNC_CREDS] + [GRIMMORY_ACCOUNT_CREDS]
                            localClient.newCall(proxyReq("/syncs/progress/$targetBookHash").get().build()).execute().use { resp ->
                                check(resp.code == 200)
                                val afterQ = JSONObject(resp.body!!.string())
                                check(afterQ.optString("device") == queuedDevice)
                                check(!afterQ.has(KosyncMetadataContract.METADATA_FIELD))
                                check(!afterQ.has("x_queued_opaque"))
                            }
                            val (afterQueuedCode, afterQueuedBody) = nativeGet("/api/v1/books/$pickedBookId")
                            check(afterQueuedCode == 200)
                            val afterQueuedLastRead = JSONObject(afterQueuedBody).optString("lastReadTime", "")
                            println("[GRIMMORY_ACCOUNT_CREDS] Native read-back after queued replay: lastReadTime '$afterDirectLastRead' -> '$afterQueuedLastRead', probeStored=${afterQueuedBody.contains(probeMarker)}")
                            check(afterQueuedLastRead.isNotEmpty() && afterQueuedLastRead != afterDirectLastRead)
                            check(!afterQueuedBody.contains(probeMarker))
                        } finally {
                            activeUpstreamUrl.set(canonicalBaseUrl)
                            val restorePayload = JSONObject()
                                .put("document", targetBookHash)
                                .put("percentage", origPct)
                                .put("device", origDevice)
                                .put("device_id", origDeviceId)
                                .apply { if (origProgress != null) put("progress", origProgress) }
                                .toString()
                            localClient.newCall(
                                proxyReq("/syncs/progress")
                                    .put(restorePayload.toRequestBody("application/json".toMediaType()))
                                    .build()
                            ).execute().use { resp -> check(resp.code == 200) }

                            // Prove verbatim restore via BOTH [KOSYNC_CREDS] and [GRIMMORY_ACCOUNT_CREDS]
                            localClient.newCall(proxyReq("/syncs/progress/$targetBookHash").get().build()).execute().use { resp ->
                                check(resp.code == 200)
                                val restoredKo = JSONObject(resp.body!!.string())
                                check(restoredKo.optString("device") == origDevice) { "Restore device mismatch" }
                                check(restoredKo.optString("device_id") == origDeviceId) { "Restore device_id mismatch" }
                                check(kotlin.math.abs(restoredKo.getDouble("percentage") - origPct) < 1e-5) { "Restore percentage mismatch" }
                                val restoredProg = restoredKo.optString("progress").takeIf { !restoredKo.isNull("progress") }
                                check(restoredProg == origProgress) { "Restore progress mismatch" }
                                println("[KOSYNC_CREDS] Verified verbatim restore: device='$origDevice', device_id='$origDeviceId', pct=$origPct")
                            }
                            val (restoredNativeCode, restoredNativeBody) = nativeGet("/api/v1/books/$pickedBookId")
                            check(restoredNativeCode == 200)
                            val restoredNativeTitle = JSONObject(restoredNativeBody).optJSONObject("metadata")?.optString("title", "") ?: ""
                            check(restoredNativeTitle == beforeNativeTitle && !restoredNativeBody.contains(probeMarker))
                            println("[GRIMMORY_ACCOUNT_CREDS] Verified native book intact after restore (title='$restoredNativeTitle').")
                        }
                    }
                    println("[LIVE] ALL LIVE VERIFICATIONS PASSED! (onyxSink callbacks=${onyxCalls.size})")
                } finally {
                    proxy.stop()
                }
            }
        } finally {
            OkHttpUpstreamForwarder.shutdownClient(wireInspectClient)
        }
    }
}
