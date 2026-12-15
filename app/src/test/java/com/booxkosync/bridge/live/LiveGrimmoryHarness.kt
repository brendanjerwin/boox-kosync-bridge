package com.booxkosync.bridge.live

import com.booxkosync.bridge.contract.GrimmoryContract
import com.booxkosync.bridge.data.BridgeConfig
import com.booxkosync.bridge.data.BridgeConfigProvider
import com.booxkosync.bridge.domain.BaseUrl
import com.booxkosync.bridge.domain.KosyncAuthKey
import com.booxkosync.bridge.domain.ListenPort
import com.booxkosync.bridge.hash.PartialMd5Hasher
import com.booxkosync.bridge.kosync.AuthTestResult
import com.booxkosync.bridge.kosync.GeneratedKosyncContract
import com.booxkosync.bridge.kosync.KosyncProtocol
import com.booxkosync.bridge.kosync.OkHttpUpstreamForwarder
import com.booxkosync.bridge.onyx.OnyxLibrarySink
import com.booxkosync.bridge.onyx.OnyxWriteResult
import com.booxkosync.bridge.proxy.KosyncProxyEngine
import com.booxkosync.bridge.proxy.LoopbackProxyServer
import com.booxkosync.bridge.queue.InMemoryProgressBaselineStore
import com.booxkosync.bridge.queue.InMemorySyncStatusRecorder
import com.booxkosync.bridge.queue.InMemoryUpdateQueueStore
import com.booxkosync.bridge.queue.RetryScheduler
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import org.json.JSONArray
import org.json.JSONObject
import java.io.File
import java.util.concurrent.CopyOnWriteArrayList

/**
 * Opt-in live verification harness (NOT a JUnit @Test — never runs in CI).
 *
 * Exercises the app's REAL production classes ([KosyncProtocol],
 * [OkHttpUpstreamForwarder], [LoopbackProxyServer], [KosyncProxyEngine])
 * against a live Grimmory server using two strictly separated credential sets:
 *
 *  - `[KOSYNC_CREDS]`: KOReader-sync credentials from `$KOSYNC_CREDS_FILE`
 *    (keys `KOSYNC_USER`, `KOSYNC_PASSWORD`), used ONLY on `/api/koreader/...`
 *    via `x-auth-user` / `x-auth-key`.
 *  - `[GRIMMORY_ACCOUNT_CREDS]`: Grimmory account credentials from `$GRIMMORY_ACCOUNT_ENV_FILE`
 *    (keys `GRIMMORY_BASE_URL`, `GRIMMORY_USERNAME`, `GRIMMORY_PASSWORD`), used ONLY on
 *    Grimmory's native REST API (`/api/v1/...`) via JWT Bearer auth to read back
 *    server-side persisted state.
 *
 * Security: NEVER prints any password, MD5 auth key, or JWT token.
 */
object LiveGrimmoryHarness {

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
        val home = System.getProperty("user.home")
        val kosyncEnv = parseEnvFile(File(System.getenv("KOSYNC_CREDS_FILE") ?: "kosync-creds.env"))
        val lensEnv = parseEnvFile(File(System.getenv("GRIMMORY_ACCOUNT_ENV_FILE") ?: "grimmory-account.env"))

        val grimmoryRoot = lensEnv["GRIMMORY_BASE_URL"]?.trim()?.trimEnd('/')
            ?: error("GRIMMORY_BASE_URL missing in $GRIMMORY_ACCOUNT_ENV_FILE")
        val canonicalKosyncUrl = "$grimmoryRoot${GrimmoryContract.ROUTE_PREFIX}"
        val canonicalBaseUrl = requireNotNull(BaseUrl.parseOrNull(canonicalKosyncUrl))

        val kosyncUser = kosyncEnv["KOSYNC_USER"] ?: error("KOSYNC_USER missing")
        val kosyncPassword = kosyncEnv["KOSYNC_PASSWORD"] ?: error("KOSYNC_PASSWORD missing")
        val kosyncAuthKey = KosyncAuthKey.fromPlaintextPassword(kosyncPassword)

        val accountUser = lensEnv["GRIMMORY_USERNAME"] ?: error("GRIMMORY_USERNAME missing")
        val accountPassword = lensEnv["GRIMMORY_PASSWORD"] ?: error("GRIMMORY_PASSWORD missing")

        println("[LIVE] Target Grimmory root: $grimmoryRoot")
        println("[KOSYNC_CREDS] Loaded KOReader-sync user='$kosyncUser' (key=$kosyncAuthKey)")
        println("[GRIMMORY_ACCOUNT_CREDS] Loaded Grimmory account user='$accountUser'")

        // 1. [KOSYNC_CREDS] Verify strictly generic verifyCredentials behavior
        val canonicalRes = OkHttpUpstreamForwarder.verifyCredentials(canonicalKosyncUrl, kosyncUser, kosyncAuthKey)
        println("[KOSYNC_CREDS] verifyCredentials(canonical) => $canonicalRes")
        check(canonicalRes is AuthTestResult.Success && canonicalRes.normalizedBaseUrl == null)

        val pastedRes = OkHttpUpstreamForwarder.verifyCredentials("$canonicalKosyncUrl/users/auth", kosyncUser, kosyncAuthKey)
        println("[KOSYNC_CREDS] verifyCredentials(pasted /users/auth) => $pastedRes")
        check(pastedRes is AuthTestResult.Success && pastedRes.normalizedBaseUrl == canonicalBaseUrl)

        for ((label, wrongUrl, expectedToken) in listOf(
            Triple("wrong /api/kosync", "$grimmoryRoot/api/kosync", "401"),
            Triple("wrong /api/v1", "$grimmoryRoot/api/v1", "401"),
            Triple("bare root HTML", grimmoryRoot, "HTML instead of KOSync JSON")
        )) {
            val res = OkHttpUpstreamForwarder.verifyCredentials(wrongUrl, kosyncUser, kosyncAuthKey)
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

        // 3. [KOSYNC_CREDS] Real LoopbackProxyServer + KosyncProxyEngine + forward-only regression guard live test
        val configProvider = object : BridgeConfigProvider {
            override fun getConfig() = BridgeConfig(
                upstreamUrl = canonicalBaseUrl,
                username = kosyncUser,
                authKey = kosyncAuthKey,
                listenPort = ListenPort.ephemeral(),
                proxyEnabled = true,
                booxWhitelistConfirmed = true
            )
        }
        val onyxCalls = CopyOnWriteArrayList<KosyncProtocol.ProgressPayload>()
        val onyxSink = object : OnyxLibrarySink {
            override fun applyProgress(payload: KosyncProtocol.ProgressPayload, protectNewerLocal: Boolean): OnyxWriteResult {
                onyxCalls.add(payload)
                return OnyxWriteResult.Unchanged("LiveTestBook", "/tmp/live-test")
            }
        }
        val scheduler = object : RetryScheduler {
            override fun scheduleRetry() {}
            override fun scheduleImmediateFlush() {}
        }
        val statusRecorder = InMemorySyncStatusRecorder()
        val baselineStore = InMemoryProgressBaselineStore()
        OkHttpUpstreamForwarder(configProvider).use { forwarder ->
            val engine = KosyncProxyEngine(
                configProvider = configProvider,
                statusRecorder = statusRecorder,
                onyxSink = onyxSink,
                queueStore = InMemoryUpdateQueueStore(),
                forwarder = forwarder,
                retryScheduler = scheduler,
                baselineStore = baselineStore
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

                    // Verify live regression guard: pushing 0% after pulling origPct is DROPPED locally!
                    if (origPct > 0.0) {
                        val zeroRegression = JSONObject()
                            .put("document", targetBookHash)
                            .put("percentage", 0.0)
                            .put("progress", "/body/DocFragment[1]/body/p[1]")
                            .put("device", "ShouldBeDropped")
                            .put("device_id", "drop-test")
                            .toString()
                        localClient.newCall(
                            proxyReq("/syncs/progress")
                                .put(zeroRegression.toRequestBody("application/json".toMediaType()))
                                .build()
                        ).execute().use { resp ->
                            check(resp.code == 200 && resp.header("X-Boox-KOSync-Dropped") == "regression")
                            println("[LOCAL_PROXY] 0% regression PUT cleanly dropped (header=regression, lastError='${statusRecorder.getStatus().lastError}')")
                        }
                    }

                    val (beforeCode, beforeBody) = nativeGet("/api/v1/books/$pickedBookId")
                    check(beforeCode == 200)
                    val beforeLastRead = JSONObject(beforeBody).optString("lastReadTime", "")

                    val markerDevice = "BooxBridge-v014-Verify"
                    val markerDeviceId = "boox-bridge-verify-v014"
                    val verifyPayload = JSONObject()
                        .put("document", targetBookHash)
                        .put("percentage", origPct)
                        .put("device", markerDevice)
                        .put("device_id", markerDeviceId)
                        .apply { if (origProgress != null) put("progress", origProgress) }
                        .toString()

                    try {
                        localClient.newCall(
                            proxyReq("/syncs/progress")
                                .put(verifyPayload.toRequestBody("application/json".toMediaType()))
                                .build()
                        ).execute().use { resp ->
                            check(resp.code == 200 && resp.body!!.string().contains("progress updated"))
                        }

                        localClient.newCall(proxyReq("/syncs/progress/$targetBookHash").get().build()).execute().use { resp ->
                            check(resp.code == 200)
                            val afterKo = JSONObject(resp.body!!.string())
                            check(afterKo.optString("device") == markerDevice)
                        }

                        val (afterCode, afterBody) = nativeGet("/api/v1/books/$pickedBookId")
                        check(afterCode == 200)
                        val afterLastRead = JSONObject(afterBody).optString("lastReadTime", "")
                        println("[GRIMMORY_ACCOUNT_CREDS] Native lastReadTime advanced '$beforeLastRead' -> '$afterLastRead'")
                        check(afterLastRead.isNotEmpty() && afterLastRead != beforeLastRead)
                    } finally {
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
                        println("[KOSYNC_CREDS via PROXY] Restored exact original progress metadata.")
                    }
                }
                println("[LIVE] ALL LIVE VERIFICATIONS PASSED! (onyxSink callbacks=${onyxCalls.size})")
            } finally {
                proxy.stop()
            }
        }
    }
}
