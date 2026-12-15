package com.booxkosync.bridge.live

import com.booxkosync.bridge.contract.GrimmoryContract
import com.booxkosync.bridge.data.BridgeConfig
import com.booxkosync.bridge.data.BridgeConfigProvider
import com.booxkosync.bridge.hash.PartialMd5Hasher
import com.booxkosync.bridge.kosync.AuthTestResult
import com.booxkosync.bridge.kosync.GeneratedKosyncContract
import com.booxkosync.bridge.kosync.KosyncProtocol
import com.booxkosync.bridge.kosync.OkHttpUpstreamForwarder
import com.booxkosync.bridge.onyx.OnyxLibrarySink
import com.booxkosync.bridge.onyx.OnyxWriteResult
import com.booxkosync.bridge.proxy.KosyncProxyEngine
import com.booxkosync.bridge.proxy.LoopbackProxyServer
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

        val kosyncUser = kosyncEnv["KOSYNC_USER"] ?: error("KOSYNC_USER missing")
        val kosyncPassword = kosyncEnv["KOSYNC_PASSWORD"] ?: error("KOSYNC_PASSWORD missing")
        val kosyncAuthKey = PartialMd5Hasher.md5Hex(kosyncPassword)

        val accountUser = lensEnv["GRIMMORY_USERNAME"] ?: error("GRIMMORY_USERNAME missing")
        val accountPassword = lensEnv["GRIMMORY_PASSWORD"] ?: error("GRIMMORY_PASSWORD missing")

        println("[LIVE] Target Grimmory root: $grimmoryRoot")
        println("[KOSYNC_CREDS] Loaded KOReader-sync user='$kosyncUser' (md5 length=${kosyncAuthKey.length})")
        println("[GRIMMORY_ACCOUNT_CREDS] Loaded Grimmory account user='$accountUser'")

        // ---------------------------------------------------------------------
        // 1. [KOSYNC_CREDS] Verify app's OkHttpUpstreamForwarder.verifyCredentials
        //    is strictly generic: canonical /api/koreader and pasted
        //    /api/koreader/users/auth succeed; wrong paths (/api/kosync,
        //    /api/v1, bare root) fail explicitly with zero brand rewriting.
        // ---------------------------------------------------------------------
        val canonicalRes = OkHttpUpstreamForwarder.verifyCredentials(
            baseUrl = canonicalKosyncUrl,
            username = kosyncUser,
            authKey = kosyncAuthKey
        )
        println("[KOSYNC_CREDS] verifyCredentials(canonical /api/koreader -> '$canonicalKosyncUrl') => $canonicalRes")
        check(canonicalRes is AuthTestResult.Success && canonicalRes.normalizedBaseUrl == null) {
            "[KOSYNC_CREDS] canonical verifyCredentials failed: $canonicalRes"
        }

        val pastedRes = OkHttpUpstreamForwarder.verifyCredentials(
            baseUrl = "$canonicalKosyncUrl/users/auth",
            username = kosyncUser,
            authKey = kosyncAuthKey
        )
        println("[KOSYNC_CREDS] verifyCredentials(pasted /users/auth -> '$canonicalKosyncUrl/users/auth') => $pastedRes")
        check(pastedRes is AuthTestResult.Success && pastedRes.normalizedBaseUrl == canonicalKosyncUrl) {
            "[KOSYNC_CREDS] pasted verifyCredentials failed: $pastedRes"
        }

        for ((label, wrongUrl, expectedToken) in listOf(
            Triple("wrong /api/kosync", "$grimmoryRoot/api/kosync", "401"),
            Triple("wrong /api/v1", "$grimmoryRoot/api/v1", "401"),
            Triple("bare root HTML", grimmoryRoot, "HTML instead of KOSync JSON")
        )) {
            val res = OkHttpUpstreamForwarder.verifyCredentials(
                baseUrl = wrongUrl,
                username = kosyncUser,
                authKey = kosyncAuthKey
            )
            println("[KOSYNC_CREDS] verifyCredentials($label -> '$wrongUrl') => $res")
            check(res is AuthTestResult.Failure) {
                "[KOSYNC_CREDS] Expected generic Failure for $label ($wrongUrl), got $res"
            }
            check(res.normalizedBaseUrl == null) {
                "[KOSYNC_CREDS] Must not rewrite $label, got normalizedBaseUrl=${res.normalizedBaseUrl}"
            }
            check(res.message.contains(expectedToken)) {
                "[KOSYNC_CREDS] Expected '$expectedToken' in diagnostic for $label: ${res.message}"
            }
            check(!res.message.contains(kosyncAuthKey)) {
                "[KOSYNC_CREDS] Auth key leaked in diagnostic!"
            }
        }

        // ---------------------------------------------------------------------
        // 2. [GRIMMORY_ACCOUNT_CREDS] Log in to native REST API and inspect
        //    KOReader user status + find a book with existing progress for
        //    non-destructive PUT/GET + native-API read-back verification.
        // ---------------------------------------------------------------------
        val nativeClient = OkHttpClient()
        val loginBody = JSONObject()
            .put("username", accountUser)
            .put("password", accountPassword)
            .toString()
        val accessToken = nativeClient.newCall(
            Request.Builder()
                .url("$grimmoryRoot/api/v1/auth/login")
                .post(loginBody.toRequestBody("application/json".toMediaType()))
                .build()
        ).execute().use { resp ->
            val text = resp.body?.string().orEmpty()
            check(resp.code == 200) {
                "[GRIMMORY_ACCOUNT_CREDS] Native login failed HTTP ${resp.code}: ${text.take(200)}"
            }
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

        val (koMeCode, koMeBody) = nativeGet("/api/v1/koreader-users/me")
        check(koMeCode == 200) { "[GRIMMORY_ACCOUNT_CREDS] GET /api/v1/koreader-users/me => HTTP $koMeCode" }
        val koMeJson = JSONObject(koMeBody)
        println(
            "[GRIMMORY_ACCOUNT_CREDS] GET /api/v1/koreader-users/me => HTTP 200 " +
                "(username='${koMeJson.optString("username")}', syncEnabled=${koMeJson.optBoolean("syncEnabled")})"
        )

        // Find the most-recently-read book with pre-existing koreaderProgress
        // (picking the most recent avoids reordering the owner's Recently Read list,
        // and using its exact existing percentage/progress avoids triggering
        // Hardcover sync or altering reading position).
        val (booksCode, booksBody) = nativeGet("/api/v1/books?withDescription=false")
        check(booksCode == 200) { "[GRIMMORY_ACCOUNT_CREDS] GET /api/v1/books => HTTP $booksCode" }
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
        println(
            "[GRIMMORY_ACCOUNT_CREDS] Inspected ${booksArr.length()} books; " +
                "selected most-recent book with koreaderProgress: id=$pickedBookId title='$pickedTitle' lastRead='$pickedLastRead'"
        )

        // Download the selected book's primary file to compute its partial-MD5
        // using the app's REAL PartialMd5Hasher (verifying hash compatibility
        // with Grimmory's FileFingerprint on a real library book).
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
                    check(resp.code == 200) {
                        "[GRIMMORY_ACCOUNT_CREDS] Download book $pickedBookId failed: HTTP ${resp.code}"
                    }
                    resp.body!!.byteStream().use { input ->
                        tmpFile.outputStream().use { output -> input.copyTo(output) }
                    }
                }
                targetBookHash = PartialMd5Hasher.computePartialMd5(tmpFile)
                println(
                    "[GRIMMORY_ACCOUNT_CREDS] Downloaded book id=$pickedBookId (${tmpFile.length()} bytes); " +
                        "PartialMd5Hasher.computePartialMd5 => $targetBookHash"
                )
            } finally {
                tmpFile.delete()
            }
        }

        // ---------------------------------------------------------------------
        // 3. [KOSYNC_CREDS] Start the app's REAL LoopbackProxyServer +
        //    KosyncProxyEngine + OkHttpUpstreamForwarder and exercise:
        //    - Local GET /users/auth with junk local creds
        //    - Upstream GET /syncs/progress/<zeroHash> (authenticated 404)
        //    - Upstream GET /syncs/progress/<realBookHash>
        //    - Non-destructive PUT + GET + Native API read-back + restore!
        // ---------------------------------------------------------------------
        val configProvider = object : BridgeConfigProvider {
            override fun getConfig() = BridgeConfig(
                upstreamUrl = canonicalKosyncUrl,
                username = kosyncUser,
                authKey = kosyncAuthKey,
                listenPort = 0,
                proxyEnabled = true,
                booxWhitelistConfirmed = true
            )
        }
        val onyxCalls = CopyOnWriteArrayList<KosyncProtocol.ProgressPayload>()
        val onyxSink = object : OnyxLibrarySink {
            override fun applyProgress(
                payload: KosyncProtocol.ProgressPayload,
                protectNewerLocal: Boolean
            ): OnyxWriteResult {
                onyxCalls.add(payload)
                return OnyxWriteResult.Unchanged("LiveTestBook", "/tmp/live-test")
            }
        }
        val scheduler = object : RetryScheduler {
            override fun scheduleRetry() {}
            override fun scheduleImmediateFlush() {}
        }
        val engine = KosyncProxyEngine(
            configProvider = configProvider,
            statusRecorder = InMemorySyncStatusRecorder(),
            onyxSink = onyxSink,
            queueStore = InMemoryUpdateQueueStore(),
            forwarder = OkHttpUpstreamForwarder(configProvider),
            retryScheduler = scheduler
        )
        val proxy = LoopbackProxyServer(requestedPort = 0, requestHandler = { engine.handle(it) })
        proxy.start()
        try {
            val localClient = OkHttpClient()
            fun proxyReq(path: String): Request.Builder = Request.Builder()
                .url("http://127.0.0.1:${proxy.actualPort}$path")
                .header("Accept", GeneratedKosyncContract.ACCEPT_V1)
                // Deliberately junk local credentials — proxy must accept locally
                // and authenticate upstream with [KOSYNC_CREDS].
                .header(GeneratedKosyncContract.HEADER_USER, "local-junk-reader")
                .header(GeneratedKosyncContract.HEADER_KEY, "5d41402abc4b2a76b9719d911017c592")

            // 3a. Local auth
            localClient.newCall(proxyReq("/users/auth").get().build()).execute().use { resp ->
                val body = resp.body?.string().orEmpty()
                println("[LOCAL_PROXY] GET /users/auth (junk local creds) => HTTP ${resp.code} body=$body")
                check(resp.code == 200 && body.contains("\"authorized\":\"OK\""))
            }

            // 3b. Authenticated unknown-book GET (404 proves auth + syncEnabled passed!)
            val zeroHash = "00000000000000000000000000000000"
            localClient.newCall(proxyReq("/syncs/progress/$zeroHash").get().build()).execute().use { resp ->
                val body = resp.body?.string().orEmpty()
                println("[KOSYNC_CREDS via PROXY] GET /syncs/progress/$zeroHash => HTTP ${resp.code} body=${body.take(180)}")
                check(resp.code == 404 && body.contains("Book not found")) {
                    "Expected authenticated 404 Book not found, got HTTP ${resp.code}: $body"
                }
            }

            // 3c. Verify real-book GET + non-destructive PUT + KOSync read-back
            //     + Grimmory native REST API read-back + exact restore!
            if (pickedBookId != null && targetBookHash != null) {
                val orig = localClient.newCall(proxyReq("/syncs/progress/$targetBookHash").get().build()).execute().use { resp ->
                    val body = resp.body?.string().orEmpty()
                    println("[KOSYNC_CREDS via PROXY] Initial GET /syncs/progress/$targetBookHash => HTTP ${resp.code} body=$body")
                    check(resp.code == 200) {
                        "[KOSYNC_CREDS via PROXY] Expected HTTP 200 for real book hash $targetBookHash, got ${resp.code}: $body"
                    }
                    JSONObject(body)
                }
                val origPct = orig.getDouble("percentage")
                val origProgress = orig.optString("progress").takeIf { !orig.isNull("progress") }
                val origDevice = orig.optString("device", "Grimmory")
                val origDeviceId = orig.optString("device_id", "Grimmory")

                val (beforeCode, beforeBody) = nativeGet("/api/v1/books/$pickedBookId")
                check(beforeCode == 200)
                val beforeNative = JSONObject(beforeBody)
                val beforeLastRead = beforeNative.optString("lastReadTime", "")
                println("[GRIMMORY_ACCOUNT_CREDS] Native BEFORE GET /api/v1/books/$pickedBookId => lastReadTime='$beforeLastRead' koreaderProgress=${beforeNative.opt("koreaderProgress")}")

                // Non-destructive PUT round-trip: identical percentage & progress
                // (so readStatus and Hardcover sync do not change), distinct device marker,
                // then immediately restored in finally{}.
                val markerDevice = "BooxBridge-v013-Verify"
                val markerDeviceId = "boox-bridge-verify-v013"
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
                        val body = resp.body?.string().orEmpty()
                        println("[KOSYNC_CREDS via PROXY] PUT /syncs/progress (marker device, same pct) => HTTP ${resp.code} body=$body")
                        check(resp.code == 200 && body.contains("progress updated")) {
                            "Expected HTTP 200 progress updated, got ${resp.code}: $body"
                        }
                    }

                    // Read back via KOSync proxy ([KOSYNC_CREDS])
                    localClient.newCall(proxyReq("/syncs/progress/$targetBookHash").get().build()).execute().use { resp ->
                        val body = resp.body?.string().orEmpty()
                        println("[KOSYNC_CREDS via PROXY] GET /syncs/progress/$targetBookHash (after PUT) => HTTP ${resp.code} body=$body")
                        check(resp.code == 200)
                        val afterKo = JSONObject(body)
                        check(afterKo.optString("device") == markerDevice) {
                            "Expected persisted device='$markerDevice', got '${afterKo.optString("device")}'"
                        }
                        check(afterKo.optString("device_id") == markerDeviceId) {
                            "Expected persisted device_id='$markerDeviceId', got '${afterKo.optString("device_id")}'"
                        }
                    }

                    // Read back via Grimmory native REST API ([GRIMMORY_ACCOUNT_CREDS])
                    val (afterCode, afterBody) = nativeGet("/api/v1/books/$pickedBookId")
                    check(afterCode == 200)
                    val afterNative = JSONObject(afterBody)
                    val afterLastRead = afterNative.optString("lastReadTime", "")
                    println("[GRIMMORY_ACCOUNT_CREDS] Native AFTER GET /api/v1/books/$pickedBookId => lastReadTime='$afterLastRead' koreaderProgress=${afterNative.opt("koreaderProgress")}")
                    check(afterLastRead.isNotEmpty() && afterLastRead != beforeLastRead) {
                        "Expected native lastReadTime to advance on server-side DB persistence (before='$beforeLastRead', after='$afterLastRead')"
                    }
                } finally {
                    // Restore exact original device metadata & progress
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
                    ).execute().use { resp ->
                        val body = resp.body?.string().orEmpty()
                        println("[KOSYNC_CREDS via PROXY] RESTORE PUT /syncs/progress => HTTP ${resp.code} body=$body")
                        check(resp.code == 200)
                    }
                }
            } else {
                println("[LIVE] Note: no book with pre-existing koreaderProgress found.")
            }

            println("[LIVE] ALL LIVE VERIFICATIONS PASSED! (onyxSink received ${onyxCalls.size} callback(s))")
        } finally {
            proxy.stop()
        }
    }
}
