# Codebase Hardening Review (v0.1.3 → v0.1.4)

Date: 2026-12-15. Scope: Full-repository audit of Boox KOSync Bridge (`v0.1.3`,
commit `97c975c`) covering correctness, error handling, resource management,
concurrency, Android lifecycle, security invariants, DRY, domain typing, test
coverage, test quality, and Android Lint.

Standing invariants preserved throughout (zero regressions permitted):
- **Generic-only URL handling** (zero server-brand discovery, rewriting, or hints)
- **Accept-any local auth on loopback (`127.0.0.1` only)**; compile-time credential isolation so local credentials remain unrepresentable in upstream transport types
- **Closed 5-endpoint KOSync surface** (no generic passthrough)
- **Kobalt-matching percentage truncation** (`0.895 → 89`, `0.8999 → 89`, `0.90 → 90`)
- **Raw-body forwarding** (unknown fields preserved verbatim on direct and queued PUTs)
- **Forward-only progress baseline guard** ("only ever go forwards from what was recently pulled": per-document persisted baseline blocks PUT regressions and stale queued GET fallbacks, with zero silent `0.0` parse defaults)

---

## 1. Baseline Measurements (on unmodified v0.1.3)

### 1.1 JaCoCo Unit Test Coverage (50/50 tests passing)

| Scope | Line Coverage | Branch Coverage | Instruction Coverage |
|---|---|---|---|
| **Repository Total** | **833 / 1,927 (43.2%)** | **391 / 1,052 (37.2%)** | **4,630 / 10,625 (43.6%)** |
| **Pure-JVM Core Subset** (7 files) | **804 / 943 (85.3%)** | **390 / 670 (58.2%)** | **4,462 / 5,491 (81.3%)** |

Per-file baseline breakdown:

| File | Lines | Branches | Instructions |
|---|---|---|---|
| `PartialMd5Hasher.kt` | 43 / 44 (97.7%) | 9 / 12 (75.0%) | 252 / 260 (96.9%) |
| `KosyncProtocol.kt` | 167 / 180 (92.8%) | 141 / 218 (64.7%) | 1,139 / 1,264 (90.1%) |
| `HttpWireCodec.kt` | 137 / 153 (89.5%) | 68 / 116 (58.6%) | 806 / 966 (83.4%) |
| `UpstreamQueueFlusher.kt` | 56 / 67 (83.6%) | 18 / 26 (69.2%) | 298 / 380 (78.4%) |
| `UpstreamKosyncClient.kt` | 162 / 195 (83.1%) | 76 / 142 (53.5%) | 901 / 1,164 (77.4%) |
| `LoopbackProxyServer.kt` | 66 / 82 (80.5%) | 12 / 40 (30.0%) | 340 / 518 (65.6%) |
| `KosyncProxyEngine.kt` | 173 / 222 (77.9%) | 66 / 116 (56.9%) | 726 / 939 (77.3%) |
| `ConfigStore.kt` | 13 / 70 (18.6%) | 1 / 22 (4.5%) | 77 / 363 (21.2%) |
| `PendingUpdateStore.kt` | 10 / 109 (9.2%) | 0 / 38 (0.0%) | 60 / 587 (10.2%) |
| `BookHashCacheDb.kt` | 6 / 186 (3.2%) | 0 / 102 (0.0%) | 31 / 959 (3.2%) |
| `OnyxMetadataStore.kt` | 0 / 104 (0.0%) | 0 / 32 (0.0%) | 0 / 602 (0.0%) |
| `UpstreamFlushWorker.kt` | 0 / 39 (0.0%) | 0 / 4 (0.0%) | 0 / 195 (0.0%) |
| `KosyncProxyService.kt` | 0 / 164 (0.0%) | 0 / 52 (0.0%) | 0 / 809 (0.0%) |
| `BootReceiver.kt` | 0 / 16 (0.0%) | 0 / 16 (0.0%) | 0 / 150 (0.0%) |
| `MainActivity.kt` | 0 / 296 (0.0%) | 0 / 116 (0.0%) | 0 / 1,469 (0.0%) |

### 1.2 Android Lint Baseline (`./gradlew lintDebug`)

**0 errors, 77 warnings:**
- `HardcodedText` (36) — `activity_main.xml`
- `UseKtx` (12) — `ConfigStore.kt`, `MainActivity.kt`, `OnyxMetadataStore.kt`
- `SetTextI18n` (9) — `MainActivity.kt`
- `GradleDependency` (4) — `app/build.gradle.kts` (`compileSdk`, `core-ktx`, `appcompat`, `work-runtime-ktx`)
- `NewerVersionAvailable` (4) — `app/build.gradle.kts` (`okhttp`, `kotlinx-coroutines-android` [unused!], `mockwebserver`, `org.json`)
- `Autofill` (4) — `activity_main.xml`
- `UnusedResources` (2) — `colors.xml` (`eink_border`, `eink_surface_muted`)
- `OldTargetApi` (1) — `targetSdk = 33`
- `AndroidGradlePluginVersion` (1) — Gradle wrapper `8.14` vs `8.14.9`
- `DataExtractionRules` (1) — `AndroidManifest.xml`
- `ObsoleteSdkInt` (1) — `res/mipmap-anydpi-v26`
- `Overdraw` (1) — `activity_main.xml` root background
- `MonochromeLauncherIcon` (1) — `ic_launcher.xml`

---

## 2. Findings & Dispositions

| ID | Severity | Area | Summary | Disposition |
|---|---|---|---|---|
| **F-00** | **CRITICAL** | Correctness / Data Loss (Live Incident) | **Same-device progress regression (0% start-of-book push) overwrote upstream reading position.** Verified on-device and in Kobalt source (`nicoverbruggen/kobalt @ 288a2bdb`, `src/sync/kosync_progress.cpp:76-95`, `Reconciler::observe` + `src/sync/sync_coordinator.cpp:372-401`): Kobalt DOES pull first, but `Reconciler::observe` compares opaque position strings, never percentages, and only returns `Action::Choose` when `remote.deviceId != deviceId`. When stored remote progress (e.g., `89%`) was previously pushed by the SAME Kobalt device, opening the book via the Android launcher started a fresh session at book start (`0%`), skipped `Choose`, and returned `Action::Upload` — pushing `0%` over `PUT /syncs/progress`. The Bridge had a `<= 0.0` check only in `mapPercentageToOnyx`, so it forwarded `0%` verbatim upstream (showing `"Last forwarded: 0%"`), wiping upstream progress. | **Fix now (Finding #1 — make class impossible)** — Implement a persisted per-document forward-only baseline (`ProgressBaselineStore` backed by SQLite table `progress_baselines`, schema v3, surviving app restarts and reboots): baseline = high-water `ProgressFraction` recently pulled (GET 200 served) or forwarded (PUT 2xx). Any PUT with `percentage < baseline` (with `0% < 89%` as the extreme instance) is dropped without forwarding, queueing, or writing Onyx, recorded visibly in `lastError` with both percentages (`0% < baseline 89%`), and safely acked with the contract-proven `200 {"document":...,"timestamp":...}` (`X-Boox-KOSync-Dropped: regression`) so Kobalt/KOReader never error-loop. Apply the same baseline check to queued GET fallbacks (never serve below baseline) and `UpstreamQueueFlusher` replays. Audit parse path so missing/invalid percentages produce explicit `null` — never silent `0.0` defaults. |
| **F-01** | **HIGH** | Concurrency / SQLite | Multiple `SqlitePendingUpdateStore` instances compete on the same SQLite file without WAL or process-wide locking; concurrent piggyback flush (`KosyncProxyEngine`) and `UpstreamFlushWorker` can race, duplicate upstream PUTs, and clobber newer live progress. | **Fix now** — Process-wide singleton `SqlitePendingUpdateStore.getInstance(context)` with WAL mode; dedicated mutual-exclusion lock (`FlushCoordinator`) serializing all queue drains across live piggyback + WorkManager; verify no stale item races a live PUT. |
| **F-02** | **HIGH** | Concurrency / Lifecycle / Security | (1) `KosyncProxyService.startServer` `onFatalError` clears global `isRunning`/`activePort` unconditionally even after `ACTION_RESTART` swapped in a new server. (2) `LoopbackProxyServer.acceptLoop` `finally` can flip a restarted run's `running` flag if `join(1000)` times out. (3) Unbounded `LinkedBlockingQueue` in worker pool allows local OOM. (4) 500 error JSON built via string interpolation (`"""{"message":"... ${t.message}"}"""`) breaks JSON on `\`, `\n`, control chars. | **Fix now** — Per-run `AtomicBoolean` generation guard + identity check `if (server === newServer)` in service; bounded worker queue (`ArrayBlockingQueue(32)`) returning 503 on saturation; `JSONObject`-backed `KosyncProtocol.jsonMessage(...)` everywhere. |
| **F-03** | **HIGH** | Correctness / HTTP Wire Codec | `HttpWireCodec` defects: (1) case-sensitive header map allows duplicate/smuggled `Content-Length` variants; (2) `readChunkedBody` accepts negative hex chunk sizes (throws `NegativeArraySizeException` -> 500 instead of clean parse error); (3) `out.size() + chunkSize > MAX_BODY_BYTES` overflows 32-bit int on large hex sizes; (4) malformed HTTP requests get silent socket close instead of `400`/`413`; (5) unbuffered byte-by-byte `input.read()` causes 1 syscall/byte; (6) `response.statusMessage` not sanitized for CRLF; (7) `LocalHttpRequest`/`LocalHttpResponse`/`UpstreamRequest`/`UpstreamOutcome.HttpResponse` are `data class`es holding `ByteArray` without content-based `equals`/`hashCode`. | **Fix now** — Normalize header keys to lowercase, guard negative/overflow chunk sizes, introduce typed `HttpParseException(statusCode, message)` returning clean HTTP 400/413 JSON responses, wrap socket `InputStream` in `BufferedInputStream`, sanitize `statusMessage` CRLF, implement proper `equals`/`hashCode` on all `ByteArray` data classes. |
| **F-04** | **HIGH** | Correctness / Queue Durability | Unparseable PUT bodies queue under magic string `"unknown"`, causing unrelated malformed PUTs to overwrite each other and collide with lookups. Real `SqlitePendingUpdateStore` (including v1 → v2 migration!) has 0% test coverage. | **Fix now** — Replace raw `document: String` with nullable `BookHash?` in `QueuedUpdate`/`UpdateQueueStore` (coalesce only when `bookHash != null`; never use magic `"unknown"` key); add real SQLite tests (via Robolectric) verifying schema v1 → v2 non-destructive migration and durability. |
| **F-05** | **MEDIUM** | Correctness / Testability / Onyx | `OnyxBookSyncWriter` has 3.2% line / 0% branch coverage due to tight coupling to concrete Android classes; `refreshEntryIfStale` clobbers a previously valid cached `binaryMd5` with `null` when storage permission is transiently absent; `OnyxMetadataStore.updateBookProgress` uses magic `-1` sentinel instead of a sealed result type; cursor mapping is duplicated across two query methods. | **Fix now** — Extract `OnyxMetadataRepository` & `BookHashCache` interfaces + `OnyxUpdateOutcome` sealed type (`Updated`, `NotFound`, `Failed`); preserve valid cached `binaryMd5` when permission is missing unless file stat changed; deduplicate `Cursor.toOnyxBookRecord()`; add comprehensive JVM unit tests for `OnyxBookSyncWriter`. |
| **F-06** | **MEDIUM** | Domain Types | Raw primitives (`Double`, `Int`, `Long`, `String`) at boundaries allow fraction-vs-percent confusion, seconds-vs-millis confusion, unvalidated path traversal segments, magic status ints `0/1/2`, unnormalized URLs, and passing plaintext passwords where MD5 `authKey` is expected. | **Fix now** — Introduce `com.booxkosync.bridge.domain` value types: `BookHash`, `WireBookHash`, `ProgressFraction`, `WholePercent`, `OnyxReadingStatus`, `EpochSeconds`, `EpochMillis`, `BaseUrl` (+ sealed `BaseUrlParseResult`), `ListenPort`, `DeviceId`, `KosyncAuthKey`. Wire across production boundaries so unit/credential/format confusion is a compile error. |
| **F-07** | **MEDIUM** | DRY / Maintainability | Duplicated logic in 7 places: (1) JSON optional field extraction in `KosyncProtocol`; (2) queued-GET fallback response construction (3× in `KosyncProxyEngine`); (3) `enqueueAndAck` call-site boilerplate (4× in `KosyncProxyEngine`); (4) transient/auth HTTP status predicates duplicated across `KosyncProxyEngine` and `UpstreamQueueFlusher`; (5) `Cursor -> OnyxBookRecord` mapping in `OnyxMetadataStore`; (6) `CREATE TABLE` DDL in `SqlitePendingUpdateStore`; (7) `LocalHttpResponse` coupled to `OkHttpUpstreamForwarder.defaultReasonPhrase`; (8) password hint refresh in `MainActivity`. | **Fix now** — Centralize every single duplication cleanly with single sources of truth. |
| **F-08** | **MEDIUM** | Resource / Lifecycle | `UpstreamFlushWorker` creates a new `OkHttpClient` (dispatcher threads + connection pool) per run and never shuts it down; `KosyncProxyService.onDestroy` does not close its `OkHttpUpstreamForwarder` client pool; `MainActivity.checkOnyxProviderAsync` does not guard `isFinishing || isDestroyed`; `MainActivity` executor submission unguarded against post-`onDestroy` rejection; `MainActivity`/`BootReceiver` open and close transient SQLite helpers competing with service. | **Fix now** — Implement `Closeable` on `OkHttpUpstreamForwarder` (evicts connection pool + shuts down owned dispatcher when not shared) and close in `UpstreamFlushWorker.finally` and `KosyncProxyService.onDestroy`; guard `MainActivity` UI callbacks and executor shutdown; use singleton SQLite stores everywhere. |
| **F-09** | **MEDIUM** | Test Quality & Coverage Gaps | Total coverage is 43.2% lines / 37.2% branches; core JVM branches are only 58.2%. Zero tests on `SqlitePendingUpdateStore` (including v1→v2 migration), `OnyxBookSyncWriter`, `BookHashCacheDb`, `ConfigStore`, `BootReceiver`, and thin coverage on `HttpWireCodec`, `LoopbackProxyServer`, `UpstreamKosyncClient` failure matrix, `KosyncProxyEngine` branches, and `UpstreamQueueFlusher` failure matrix. Existing test audit: tests verify counterparty contracts (no v0.1.0-style buggy-spec assertions), except `GrimmoryContractTest.verifyCredentialsWithPlaintextPasswordFails` passed plaintext into `authKey` (becomes compile-time prevented by `KosyncAuthKey` — split into `KosyncAuthKey.parseHex` rejection + raw wire test against stub). | **Fix now** — Add Robolectric for real SQLite/SharedPreferences/BroadcastReceiver unit tests + pure-JVM tests for `OnyxBookSyncWriter`, `DomainTypes`, `HttpWireCodec`, `LoopbackProxyServer`, `KosyncProtocol`, `UpstreamKosyncClient`, `KosyncProxyEngine`, `UpstreamQueueFlusher`, `PartialMd5Hasher`. |
| **F-10** | **LOW** | Build / Dependencies / Lint | Unused `kotlinx-coroutines-android:1.8.1` dependency inflates APK; 77 Android Lint warnings (67 actionable code/resource warnings, 10 SDK/version-upgrade advisories). | **Fix now (all 67 code/resource warnings + remove unused coroutines)**; **Defer (10 SDK/version-upgrade advisories)** — see Section 4 for explicit reasons. Wire `lintDebug` and `jacocoTestReport` into CI. |
| **F-11** | **LOW** | Security / Manifest | `android:usesCleartextTraffic="true"` allows cleartext HTTP globally. | **Defer / Keep by design** — Required for loopback `http://127.0.0.1` and legitimate self-hosted LAN/Tailscale HTTP KOSync servers (UI explicitly warns `"(Note: cleartext HTTP)"`). |

### Behavior Changes Introduced by Fixes
Every intentional runtime behavior change is minimal and directly driven by a finding above:
1. **Persisted forward-only per-document progress baseline (F-00, CRITICAL):**
   - On every served upstream `GET /syncs/progress/{doc}` (200 with parsed `percentage`) and every successful upstream `PUT /syncs/progress` (2xx live or flushed), the proxy persists `max(existing, percentage)` in SQLite (`progress_baselines`, schema v3).
   - On `PUT /syncs/progress`, if a baseline exists for the document and `percentage < baseline` (including `0% < 89%`), the PUT is dropped — never forwarded, never queued, never written to Onyx — recorded visibly in `lastError` with both percentages (`Dropped progress regression (...): 0% < baseline 89%`), and safely acknowledged with `HTTP 200 {"document":...,"timestamp":...}` (`X-Boox-KOSync-Dropped: regression`), which KOReader, Kobalt Qt (`acknowledgesProgress`), and Kobalt Android `KosyncWork` all accept without error-looping.
   - A PUT for a document with **no prior baseline** (first sync of a new book) is forwarded normally and establishes the baseline on 2xx.
   - Queued GET fallbacks and `UpstreamQueueFlusher` replays never serve or send a queued payload whose percentage is below the document's baseline (stale/regressed queued rows are purged and recorded).
   - **Legitimate re-read disposition (explicit product contract):** If a reader genuinely restarts a previously read book from page 1 on the Boox, local reading in Kobalt/KOReader is completely unaffected (dropped PUTs are cleanly acknowledged without errors). Upstream progress remains protected at the persisted baseline (with the dropped regression noted in Bridge status) until local reading advances past the baseline, at which point sync resumes automatically. An explicit per-book "Reset baseline" UI control can be added in a future release if re-reads need upstream rewind, rather than silently permitting unguarded regressions.
2. **Malformed HTTP requests on loopback (F-03):** Instead of silently closing the TCP socket on invalid HTTP syntax, invalid `Content-Length`, negative/overflow chunk size, or oversized headers/body, `LoopbackProxyServer` now returns an explicit `400 Bad Request` or `413 Payload Too Large` JSON response before closing.
3. **Saturated local worker queue (F-02):** If >32 simultaneous loopback requests pile up behind 4 busy workers, excess connections receive `503 Service Unavailable` cleanly instead of growing memory unboundedly.
4. **Onyx cache preservation on transient permission loss (F-05):** `OnyxBookSyncWriter.refreshEntryIfStale` no longer overwrites a previously valid cached `binaryMd5` with `null` when storage permission is temporarily unavailable and file stat hasn't changed.
5. **Android backup/transfer hardening (F-10):** Added `res/xml/data_extraction_rules.xml` explicitly disabling Android 12+ cloud backup and device-to-device transfer so stored `x-auth-key` hashes never leave the device.

---

## 3. Codebase-Wide Defaults Audit ("Defaults are never the right answer")

Inventory of **24** places across `app/src/main/java/` where code previously
substituted a value when the real one was missing, unknown, or invalid:
**15 removed / eliminated structurally**, **9 kept with explicit justification**.

| ID | Location | Previous Default / Fallback | Disposition | Rationale / Structural Replacement |
|---|---|---|---|---|
| **D-01** | `KosyncProtocol.parseProgressPayload` | Potential silent `0.0` / `0L` defaults on missing/invalid JSON fields | **Removed** | Strict `has(k) && !isNull(k)` type-checked helpers returning `null` (never `0.0` or `0L`). |
| **D-02** | `DomainTypes.OnyxReadingStatus.fromCode` & `OnyxMetadataStore` | Unknown status code or SQL `NULL` defaulted to `UNOPENED (0)` | **Removed** | `fromCode(Int): OnyxReadingStatus?` and `OnyxBookRecord.readingStatus: OnyxReadingStatus?` return explicit `null`. |
| **D-03** | `KosyncProtocol.mapPercentageToOnyx` & `OnyxBookSyncWriter` | Default `now = EpochMillis.now()` fabricated wall-clock `lastAccess` even on timestamp-less remote GETs | **Removed** | `lastAccess: EpochMillis?` required explicitly; live PUT passes `clock()`, timestamp-less GET passes `null` and omits `lastAccess` on DB update. |
| **D-04** | `ConfigStore.getConfig` (`ListenPort.clampUserPort`) | Out-of-range stored port silently clamped to `1024` or `65535` | **Removed** | Deleted `clampUserPort`; `parseUserPort` validates strictly (falls back to `ListenPort.DEFAULT` only when unset/invalid rather than binding `1024`/`65535`). |
| **D-05** | `ConfigStore.getStatus` (`SyncStatusSnapshot.lastSyncTime`) | Sentinel `EpochMillis(0L)` stood in for "never synced" | **Removed** | `lastSyncTime: EpochMillis?` is explicitly `null` until a real sync occurs. |
| **D-06** | `LoopbackProxyServer.actualPort` & `KosyncProxyService.activePort` | Sentinel `-1` stood in for "not bound" | **Removed** | `actualPort: Int?` and `AtomicReference<Int?>` (`null` when unbound). |
| **D-07** | `UpstreamQueueFlusher` (`baselineStore = null`) | Optional nullable parameter silently disabled regression protection | **Removed** | `baselineStore: ProgressBaselineStore` is a required non-null constructor parameter (compile error if omitted). |
| **D-08** | `OnyxLibrarySink.applyProgress` (`protectNewerLocal = false`) | Default `false` let a GET caller accidentally overwrite newer local Onyx progress | **Removed** | `protectNewerLocal: Boolean` has no default; every caller states intent explicitly. |
| **D-09** | `UpstreamQueueFlusher.flushAll` (`skipIfBusy = false`) | Default boolean hid blocking vs. non-blocking lock semantics | **Removed** | `skipIfBusy: Boolean` is required at every call site. |
| **D-10** | `KosyncProtocol.isAuthResponseValid` (`expectedUsername = null`) | Default `null` silently skipped verifying the returned username | **Removed** | `expectedUsername: String` is required and non-null. |
| **D-11** | `KosyncProtocol.formatPutAck` (`document?.value ?: ""`) | Substituted empty string `""` when `document` was null | **Removed** | Requires non-null `BookHash`; unparseable offline PUTs return `KosyncProtocol.jsonMessage("Queued")`. |
| **D-12** | `UpstreamRequest.accept` (`= ACCEPT_V1`) | Silent default parameter hid Accept resolution | **Removed** | `accept: String` is required so every caller resolves explicitly via `KosyncProtocol.acceptHeader(...)`. |
| **D-13** | `HttpWireCodec.readRequest` (`else "HTTP/1.1"`) | Assumed `"HTTP/1.1"` on malformed 2-token request lines | **Removed** | Strictly requires 3 tokens `METHOD SP target SP HTTP/x.y` or throws `HttpParseException(400)`. |
| **D-14** | `MainActivity`, `BootReceiver`, `KosyncProxyService` (`getOrDefault(0)`) | Swallowed SQLite read errors as `0` queued items (could overwrite real `queuedCount` with `0`!) | **Removed** | Uses `getOrNull()`; skips mutating status or scheduling on DB read failure instead of fabricating `0`. |
| **D-15** | `WholePercent.fromClamped`, `KosyncProxyEngine.handleLocalCreate` (`optString`), `KosyncProxyService.updateNotification` | Silent percent clamping; `optString(..., "")`; fabricating listening port in notification when stopped | **Removed** | `WholePercent.fromVerified` (`require(raw in 0..100)`); null-safe JSON read without `optString`; `updateNotification` returns immediately when `activePort.get() == null`. |
| **D-16** | `WholePercent.toOnyxReadingProgressText` (`coerceIn(1, 99)`) | Maps positive in-progress `0%` (`0.002`) to `"1/100"` | **Kept (justified)** | Explicit product contract (v0.1.3): Onyx renders `"0/100"` as unread; called only when `percentage.isPositive && !isFinished`. |
| **D-17** | `KosyncProtocol.acceptHeader` (`?: ACCEPT_V1`) | Supplies `application/vnd.koreader.v1+json` when local client omits `Accept` | **Kept (justified)** | Pinned by `GeneratedKosyncContract.ACCEPT_V1`; reference `koreader-sync-server` rejects missing `Accept` with HTTP 412. Cannot corrupt reading state. |
| **D-18** | `KosyncProtocol.localAuthSuccessBody` / `localCreateSuccessBody` (`?: ""`) | Echoes `""` when unauthenticated local client omits username | **Kept (justified)** | Security invariant (POSTMORTEM R2-4): local accept-any endpoints must NEVER fall back to the bridge's configured upstream username. |
| **D-19** | `KosyncProtocol.parseProgressPayload` (`?: fallbackDocument`) | Uses validated GET URL path `BookHash` if server JSON omits `"document"` | **Kept (justified)** | Used exclusively on `GET /syncs/progress/{bookHash}` where the server was queried for that exact validated hash; never used on PUT (`fallbackDocument = null`). |
| **D-20** | `KosyncProtocol.formatPercentLabel` (`?: "?%"`) | Formats null percentage as `"?%"` | **Kept (justified)** | Explicit "unknown" marker in UI display text — avoids fabricating `"0%"`. |
| **D-21** | `KosyncProtocol.enrichQueuedPayloadForGet` (`createdAt.toSeconds()`) | Adds `timestamp` from the queued PUT's receive time when absent | **Kept (justified)** | Matches reference server (`syncs_controller.lua:264` stamping `os.time()` on PUT); `createdAt` is the real receive time of the PUT, not an arbitrary default. |
| **D-22** | `UpstreamKosyncClient.execute` (`CONTENT_TYPE_JSON`, `HttpStatus.reasonPhrase`) | Supplies JSON Content-Type for PUT body when omitted; derives HTTP/1.1 reason phrase when HTTP/2 omits it | **Kept (justified)** | KOSync PUT bodies are strictly JSON; RFC 9113 §8.1 HTTP/2 responses carry no reason phrase, so `HttpStatus.reasonPhrase(code)` derives it deterministically from the authoritative status code. |
| **D-23** | `ConfigStore.getConfig` (first-install prefs) | Unset `listenPort=8080`, `proxyEnabled=true`, `booxWhitelistConfirmed=false` | **Kept (justified)** | Brand-new install initial app settings only; `upstreamUrl`, `authKey`, and `lastSyncTime` have NO defaults (`null`). |
| **D-24** | `OnyxBookSyncWriter.writeIfNeeded` (`book.name ?: File(path).name`) | Falls back to book file's basename when Onyx `name` column is blank | **Kept (justified)** | UI display label only (`"Last forwarded: 42% • Dune.epub"`); derived from the matched book's actual path, never affects DB keys or sync state. |

---

## 4. After-Hardening Metrics (v0.1.4)

### 4.1 JaCoCo Coverage Before vs. After (50 → 85 unit tests, 0 failed, 0 skipped)

| Scope | Before (v0.1.3) | After (v0.1.4) | Delta |
|---|---|---|---|
| **Repository Total — Lines** | 833 / 1,927 (43.2%) | **1,524 / 2,231 (68.3%)** | **+25.1 pp** |
| **Repository Total — Branches** | 391 / 1,052 (37.2%) | **864 / 1,382 (62.5%)** | **+25.3 pp** |
| **Repository Total — Instructions** | 4,630 / 10,625 (43.6%) | **8,867 / 13,399 (66.2%)** | **+22.6 pp** |
| **Core + Persistence + Receiver (12 files)** | — | **1,503 / 1,611 lines (93.3%), 864 / 1,148 branches (75.3%)** | — |

Per-file comparison:

| File | Baseline Lines (v0.1.3) | After Lines (v0.1.4) | After Branches (v0.1.4) |
|---|---|---|---|
| `DomainTypes.kt` *(new)* | — | 134 / 162 (82.7%) | 139 / 165 (84.2%) |
| `UpstreamKosyncClient.kt` | 162 / 195 (83.1%) | **203 / 207 (98.1%)** | 116 / 165 (70.3%) |
| `PendingUpdateStore.kt` | 10 / 109 (9.2%) | **157 / 160 (98.1%)** | 43 / 54 (79.6%) |
| `UpstreamQueueFlusher.kt` | 56 / 67 (83.6%) | **94 / 96 (97.9%)** | 35 / 52 (67.3%) |
| `HttpWireCodec.kt` | 137 / 153 (89.5%) | **178 / 182 (97.8%)** | 128 / 170 (75.3%) |
| `PartialMd5Hasher.kt` | 43 / 44 (97.7%) | **44 / 45 (97.8%)** | 13 / 20 (65.0%) |
| `KosyncProxyEngine.kt` | 173 / 222 (77.9%) | **214 / 222 (96.4%)** | 109 / 142 (76.8%) |
| `KosyncProtocol.kt` | 167 / 180 (92.8%) | **118 / 123 (95.9%)** | 118 / 142 (83.1%) |
| `ConfigStore.kt` | 13 / 70 (18.6%) | **69 / 77 (89.6%)** | 23 / 38 (60.5%) |
| `BookHashCacheDb.kt` | 6 / 186 (3.2%) | **181 / 204 (88.7%)** | 95 / 124 (76.6%) |
| `LoopbackProxyServer.kt` | 66 / 82 (80.5%) | **96 / 115 (83.5%)** | 32 / 54 (59.3%) |
| `BootReceiver.kt` | 0 / 16 (0.0%) | **15 / 18 (83.3%)** | 13 / 22 (59.1%) |
| `OnyxMetadataStore.kt` | 0 / 104 (0.0%) | 14 / 99 (14.1%) | 0 / 32 (0.0%) |
| `KosyncProxyService.kt` | 0 / 164 (0.0%) | 7 / 170 (4.1%) | 0 / 60 (0.0%) |
| `UpstreamFlushWorker.kt` | 0 / 39 (0.0%) | 0 / 42 (0.0%) | 0 / 6 (0.0%) |
| `MainActivity.kt` | 0 / 296 (0.0%) | 0 / 309 (0.0%) | 0 / 136 (0.0%) |

### 4.2 Android Lint Before vs. After

- **Before (v0.1.3):** 0 errors, **77 warnings** (67 code/resource warnings + 10 SDK/version advisories)
- **After (v0.1.4):** 0 errors, **10 warnings** (**0 code/resource warnings**; ONLY the 10 explicitly deferred SDK/Gradle/dependency version advisories remain: `4 GradleDependency`, `4 NewerVersionAvailable`, `1 OldTargetApi`, `1 AndroidGradlePluginVersion`). Unused `kotlinx-coroutines-android` dependency removed.

### 4.3 Live Verification (`./gradlew :app:runLiveGrimmoryHarness`)

- `[KOSYNC_CREDS]` canonical `/api/koreader` (`Success`), pasted `/api/koreader/users/auth` (`Success`, normalized), wrong `/api/kosync`, `/api/v1`, bare root (`Failure`, zero rewriting, zero brand hints, `KosyncAuthKey(***)` redacted).
- Live Finding #1 proof against an indexed book on a self-hosted Grimmory instance: pulled existing baseline → pushed `0%` regression PUT → dropped locally (`X-Boox-KOSync-Dropped: regression`, status recorded dropped `0% < baseline`), upstream untouched.
- Non-destructive PUT/GET round-trip + `[GRIMMORY_ACCOUNT_CREDS]` native `GET /api/v1/books/<id>` read-back confirming `lastReadTime` advanced + verbatim restore passed.

---

## 5. Adversarial Diff Review (against the project's standing bug rule) — Verdict: PASS

Every fix in the v0.1.4 diff was audited honestly for whether it **makes the bug class impossible** vs. merely fixes an instance / adds a bandage:

| Finding | Class-Impossibility Assessment |
|---|---|
| **F-00 (CRITICAL — Progress regression)** | **Class eliminated for all known books.** Persisted SQLite `progress_baselines` (schema v3, survives restarts) + required non-null `ProgressBaselineStore` on both `KosyncProxyEngine` and `UpstreamQueueFlusher` (compile error to construct either without the guard) blocks PUT regressions, queued GET fallback regressions, and queued flush replay regressions uniformly. Parse path audited so missing/invalid fields never default to `0.0`. *Explicit residual boundary:* a first-ever sync of a brand-new book (no prior baseline yet) is intentionally permitted so initial sync works. |
| **F-01 (HIGH — Concurrent flush / DB races)** | **Class eliminated.** Process-wide WAL singleton `SqlitePendingUpdateStore.getInstance` eliminates multi-connection locking & premature `close()`; `ReentrantLock` in `UpstreamQueueFlusher` + `containsId` pre-send verification eliminates overlapping drains and stale replays. |
| **F-02 (HIGH — Restart race / queue OOM / JSON injection)** | **Class eliminated.** Per-run `AtomicBoolean` generation flag + `server === newServer` identity check prevents stale thread/error clobbering; `ArrayBlockingQueue(32)` bounds memory with explicit HTTP 503; `JSONObject`-backed `KosyncProtocol.jsonMessage` eliminates string-interpolated JSON. |
| **F-03 (HIGH — HTTP codec framing & ByteArray equality)** | **Class eliminated.** Lowercase header normalization, strict 3-token request line, strict hex + `Long` overflow-safe chunk bounds, CRLF/NUL sanitization on status + headers, typed `HttpParseException(400/413)`, buffered reads, and content-based `equals`/`hashCode` on all `ByteArray` data classes. |
| **F-04 (HIGH — `"unknown"` queue collision & v1→v3 migration)** | **Class eliminated.** Nullable `BookHash?` prevents magic-string coalescing collisions; real Robolectric SQLite tests prove v1 → v3 migration drops credential columns and preserves latest progress per document. |
| **F-05 (MEDIUM — Onyx cache clobber & sentinel `-1`)** | **Class eliminated.** Sealed `OnyxUpdateOutcome` removes `-1` sentinel; `refreshEntryIfStale` preserves cached `binaryMd5` when permission is missing; narrow repository/cache interfaces decouple `OnyxBookSyncWriter` for deterministic JVM testing. |
| **F-06 (MEDIUM — Primitive obsession / unit & auth confusion)** | **Class eliminated at compile time.** `BookHash`, `WireBookHash`, `ProgressFraction`, `WholePercent`, `OnyxReadingStatus`, `EpochSeconds`, `EpochMillis`, `DeviceId`, `KosyncAuthKey` (redacting `toString()`), `ListenPort`, and `BaseUrl` make unit confusion, traversal URL construction, and passing plaintext passwords as `authKey` compile-time errors. |
| **F-07 (MEDIUM — DRY duplications)** | **Class eliminated across all 8 sites.** Single source of truth for JSON extraction, queued-GET fallback, `enqueueAndAck`, retryable/auth status predicates, cursor row mapping, SQLite DDL, HTTP reason phrases, and password hint refresh. |
| **F-08 (MEDIUM — Resource & lifecycle leaks)** | **Class eliminated for owned OkHttp clients and Activity teardown.** `OkHttpUpstreamForwarder : Closeable` shuts down owned dispatcher/pool in `UpstreamFlushWorker`, `KosyncProxyService.onDestroy`, and `verifyCredentials`; `MainActivity` guards destroyed state and executor rejection. |
| **F-09 / F-10 (MEDIUM/LOW — Coverage & Lint)** | **CI-enforced.** `ci.yml` now runs `generate_contract.py --check`, `testDebugUnitTest` (with zero-test failure guard), `jacocoTestReport`, and `lintDebug`; 0 code/resource lint warnings remain; unused coroutines removed. |
| **Defaults Audit (24 entries)** | **15 structurally eliminated** (compile-time required params, nullable types instead of sentinels, strict parse failures); **9 justified keeps** individually documented above. |
| **Standing invariants check** | **All preserved:** zero server-brand runtime logic (`generate_contract.py --check` + `generatedProductionContractContainsZeroServerBrandConstants` PASS), compile-time credential isolation untouched, `127.0.0.1`-only loopback bind verified, closed 5-endpoint surface verified, Kobalt truncation verified. |

---

## 6. Deferred Items (with Reasons)

1. **`targetSdk = 33` (`OldTargetApi`):** Target Onyx Boox devices commonly run Android 13 (API 33). Raising `targetSdk` to 34/35 activates stricter Android 14/15 `FOREGROUND_SERVICE_SPECIAL_USE` and background-start rules that must be verified on real hardware before changing.
2. **Dependency & Gradle Wrapper Version Advisories (`GradleDependency`, `NewerVersionAvailable`, `AndroidGradlePluginVersion`):** Upgrading `compileSdk` 34→36, OkHttp 4.12→5.x (major version), AndroidX Work/Core/AppCompat, `org.json`, and Gradle wrapper 8.14→8.14.9 is intentionally separated from a hardening pass to avoid coupling unrelated upstream library churn with structural refactoring.
3. **Cleartext HTTP (`android:usesCleartextTraffic="true"`):** Required for loopback (`127.0.0.1`) and legitimate generic LAN/Tailscale HTTP KOSync upstreams; restricting via `network_security_config` would break valid self-hosted HTTP servers.
4. **Kobalt / KOReader optional `metadata` pass-through tests & live verification:** Deferred to **v0.1.5** per scope ruling (current raw-body pass-through already preserves unknown fields).
5. **`MainActivity` & `KosyncProxyService` full UI/FGS instrumentation tests:** Android UI/ForegroundService lifecycle glue requires an Android device/emulator (`androidTest`); all pure logic (URL normalization, port validation, auth testing, queue draining, Onyx matching, proxy routing, SQLite migration, `ConfigStore`, `BootReceiver`) is tested in JVM/Robolectric unit tests.
