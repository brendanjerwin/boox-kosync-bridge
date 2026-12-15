# Boox KOSync Bridge — Viability Investigation & Design Document

**Project:** Boox KOSync Bridge  
**Target device:** Onyx BOOX Go 7 (Android 13 / API 33), portable to other Android-based Onyx Boox devices  
**Date:** 2026-12-14  
**Status:** Investigation & Founding Design (no production code written yet)  
**Verdict:** **VIABLE WITH CAVEATS** (see [§8 Verdict & First Milestone](#8-verdict--first-milestone))

---

> **SUPERSEDED (2026-12-15):** The companion-app (pull/poll) architecture in this
> document was replaced by a local **KOSyncProxy** design (see README.md). The
> protocol evidence, document-hash findings, and Onyx write-path evidence in
> this document remain valid and are carried into the proxy design; the
> polling architecture and its scheduling caveats do not apply.


## Executive Summary

**Boox KOSync Bridge** is a standalone Android companion app that pulls reading progress from any standard **KOSync** server (the KOReader progress-sync HTTP protocol — no vendor-specific APIs) and writes per-book reading progress, status, and last-access timestamps into the stock Onyx Books library (`content://com.onyx.content.database.ContentProvider/Metadata`). This keeps the stock Boox library's percentage and status badges accurate regardless of which reader app (Kobalt, KOReader, Readest, etc.) generated the progress.

Every technical link in the end-to-end chain is verified against primary sources:

1. **KOSync read protocol:** Simple HTTP JSON API (`GET /users/auth`, `GET /syncs/progress/:document`) using `x-auth-user` and `x-auth-key` (lowercase MD5 of password) plus `Accept: application/vnd.koreader.v1+json`. **Crucial finding:** neither the reference `koreader-sync-server`, Grimmory's `/api/koreader`, KOReader's client, nor Kobalt's client has a "get all progress" endpoint. The bridge **must poll per book hash**.
2. **Document identity:** KOReader's partial MD5 algorithm reads **at most 12 KiB** (twelve 1024-byte windows at byte offsets `0, 1024, 4096, ..., 1073741824`), making local hashing fast even for large libraries. A classic pitfall — the first sample offset is **`0`**, not `256` — is resolved definitively against KOReader's LuaJIT semantics, Kobalt, Grimmory, and golden test vectors.
3. **Onyx write path:** Proven on BOOX Go 7 by `./onyx-plugin` (MIT, by Tukks) and corroborated by `boox-hardcover` and `RiddleBoox`. `content://com.onyx.content.database.ContentProvider/Metadata` is exported without permission guards, accepts `ContentValues` updates to `progress`, `readingStatus`, and `lastAccess` matched by `nativeAbsolutePath`, and can be **queried directly** to enumerate Onyx's already-indexed library (eliminating path-normalization guesswork and avoiding wasted requests on unindexed books).
4. **BOOX/Android 13 constraints:** Requires `<queries>` in `AndroidManifest.xml` (Android 11+ package visibility), `MANAGE_EXTERNAL_STORAGE` ("All files access") to hash `.epub`/`.pdf` files under Scoped Storage, and one-time user unfreezing in Onyx Launcher because Onyx freezes newly installed apps by default.

The main caveats are structural rather than blocking: per-book polling requires caching and tiered scheduling on large libraries; binary hash matching requires identical file bytes across readers; Onyx only displays progress for books it has already indexed; background execution on Onyx firmware is best-effort; and KOSync lacks reading-duration stats and an explicit "finished" flag.

---

## 1. KOSync Wire Protocol for Reading Progress

### 1.1 Sources Examined

| Role | Source | Pinned Revision / Path |
|---|---|---|
| Reference server | `koreader/koreader-sync-server` | commit `46ef6b84a3930b3f0265efac74899f2256c158f1` (`config/routes.lua`, `app/controllers/1/syncs_controller.lua`) |
| Reference client | `koreader/koreader` | `master` (`plugins/kosync.koplugin/api.json`, `KOSyncClient.lua`, `main.lua`, `frontend/util.lua`) |
| Third-party server (Grimmory) | `grimmory-tools/grimmory` | `main` (`backend/src/main/java/org/booklore/controller/KoreaderController.java`, `service/koreader/KoreaderService.java`, `config/security/filter/KoreaderAuthFilter.java`) |
| Third-party client (Kobalt) | `nicoverbruggen/kobalt` | `src/sync/kosync.cpp`, `kosync_transport.cpp`, `kosync_progress.cpp`, `src/hosts/android/app/src/org/kobalt/android/KosyncWork.java`, `doc/validation/kosync.md` |
| Observational spec & vectors | `pid1/kosync-conformance` (CC0-1.0) | `SPEC.md` (2026-09-21), `vectors/vectors.json` |

### 1.2 Authentication (`x-auth-user` / `x-auth-key`) & Required Headers

Every authenticated KOSync request carries two custom headers and a vendor `Accept` header:

```http
Accept: application/vnd.koreader.v1+json
x-auth-user: <username>
x-auth-key: <lowercase-32-char-hex-md5-of-utf8-password>
```

**Evidence:**

- **KOReader client** (`plugins/kosync.koplugin/KOSyncClient.lua:28-36`):
  ```lua
  require("Spore.Middleware.GinClient").call = function(_, req)
      req.headers["accept"] = "application/vnd.koreader.v1+json"
  end
  require("Spore.Middleware.KOSyncAuth").call = function(args, req)
      req.headers["x-auth-user"] = args.username
      req.headers["x-auth-key"] = args.userkey
  end
  ```
- **Key derivation in KOReader** (`plugins/kosync.koplugin/main.lua:16, 612-613`):
  ```lua
  local md5 = require("ffi/sha2").md5
  ...
  local userkey = md5(password)
  local ok, status, body = pcall(client.authorize, client, username, userkey)
  ```
- **Key derivation in Kobalt** (`nicoverbruggen/kobalt`, `src/sync/kosync.cpp:564-566`):
  ```cpp
  key = QCryptographicHash::hash(password.toUtf8(), QCryptographicHash::Md5).toHex();
  ```
  (`QByteArray::toHex()` emits lowercase hex; headers are set in `src/sync/kosync_transport.cpp:321-329` and `src/hosts/android/app/src/org/kobalt/android/KosyncWork.java:318-327`.)
- **Server verification in `koreader-sync-server`** (`app/controllers/1/syncs_controller.lua:97-107`):
  ```lua
  function SyncsController:authorize()
      local redis = self:getRedis()
      local auth_user = self.request.headers['x-auth-user']
      local auth_key = self.request.headers['x-auth-key']
      if is_valid_field(auth_key) and is_valid_key_field(auth_user) then
          local key, err = redis:get(string.format(self.user_key, auth_user))
          if auth_key == key then
              return auth_user
          end
      end
  end
  ```
  Note two critical properties from this code:
  1. `auth_key == key` is a **byte-exact, case-sensitive string comparison**. Always emit **lowercase** hex (`%02x`), never uppercase.
  2. `is_valid_key_field` forbids `:` in `x-auth-user` because Redis keys are formatted as `user:%s:key`.
- **Server verification in Grimmory** (`KoreaderAuthFilter.java:31-65`): reads `x-auth-user` and `x-auth-key`, parses both stored `passwordMD5` and incoming header via `HexFormat.of().parseHex(...)` and compares with `MessageDigest.isEqual(...)` (constant-time, case-insensitive hex, requires valid hex).
- **`Accept` header is load-bearing:** The reference server's Gin router checks `Accept` against `^application/vnd.koreader.v(%d+)(.*)+json$` (`pid1/kosync-conformance/SPEC.md` §3.3). Omitting it causes the reference server to reject the request with **HTTP `412 Precondition Failed`** (`{"message":"Invalid Accept header format.","code":101}`). Always send `Accept: application/vnd.koreader.v1+json` on every request.
- **Note on non-standard Basic Auth servers:** Kobalt (`src/sync/kosync.cpp:120-123, 554-563`) detects Calibre-Web Automated (`cwa`) and Calibre-Web NextGen (`cwng`) and switches to `Authorization: Basic ...` over HTTPS. Those servers deviate from standard KOSync header auth; Boox KOSync Bridge should target standard `x-auth-user`/`x-auth-key` first and note Basic-auth servers as an optional future toggle if needed.

### 1.3 Endpoints for Authentication & Single-Document Progress Read

Base URL is user-supplied (e.g., `https://sync.koreader.rocks` or `https://books.example.com/api/koreader`), with any trailing `/` stripped and endpoint paths appended verbatim. **Do not follow HTTP redirects** on authenticated requests (prevents credential leakage; cf. Kobalt `kosync_transport.cpp:331-332`, `KosyncWork.java:314`).

#### 1. Verify credentials: `GET /users/auth`

- **Headers:** `Accept: application/vnd.koreader.v1+json`, `x-auth-user`, `x-auth-key`
- **Success (`200 OK`):**
  - Reference `koreader-sync-server` (`syncs_controller.lua:109-115`): `{"authorized":"OK"}`
  - Grimmory (`KoreaderService.java:43`): `{"username":"<username>"}`
  - `kosync-dotnet` (`SPEC.md` §11.10): `{"username":"<username>"}`
  - **Client rule:** Accept HTTP `200` when the JSON body has `authorized == "OK"` OR `username == <requested_username>` (mirrors Kobalt `src/sync/kosync.cpp:573-575`). Reject `401` (`Unauthorized`), `403` (`Sync disabled`), `3xx`, and `404` (bad base URL/path prefix).

#### 2. Pull one document's progress: `GET /syncs/progress/:document`

- **Path parameter:** `:document` — 32-character lowercase hex digest (satisfies reference server's strict `[A-Za-z0-9_]+` route pattern).
- **Success with progress (`200 OK`):**
  ```json
  {
    "document": "59d481d168cca6267322f150c5f6a2a3",
    "progress": "/body/DocFragment[11]/body/div/p[7]/text().123",
    "percentage": 0.4213,
    "device": "BOOX Go 7 (Kobalt)",
    "device_id": "1A2B3C4D5E6F",
    "timestamp": 1790006348
  }
  ```
  Field semantics (`syncs_controller.lua:195-226`, `KoreaderService.java:46-82`, `SPEC.md` §5.5 & §7):
  - `percentage` *(number, `0.0`..`1.0`)*: Fractional book progress. **Primary value needed by Boox KOSync Bridge.**
  - `progress` *(string, optional for our read-only use)*: CREngine XPointer (EPUB/FB2) or page-number string (PDF). Note: Grimmory's `syncProgressToKoreader` (`KoreaderService.java:126-145`) can set `koreaderProgressPercent` while leaving `koreaderProgress` null if CFI→XPointer conversion fails. Unlike reader clients (Kobalt/KOReader) that need `progress` to jump to a location, **our bridge only needs a valid finite `percentage` in `[0.0, 1.0]`**, so it can still sync Grimmory web-reader progress even when `progress` is null!
  - `timestamp` *(integer/number, Unix epoch **seconds**, optional/nullable)*: Server-assigned timestamp of the last `PUT` (`syncs_controller.lua:246`: `os.time()`; Grimmory `KoreaderService.java:60`: `getEpochSecond()`). Must be multiplied by `1000L` before writing to Onyx's millisecond `lastAccess` column.
  - `device` / `device_id` *(strings, optional)*: Diagnostic metadata only for our bridge.
- **No progress / unknown document (CRITICAL cross-server divergence!):**

  | Server Implementation | HTTP Status | Response Body | Source Citation |
  |---|---|---|---|
  | `koreader/koreader-sync-server` (ref) | `200` | `{}` | `app/controllers/1/syncs_controller.lua:221-226`, `spec/controllers/1/syncs_controller_spec.lua` |
  | Tsundoku, CrossPoint, Cmooon | `200` | `{}` | `pid1/kosync-conformance/SPEC.md` §11.4 |
  | Some custom servers | `200` | `[]` | Kobalt `src/sync/kosync_transport.cpp:450-455` |
  | Grimmory — book not in Grimmory library | `404` | `{"status":404,"message":"Book not found for hash ...","timestamp":"..."}` | `KoreaderService.java:272-275` (`findBookByHash`) |
  | Grimmory — book exists, no user progress | `404` | `{"status":404,"message":"No progress found for user and book","timestamp":"..."}` | `KoreaderService.java:282-285` (`findUserProgress`) |
  | Grimmory — row exists, no KOSync state | `200` | `{"document":"...","progress":null,"percentage":null,"device":"Grimmory","device_id":"Grimmory","timestamp":null}` | `KoreaderService.java:46-82`; Kobalt `kosync_progress.cpp:53-58` |
  | Techy-Notes / `nperez0111/koreader-sync` | `404` | `{"status":"not found"}` | `SPEC.md` §11.4; Kobalt `kosync_progress.cpp:167` |
  | `kosync-dotnet` | `502` | `{"message":"Document not found on server"}` | `SPEC.md` §11.4 |

  **Client rule for our read-only bridge:**
  1. Run a single preflight `GET /users/auth` at the start of every sync session. If that fails (`401`, `403`, `404` bad route, TLS/DNS error), abort the entire sync run cleanly with a clear error.
  2. Once `/users/auth` succeeds, treat a per-book `GET /syncs/progress/:document` returning `200 {}`, `200 []`, `200` with `percentage == null` / omitted, or `404` as **"no progress on server for this book — leave Onyx row untouched"**. (Also treat `502` whose JSON `message` is `"Document not found on server"` as absent rather than a hard failure.)
  3. Abort the remaining batch immediately if any per-book request returns `401` (revoked credentials) or `429` (rate-limited; back off).

### 1.4 Does Any Standard Implementation Support "Get All Progress"?

**No.** Every primary source confirms that KOSync is strictly a per-document lookup protocol:

1. **Reference `koreader/koreader-sync-server`** — complete route table in `config/routes.lua`:
   ```lua
   v1:POST("/users/create", { controller = "syncs", action = "create_user" }) -- or create_user_disabled
   v1:GET("/users/auth", { controller = "syncs", action = "auth_user" })
   v1:DELETE("/users/me", { controller = "syncs", action = "delete_user" })
   v1:PUT("/users/password", { controller = "syncs", action = "update_password" })
   v1:PUT("/syncs/progress", { controller = "syncs", action = "update_progress" })
   v1:GET("/syncs/progress/:document", { controller = "syncs", action = "get_progress" })
   v1:GET("/healthcheck", { controller = "syncs", action = "healthcheck" })
   ```
   There is **no** list-documents or get-all-progress endpoint.
2. **Grimmory (`/api/koreader`)** — complete controller in `backend/src/main/java/org/booklore/controller/KoreaderController.java`:
   - `GET /api/koreader/users/auth` (`:28`)
   - `POST /api/koreader/users/create` — always returns `403 Forbidden` (`:34-38`)
   - `GET /api/koreader/syncs/progress/{bookHash}` (`:42-48`)
   - `PUT /api/koreader/syncs/progress` (`:52-56`)
   There is **no** bulk/list endpoint under `/api/koreader`.
3. **KOReader client** (`plugins/kosync.koplugin/api.json` & `KOSyncClient.lua`): defines only `register`, `authorize`, `update_progress`, and `get_progress`.
4. **Kobalt client** (`nicoverbruggen/kobalt`, `src/sync/kosync.cpp` & `src/hosts/android/app/src/org/kobalt/android/KosyncWork.java`): calls only:
   - `GET /users/auth` (`kosync.cpp:568`)
   - `GET /syncs/progress/<document>` (`kosync.cpp:598`, `KosyncWork.java:146`)
   - `PUT /syncs/progress` (`kosync.cpp:621`, `KosyncWork.java:171`)
   (plus credential-free HTML `GET` probes on `/kosync` and `/` at login to identify CWA/CWNG/Grimmory/BookOrbit in `kosync_transport.cpp:482-576`).
5. **Wider ecosystem survey** (`pid1/kosync-conformance/SPEC.md` §11.10 covering `REF`, `TSU`, `XPT`, `CMO`, `NPZ`, `DOT`): none exposes a standard bulk progress endpoint.

**Architectural implication:** Boox KOSync Bridge **must** enumerate local candidate books, compute their KOSync hashes, and issue one `GET /syncs/progress/:document` per candidate book (using HTTP/1.1 keep-alive / HTTP/2 connection reuse and bounded concurrency).

---

## 2. Document Identity (KOReader Partial MD5 & Filename Mode)

### 2.1 Binary Partial MD5 Algorithm (Default in KOReader, Kobalt, Readest, Grimmory)

**Reference source** (`koreader/koreader`, `frontend/util.lua:1094-1111`):
```lua
function util.partialMD5(filepath)
    if not filepath then return end
    local file = io.open(filepath, "rb")
    if not file then return end
    local step, size = 1024, 1024
    local update = md5()
    for i = -1, 10 do
        file:seek("set", lshift(step, 2*i))
        local sample = file:read(size)
        if sample then
            update(sample)
        else
            break
        end
    end
    file:close()
    return update()
end
```

**Kobalt's C++/Qt implementation** (`nicoverbruggen/kobalt`, `src/sync/kosync_progress.cpp:10-36`):
```cpp
QByteArray documentDigest(QIODevice &file)
{
    if (!file.isOpen() || file.isSequential())
        return {};
    const auto original = file.pos();
    QCryptographicHash hash(QCryptographicHash::Md5);
    bool ok = true;
    for (int sample = 0; sample < 12; ++sample) {
        // Lua's negative bit shift for the first sample places it at byte zero.
        const qint64 offset = sample == 0 ? 0 : qint64(1024) << (2 * (sample - 1));
        if (offset >= file.size())
            break;
        if (!file.seek(offset)) {
            ok = false;
            break;
        }
        const auto bytes = file.read(1024);
        if (bytes.isEmpty()) {
            ok = false;
            break;
        }
        hash.addData(bytes);
    }
    if (!file.seek(original))
        ok = false;
    return ok ? hash.result().toHex() : QByteArray();
}
```

**Grimmory's Java implementation** (`grimmory-tools/grimmory`, `backend/src/main/java/org/booklore/service/file/FileFingerprint.java:14-35`):
```java
final long base = 1024L;
final int blockSize = 1024;
...
for (int i = -1; i <= 10; i++) {
    long position = base << (2 * i);
    if (position >= raf.length()) break;
    raf.seek(position);
    int read = raf.read(buffer);
    if (read > 0) {
        md5.update(buffer, 0, read);
    }
}
```
*(In Java, `1024L << -2` masks `-2` to 6 bits = `62`, and `1024L << 62` overflows 64 bits to `0L` — matching LuaJIT's 32-bit `bit.lshift(1024, -2) == 0` by shift-masking! Do **not** rely on negative shifts in our Kotlin code; hardcode the 12 explicit offsets.)*

### 2.2 Exact Specification for Clean-Room Implementation

1. **Fixed 12 sample offsets (bytes):**
   ```
   sample 0 (i = -1):             0   (0 B)       <-- NOT 256!
   sample 1 (i =  0):         1,024   (1 KiB)
   sample 2 (i =  1):         4,096   (4 KiB)
   sample 3 (i =  2):        16,384   (16 KiB)
   sample 4 (i =  3):        65,536   (64 KiB)
   sample 5 (i =  4):       262,144   (256 KiB)
   sample 6 (i =  5):     1,048,576   (1 MiB)
   sample 7 (i =  6):     4,194,304   (4 MiB)
   sample 8 (i =  7):    16,777,216   (16 MiB)
   sample 9 (i =  8):    67,108,864   (64 MiB)
   sample 10 (i = 9):   268,435,456   (256 MiB)
   sample 11 (i = 10): 1,073,741,824  (1 GiB)
   ```
   Note: Samples 0 and 1 are contiguous (`[0, 1024)` and `[1024, 2048)`).
2. **Sample size:** `1024` bytes per offset.
3. **Role of file size (`N`):**
   - File size is **not** fed into the MD5 digest as a field.
   - Iterate offsets in ascending order. At the **first** offset where `offset >= N`, `break`.
   - At each offset `< N`, seek to `offset` and read `min(1024, N - offset)` bytes (ensure short `read()` calls loop until `min(1024, N - offset)` bytes or EOF are read!).
   - If the final sample is `< 1024` bytes, hash only the actual bytes read (**truncated, never zero-padded**).
   - For an empty file (`N == 0`), zero bytes are hashed (`d41d8cd98f00b204e9800998ecf8427e`), though real books are > 0 B.
   - **Maximum I/O:** `12 * 1024 = 12,288` bytes (12 KiB) regardless of file size. A typical 1–3 MiB EPUB takes **6–7 seeks (6–7 KiB)**.
4. **Output:** Single MD5 over the concatenation of all sampled chunks, formatted as **32 lowercase hexadecimal characters** (`[0-9a-f]{32}`).

### 2.3 Golden Test Vectors (CC0, for Unit Tests)

From `koreader/koreader` (`spec/unit/util_spec.lua:338-345`) and `pid1/kosync-conformance` (`vectors/vectors.json`, CC0-1.0), where `P(n)[i] = (i * 31 + (i >> 8)) mod 256`:

| Input | Size (B) | Samples | Expected Partial MD5 |
|---|---:|---:|---|
| `P(500)` | 500 | 1 | `21f0df72cce9bc7da8dae2512ee5feed` |
| `P(1024)` | 1,024 | 1 | `f4cd1641040a17288bb6104d9e66bdb5` |
| `P(1025)` | 1,025 | 2 | `170a888db01c00d8fc3e5d8d84de5838` |
| `P(2048)` | 2,048 | 2 | `d0e59a0c7b893c3b8d6a9bddbd64e631` |
| `P(3000)` | 3,000 | 2 | `d0e59a0c7b893c3b8d6a9bddbd64e631` *(same as `P(2048)`)* |
| `P(200000)` | 200,000 | 5 | `1784b150454ef4cf6780ceb94af0386f` |
| `P(1050000)` | 1,050,000 | 7 | `0fca5c751677ecbc2dcfe80ea75ace32` |
| `leaves.epub` (`koreader/test-data`) | 881,331 | 6 | `59d481d168cca6267322f150c5f6a2a3` |
| `tall.pdf` (`koreader/test-data`) | 388,039 | 6 | `41cce710f34e5ec21315e19c99821415` |

### 2.4 Optional Filename Matching Mode

Both KOReader (`plugins/kosync.koplugin/main.lua:684-698`) and Kobalt (`src/sync/kosync_progress.cpp:38-44`) offer an opt-in **Filename** matching mode:

```cpp
// Kobalt kosync_progress.cpp:38-44
QByteArray filenameDigest(const QString &path) {
    const auto name = QFileInfo(path).fileName();
    return name.isEmpty() ? QByteArray()
        : QCryptographicHash::hash(name.toUtf8(), QCryptographicHash::Md5).toHex();
}
```

- Input: exact UTF-8 basename (directory stripped, case and extension preserved, e.g. `Dune.epub`).
- Output: 32-char lowercase hex MD5 — **indistinguishable on the wire** from binary partial MD5 (`SPEC.md` `[K-DOC-4]`).
- **Recommendation:** Default to **Binary (partial MD5)**; provide a user setting for **Filename** matching (matching KOReader/Kobalt). Do not silently query both hashes per book by default (doubles server requests).

---

## 3. The Onyx Write Side (`ContentProvider/Metadata`)

Extracted directly from `./onyx-plugin/android` (`OnyxMetatadaContentProvider.java`, `SyncReceiver.java`, `AndroidManifest.xml`, `main.lua`, `README.md`) and corroborated by `RiddleBoox` (`OnyxLibrary.kt`) and `boox-hardcover` (`onyx.py`).

### 3.1 Content Provider Authority & URI

- **URI:** `content://com.onyx.content.database.ContentProvider/Metadata` (`./onyx-plugin/android/app/src/main/java/org/koreader/backgroundonyxsynckoreader/contentprovider/OnyxMetatadaContentProvider.java:20-22`)
- **Host package:** `com.onyx.kreader` (Onyx's stock NeoReader / Library provider; `android:exported="true"`, no read or write permission required).
- **Client acquisition pattern:** `./onyx-plugin` uses `resolver.acquireUnstableContentProviderClient(METADATA_URI)` (`OnyxMetatadaContentProvider.java:62, 86, 113`) inside a `try`-with-resources block. Using an *unstable* client ensures that if `com.onyx.kreader` restarts or crashes, Android does not kill our companion process.

### 3.2 Exact Columns, Types, and Values Written

From `OnyxMetatadaContentProvider.java:92-97, 174-185` and `main.lua:237-243, 319-324, 414-430`:

```java
// OnyxMetatadaContentProvider.java:92-97
ContentValues values = new ContentValues();
values.put("progress", progress);
values.put("readingStatus", readingStatus);
values.put("lastAccess", timestamp);

int rows = client.update(METADATA_URI, values, "nativeAbsolutePath = ?", new String[]{path});
```

And for batch updates (`OnyxMetatadaContentProvider.java:60-83, 174-185`):

```java
// Batch update via ContentProviderOperation + client.applyBatch(operation)
ContentValues values = new ContentValues();
values.put("readingStatus", readingStatus);
if (readingStatus != 0) {
    values.put("progress", progress);
    values.put("lastAccess", timestamp);
} else {
    values.putNull("progress");
    values.putNull("lastAccess");
}
```

| Column | SQLite / Java Type | Values Written | Notes & Mapping from KOSync |
|---|---|---|---|
| `readingStatus` | `Int` | `0` = Unopened, `1` = Reading, `2` = Finished | KOSync has no explicit status field. Map `percentage >= finishThreshold` (default `0.995`, configurable) → `2`; `percentage > 0.0` → `1`. Do **not** write `0` when KOSync has no record. |
| `progress` | `String?` | `"<current>/<total>"` or `NULL` | Onyx parses `cur/total` to display `%` (`onyx-plugin/main.lua:323` falls back to `string.format("%.0f/100", percent * 100)` when page count is unknown, and `"1/1"` when finished at `:420`). From KOSync's `percentage` (`0.0..1.0`): write `"1/1"` (or `"100/100"`) when `readingStatus == 2`; write `"<clamp(round(pct*100), 1, 99)>/100"` when `readingStatus == 1` (or `0/100` if `pct == 0.0`). *(Verify on BOOX Go 7 in M1 whether `N/100` vs `N/10000` affects any UI label.)* |
| `lastAccess` | `Long?` | Unix epoch **milliseconds** (`Long`) or `NULL` | Drives Onyx Library's "Recent" sorting. Use KOSync `timestamp * 1000L` when present and `> 0`; if server omits `timestamp`, preserve existing `lastAccess` (or use `System.currentTimeMillis()` when transitioning from unopened `0`). |

**Post-write UI refresh broadcast** (`SyncReceiver.java:101, 159`):
```java
applicationContext.sendBroadcast(new Intent("com.onyx.statisticswidget.action.UPDATE"));
```
*(Should be emitted once at the end of a sync batch that updated ≥ 1 row.)*

### 3.3 Row Matching & Querying Onyx's Existing Index

- **Matching key:** Exact string equality on `nativeAbsolutePath = ?` (e.g., `/storage/emulated/0/Books/Author - Title.epub`).
- **Unindexed books:** `client.update(...)` **never inserts** a new row. If Onyx has not indexed that exact file path, `update()` returns `0` rows (`OnyxMetatadaContentProvider.java:48-53`: `"No rows updated - book not in Onyx database"`). The user must scan the folder in Onyx Library (**Library Settings → Select folders → Rescan**, `./onyx-plugin/README.md:136-143`).
- **Key architectural advantage — querying `Metadata` directly:**
  `OnyxMetatadaContentProvider.java:118-122` proves `Metadata` is readable via `client.query(METADATA_URI, ...)`:
  ```java
  cursor = client.query(
      METADATA_URI,
      new String[]{"id", "name", "nativeAbsolutePath", "hashTag", "uuid"},
      null, null, null
  );
  ```
  Querying `Metadata` with an explicit minimal projection:
  ```kotlin
  arrayOf("id", "uuid", "name", "nativeAbsolutePath", "type", "progress", "readingStatus", "lastAccess")
  ```
  gives Boox KOSync Bridge three major benefits over blindly scanning `/sdcard/Books`:
  1. **Zero path-mismatch bugs:** We automatically get Onyx's exact canonical `nativeAbsolutePath` string (no `/sdcard/` vs `/storage/emulated/0/` symlink mismatches).
  2. **Zero wasted work on unindexed files:** Because Onyx cannot display progress for unindexed files, polling only books present in `Metadata` (optionally filtered by user-selected folder prefix) eliminates pointless hashing and HTTP calls.
  3. **Conflict visibility:** Reading each row's existing `progress`, `readingStatus`, and `lastAccess` enables no-op deduplication and protects newer native NeoReader progress.

  > **Critical implementation caveat (CursorWindow overflow):** Never pass `projection = null` when querying `Metadata`. As documented in `RiddleBoox`'s `OnyxLibrary.kt`, `Metadata.extraAttributes` stores ~1 KiB of reader config per row; omitting a projection overflows Android's 2 MiB `CursorWindow` on libraries of ~250+ books. Always pass the explicit 8-column projection above.

  > **Do not rely on Onyx's `hashTag` column:** `Metadata.hashTag` is Onyx's internal file identifier (not guaranteed to be KOReader's partial MD5). Always compute KOReader partial MD5 directly from the file at `nativeAbsolutePath`.

### 3.4 Permissions & Manifest Requirements for Onyx Writes

- **Provider permissions:** **None.** `com.onyx.content.database.ContentProvider` is exported with no Android permission attribute (`android:exported="true"`).
- **Android 11+ Package Visibility (`<queries>` — MANDATORY):** Targeting API 30+ (BOOX Go 7 runs Android 13 / API 33) hides `com.onyx.kreader`'s provider unless declared in `AndroidManifest.xml`, causing `query()` and `acquireUnstableContentProviderClient()` to silently return `null`! Declare **both** the package (as `./onyx-plugin/android/app/src/main/AndroidManifest.xml:5-7` does) and the provider authority:
  ```xml
  <queries>
      <package android:name="com.onyx.kreader" />
      <provider android:authorities="com.onyx.content.database.ContentProvider" />
  </queries>
  ```
- **Scope note on Onyx Reading Statistics (`OnyxStatisticsModel`):** `./onyx-plugin` also writes page-turn durations into `content://com.onyx.kreader.statistics.provider/OnyxStatisticsModel` by reading KOReader's local `statistics.sqlite3`. Because the KOSync wire protocol transmits **only** current position/percentage/timestamp (no reading duration or session history), Boox KOSync Bridge **cannot** populate Onyx reading-time statistics from KOSync. Writing `TYPE_OPENED`/`TYPE_FINISH` markers to `OnyxStatisticsModel` is a possible future opt-in enhancement, deliberately excluded from Milestone 1.

---

## 4. Android & BOOX Firmware Practicalities (BOOX Go 7 / Android 13)

### 4.1 Onyx App Freeze & Stopped State

- **Default freeze on install:** Onyx firmware automatically freezes newly installed third-party apps (indicated by a snowflake badge in the launcher). While frozen, Android does **not** deliver broadcasts (`BOOT_COMPLETED`), run `WorkManager` jobs, or fire `AlarmManager` alarms. As `./onyx-plugin/README.md:37` flags: the user must **long-press the app icon → Unfreeze** (and disable auto-freeze for the app under Onyx *App Management / App Freeze*).
- **Hidden stock battery settings:** Onyx hides stock Android's per-app battery screen behind its custom Settings UI; Android 13's App Standby Buckets ("Rare"/"Restricted") can still severely throttle periodic jobs. The companion can request battery-optimization exemption directly via `Settings.ACTION_REQUEST_IGNORE_BATTERY_OPTIMIZATIONS` (or link to `Settings.ACTION_IGNORE_BATTERY_OPTIMIZATION_SETTINGS`) and check `PowerManager.isIgnoringBatteryOptimizations(packageName)` in an in-app setup checklist.
- **Stopped state:** Android blocks receivers/jobs until the user launches an Activity at least once (`./onyx-plugin/README.md:73`). Because Boox KOSync Bridge has a Settings UI where the user enters server credentials, first launch naturally clears stopped state.

### 4.2 Background Execution Tradeoffs

| Mechanism | Pros on BOOX Go 7 (Android 13) | Cons / Risks | Verdict |
|---|---|---|---|
| **`WorkManager` (`PeriodicWorkRequest` + Expedited `OneTimeWorkRequest`)** | Built-in `NetworkType.CONNECTED` constraint (never wastes battery when Wi-Fi is off); persists across process death & reboots (with a `BOOT_COMPLETED` receiver, cf. Kobalt's `KosyncBootReceiver.java`); exponential backoff; zero persistent notification; battery-friendly on e-ink. | Minimum periodic interval is **15 minutes**; Doze & Onyx power management may defer background runs while asleep; halted if user forgets to unfreeze app. | **Primary scheduler** (default 30–60 min, configurable: Manual / 15m / 30m / 1h / 6h) |
| **`AlarmManager` (exact/inexact)** | Exact alarms can wake Doze (`setExactAndAllowWhileIdle`). | Exact alarms need `SCHEDULE_EXACT_ALARM` permission on Android 13+ and wake the CPU during sleep (bad for e-ink standby battery); no built-in network constraint or job persistence; inexact alarms still get Doze-batched. | **Reject** — worse battery and more complexity than WorkManager for no UX win |
| **Persistent Foreground Service (`dataSync`)** | Resists aggressive OEM killing while running; allows custom triggers. | Permanent status-bar notification (needs `POST_NOTIFICATIONS` on Android 13); resident RAM/battery overhead; Android 14+ caps `dataSync` FGS at 6 h/day. | **Reject** — overkill and hostile to e-ink battery life |
| **On-demand triggers (In-app "Sync Now" + Quick Settings `TileService` + Launcher Shortcut)** | Instant, deterministic, zero background battery cost, works even if Onyx aggressively throttles periodic WorkManager jobs! | Requires one tap from user (e.g., pulling down Boox Control Center after leaving Kobalt/KOReader). | **Include alongside WorkManager** (In-app button in M1; Quick Settings Tile in M2) |

**WorkManager implementation details (informed by Kobalt's Android runtime checks in `doc/validation/kosync.md:99-105`):**
- Use `Constraints.Builder().setRequiredNetworkType(NetworkType.CONNECTED).build()` and `BackoffPolicy.EXPONENTIAL`.
- For manual "Sync Now" runs, enqueue a unique `OneTimeWorkRequest` with `.setExpedited(OutOfQuotaPolicy.RUN_AS_NON_EXPEDITED_WORK_REQUEST)` (Android 12+/API 31+ requires no foreground notification for expedited jobs).
- Register a permanently enabled `BOOT_COMPLETED` `BroadcastReceiver` (with `RECEIVE_BOOT_COMPLETED` permission) that calls `WorkManager.getInstance(context)` with `goAsync()` to reconcile persisted periodic jobs after device reboot.

### 4.3 Storage Permissions (`MANAGE_EXTERNAL_STORAGE` Confirmed Required)

- **Why `READ_EXTERNAL_STORAGE` does NOT work on BOOX Go 7 (Android 13 / API 33):** Under Android 11+ Scoped Storage, `READ_EXTERNAL_STORAGE` is deprecated/ignored on Android 13, and Android 13's replacement media permissions (`READ_MEDIA_IMAGES`, `READ_MEDIA_VIDEO`, `READ_MEDIA_AUDIO`) **do not grant access to non-media document files** (`.epub`, `.pdf`, `.mobi`, `.fb2`, `.cbz`) created by other apps. Calling `RandomAccessFile("/storage/emulated/0/Books/foo.epub", "r")` fails with `EACCES` without All Files Access.
- **Confirmed requirement:** Declare `MANAGE_EXTERNAL_STORAGE` in `AndroidManifest.xml` (plus `READ_EXTERNAL_STORAGE` with `android:maxSdkVersion="29"` for legacy Android 9–10 Boox devices) and prompt via `Settings.ACTION_MANAGE_APP_ALL_FILES_ACCESS_PERMISSION` (proven on BOOX Go 7 in `./onyx-plugin/android/.../MainActivity.java:28-89`).
- **Why not SAF (`ACTION_OPEN_DOCUMENT_TREE`)?** Although SAF avoids `MANAGE_EXTERNAL_STORAGE` and `ContentResolver.openFileDescriptor(uri, "r")` yields a seekable `FileChannel` capable of partial MD5:
  1. SAF provides opaque document URIs (`content://com.android.externalstorage.documents/tree/...`), **not** `nativeAbsolutePath` strings — mapping URIs back to Onyx's `Metadata.nativeAbsolutePath` relies on undocumented provider conventions that break on SD cards/edge paths.
  2. Users with books across multiple Onyx-indexed folders (`/Books`, `/Download`, SD card) would have to re-pick every folder manually.
  3. `DocumentFile` traversal over Binder IPC is an order of magnitude slower than direct filesystem access.
  Because Boox KOSync Bridge targets sideloaded APK / GitHub Releases / F-Droid distribution for BOOX hardware (not Google Play Store's `MANAGE_EXTERNAL_STORAGE` policy gate), **`MANAGE_EXTERNAL_STORAGE` is clearly the right choice**.

### 4.4 Minimal Settings UI & Configuration Storage

Keep the UI to a **single high-contrast, monochrome, animation-free e-ink-friendly Activity** (plain Android Views, small APK ~2–4 MB, zero Compose overhead or e-ink ghosting):

1. **Setup Checklist Banner (collapsible once green):**
   - *All Files Access:* Granted / `[Grant]` button → `ACTION_MANAGE_APP_ALL_FILES_ACCESS_PERMISSION`
   - *Onyx Library Provider:* Reachable (`N` indexed books) / Unreachable error
   - *Unfreeze & Battery:* Reminder badge + `[Battery Settings]` shortcut (`isIgnoringBatteryOptimizations`)
2. **KOSync Account Section:**
   - Server URL (e.g., `https://sync.koreader.rocks` or `https://grimmory.lan/api/koreader`; supports HTTP on LAN via `android:usesCleartextTraffic="true"` with an inline warning when using cleartext HTTP)
   - Username
   - Password (masked field; **never persisted** — hashed immediately to lowercase MD5 `x-auth-key` on "Test & Save", then cleared from memory/UI)
   - `[Test & Save]` button (`GET /users/auth`) + connection status indicator
3. **Sync Settings Section:**
   - Matching mode: `Binary (partial MD5)` *(default)* / `Filename (MD5 of basename)`
   - Scope: `All Onyx-indexed books` *(default)* / optional folder path prefix filter (e.g. `/storage/emulated/0/Books`)
   - Schedule: `Manual only` / `Every 15 min` / `Every 30 min` / `Every 1 hour` *(default)* / `Every 6 hours`
   - Finished threshold: `99.5%` *(default, configurable 95%–100%)*
   - NeoReader protection: `Skip if Onyx has newer local progress` *(default ON)*
4. **Action & Status Footer:**
   - Prominent `[Sync Now]` button
   - Last run summary (e.g. `14:22 — 84 indexed, 19 matched, 3 updated, 0 errors`) + expandable per-run diagnostic log (redacting credentials).
- **Credential storage:** Store `x-auth-key` (never plaintext password) in private app storage with `android:allowBackup="false"`, encrypted at rest via Android Keystore AES-256-GCM (M2 hardening; plain private `MODE_PRIVATE` prefs with `allowBackup="false"` acceptable for M1 spike).

---

## 5. Concrete Architecture

```
┌─────────────────────────────────────────────────────────────────────────┐
│                       Boox KOSync Bridge (Android APK)                  │
│                                                                         │
│  ┌───────────────────┐   ┌────────────────────┐   ┌──────────────────┐  │
│  │  MainActivity     │   │  SyncWorker        │   │ BootReceiver /   │  │
│  │  (Settings, Setup │   │  (WorkManager:     │◄──│ Quick Settings   │  │
│  │   Checklist,      │─┐ │   Periodic &       │   │ Tile (M2)        │  │
│  │   Sync Now)       │ │ │   Expedited)       │   └──────────────────┘  │
│  └───────────────────┘ │ └─────────┬──────────┘                         │
│                        └──────────►│                                    │
│                                    ▼                                    │
│                         ┌──────────────────────┐                        │
│                         │   SyncOrchestrator   │                        │
│                         └──┬───────┬────────┬──┘                        │
│                            │       │        │                           │
│           1. Query indexed │       │ 2. Hash│ 3. Preflight auth +       │
│              books         │       │  (12KB)│    per-book GET (pool=4)  │
│           4. Batch update  │       │        │                           │
│                            ▼       ▼        ▼                           │
│              ┌──────────────┐ ┌─────────┐ ┌───────────────┐             │
│              │ OnyxMetadata │ │ Partial │ │ KosyncClient  │             │
│              │ Store        │ │ Md5     │ │ (OkHttp,      │             │
│              │ (Unstable    │ │ Hasher  │ │  no redirects)│             │
│              │  Provider)   │ │ + Cache │ └───────┬───────┘             │
│              └──────┬───────┘ └────┬────┘         │                     │
└─────────────────────┼──────────────┼──────────────┼─────────────────────┘
                      │ Binder IPC   │ RandomAccess │ HTTPS / HTTP
                      ▼              ▼              ▼
       content://com.onyx.content   Local Book    Any KOSync Server
       .database.ContentProvider    Files         - sync.koreader.rocks
       /Metadata                    (/Books/...)  - koreader-sync-server
       (com.onyx.kreader)                         - Grimmory /api/koreader
```

### Sync Run Lifecycle (`SyncOrchestrator`)

1. **Pre-checks:** Verify configured server/username/`x-auth-key` and `Environment.isExternalStorageManager()`.
2. **Preflight auth:** Call `GET <base>/users/auth` with `Accept: application/vnd.koreader.v1+json`, `x-auth-user`, `x-auth-key`. Abort immediately on `401`, `403`, `404`, TLS, or transport failure (distinguishes bad server URL / bad password from per-book misses).
3. **Enumerate Onyx inventory:** Query `content://com.onyx.content.database.ContentProvider/Metadata` with explicit 8-column projection. Filter to supported book formats (`epub`, `pdf`, `mobi`, `azw3`, `fb2`, `djvu`, `cbz`, `cbr`, etc.) and optional user path-prefix filter. Drop rows whose `nativeAbsolutePath` does not exist on disk.
4. **Resolve KOSync document hashes:**
   - In **Binary** mode: look up `(nativeAbsolutePath, fileSize, lastModified)` in local SQLite cache (`book_cache`, M2); on cache miss (or always in M1), compute 12-offset partial MD5 via `RandomAccessFile` (≤ 12 KiB I/O).
   - In **Filename** mode: compute lowercase MD5 of `File(path).name.toByteArray(UTF_8)`.
5. **Select candidates (M2 tiered polling):**
   - Manual "Sync Now" or libraries ≤ 100 books: poll **all** indexed books.
   - Periodic background sync on larger libraries: always poll recently modified/opened books, books currently `readingStatus == 1`, and books with a previous KOSync hit; sweep remaining unopened/long-absent books on a slower cadence (e.g., once per 24 h) so background runs stay fast and polite to server rate limits.
6. **Fetch progress:** Run bounded-concurrency (`Semaphore(4)`) `GET <base>/syncs/progress/<hash>` over a single shared `OkHttpClient` (HTTP/1.1 keep-alive / HTTP/2 multiplexing, 5 s connect / 10 s read timeouts, `followRedirects(false)`).
   - `200` with valid finite `percentage` in `[0.0, 1.0]` → candidate update.
   - `200 {}` / `200 []` / `200` with `percentage == null` / `404` / `502 ("Document not found on server")` → absent on server, skip (never touch Onyx row).
   - `401` or `429` → cancel remaining requests and fail/retry cleanly.
7. **Diff & conflict guard:**
   - Map `percentage` → `(targetStatus, targetProgress, targetLastAccess)`:
     - `percentage >= finishThreshold` (default `0.995`) → `readingStatus = 2`, `progress = "1/1"`
     - `percentage > 0.0` → `readingStatus = 1`, `progress = "${(percentage * 100).roundToInt().coerceIn(1, 99)}/100"`
     - `percentage == 0.0` → skip unless book is already `readingStatus == 1` and user explicitly wants reset
     - `lastAccess` → if `serverTimestamp != null && serverTimestamp > 0` then `serverTimestamp * 1000L`, else keep existing Onyx `lastAccess` (or `now` if existing is `0`/`null`).
   - **Skip redundant writes:** If Onyx row already has identical `readingStatus` and `progress` (and `lastAccess` within 1 s), skip.
   - **Protect newer NeoReader progress (when enabled):** If Onyx's existing `lastAccess` is strictly newer than both `serverTimestamp * 1000L` AND our bridge's `lastWrittenAt` for this book (indicating local NeoReader activity after the KOSync push), skip and record as `skipped_local_newer`.
8. **Apply batch write to Onyx:** Build `ArrayList<ContentProviderOperation>` updates (chunked in batches of 50) against `METADATA_URI` with `WHERE nativeAbsolutePath = ?` and commit via `acquireUnstableContentProviderClient(...).applyBatch(ops)`. If ≥ 1 row updated, send `Intent("com.onyx.statisticswidget.action.UPDATE")`.

---

## 6. Matching Risks, Failure Modes, and Mitigations

| # | Failure Mode | Root Cause | Severity | Mitigation |
|---|---|---|---|---|
| 1 | **Same book, different file edition / re-saved EPUB fails to match** | Binary partial MD5 hashes bytes at fixed offsets; Calibre metadata re-writes, KEPUB vs EPUB conversion, or PDF highlight appends crossing a sample boundary (`util.lua:1091-1093`) change the hash. | **High** | Document best practice (sync identical files via OPDS/Syncthing/Calibre); offer opt-in **Filename** matching mode (when readers also use Filename mode); display matched vs unmatched counts & per-book hash in diagnostics screen. |
| 2 | **Large libraries trigger N HTTP requests (no KOSync get-all endpoint)** | KOSync has only `GET /syncs/progress/:document`. Hashing 1,000 books is cheap (~6 MiB total I/O, <0.5 s; 0 I/O with cache), **but** 1,000 HTTP GETs every 15 min risks rate limits (`429`) on public servers (`sync.koreader.rocks`) and burns Wi-Fi battery. | **High** | Connection pooling + bounded concurrency (4); SQLite hash & hit-state cache; **two-tier periodic polling** (active/recent books every cycle, full library sweep daily or on manual tap); optional folder prefix filter; immediate backoff on `429`. |
| 3 | **Books not yet indexed by Onyx (or private inside Kobalt)** | Onyx `Metadata` updates by `nativeAbsolutePath` affect 0 rows for unindexed files. Additionally, Kobalt's Android "Open a single book" copies imports into Kobalt's app-private storage (`doc/reader/android.md:8`), invisible to Onyx if the user deleted the shared copy. | **Medium** | Query Onyx `Metadata` as the source of truth (only poll books Onyx actually lists); display Onyx indexed book count prominently; guide users to keep books in an Onyx-scanned shared folder (and use Kobalt's "Choose folder") and run **Onyx Library → Rescan** when adding books. |
| 4 | **Renamed or moved files** | Under **Binary** mode, renaming does *not* break the KOSync hash, but Onyx's `Metadata` path becomes stale until Onyx rescans. Under **Filename** mode, renaming changes `MD5(basename)` and breaks KOSync lookup. | **Low–Med** | Default to **Binary** mode; reading paths live from Onyx `Metadata` picks up renamed files automatically as soon as Onyx rescans. |
| 5 | **Onyx App Freeze / aggressive Android 13 background throttling** | Newly installed apps are frozen by Onyx firmware; Doze & App Standby delay WorkManager jobs. | **Medium** | Clear in-app setup checklist (Unfreeze instructions, Battery Optimization button, All Files Access status); `BOOT_COMPLETED` receiver; Quick Settings Tile / 1-tap manual sync so users never feel stuck waiting on background intervals. |
| 6 | **Clobbering newer NeoReader progress** | A user may read some books in NeoReader (never synced to KOSync) or advance a KOSync book locally in NeoReader. | **Medium** | Never reset/overwrite Onyx rows on absent KOSync records (`200 {}` / `404`); default-ON timestamp guard comparing Onyx `lastAccess`, KOSync `timestamp * 1000`, and bridge's own last-write cache. |
| 7 | **Missing `status` field & percentage rounding** | KOSync provides only `percentage` (`0.0..1.0`), not KOReader's `summary.status` or page count. Stopping on a 97% epilogue won't mark Finished; writing `0/100` for `0.3%` could confuse Onyx UI. | **Low** | Configurable finished threshold (default `99.5%`, matching Grimmory's `KoreaderService.java:242`); clamp in-progress percentage to `1..99/100`; avoid downgrading `readingStatus == 2` unless server timestamp is newer and progress dropped meaningfully. |
| 8 | **Undocumented Onyx ContentProvider changes in future firmware** | `com.onyx.content.database.ContentProvider/Metadata` is an internal Onyx API; a future firmware could rename columns or add a signature permission. | **Medium** | Isolate all Onyx access in one small `OnyxMetadataStore` class; fail loudly in UI if provider returns `null` or throws `SecurityException`; verify against BOOX Go 7 firmware updates (currently proven on Android 13 / Firmware V4.x). |
| 9 | **Partial MD5 collision / sparse-window edge case** | Only up to 12 KiB is hashed; files identical in sampled windows (e.g., `P(2048)` vs `P(3000)`) collide. | **Very Low** | Inherent to KOReader's algorithm; negligible for real compressed EPUB/PDF libraries. |

---

## 7. Licensing Analysis

| Reference Project | License | Reuse Rules for **Boox KOSync Bridge** |
|---|---|---|
| **`./onyx-plugin`** (`Tukks/onyxbooxsync.koplugin`, `./onyx-plugin/LICENSE`) | **MIT License** (Copyright (c) 2026 Giuseppe) | **Direct reuse permitted** with MIT copyright/permission notice if substantial code is copied. Recommended: write clean idiomatic Kotlin inspired by its proven `ContentProvider` URI/columns/broadcast patterns and credit Tukks in `README.md` / `NOTICE`. |
| **Kobalt** (`nicoverbruggen/kobalt`, `LICENSE` & `README.md:59-63`) | Individual Kobalt source (`src/sync/`, `KosyncWork.java`, etc.): **MIT License** (Copyright (c) 2026 Nico Verbruggen; name "Kobalt" reserved). Combined binary/package: **GNU AGPL v3** (due to GPLv2+ CREngine/Blaze & AGPLv3 KOReader-base). | **Reference only — reimplement cleanly from scratch.** We bundle zero Kobalt/CREngine/Qt dependencies. Treating Kobalt purely as a behavioral reference for protocol quirks and WorkManager patterns eliminates any ambiguity around the combined AGPLv3 distribution and respects the Kobalt name reservation. |
| **KOReader** (`koreader/koreader/COPYING`) | **GNU AGPL v3** | **Reference only — do NOT copy code.** Wire protocol endpoints, headers, and the mathematical 12-offset partial MD5 algorithm are uncopyrightable interoperability facts; implement independently in Kotlin. |
| **`koreader-sync-server`** (`COPYING`) & **Grimmory** (`LICENSE`) | **GNU AGPL v3** | **Reference only — do NOT copy code.** Used solely to verify server routes, headers, and response shapes. |
| **`pid1/kosync-conformance`** (`SPEC.md`, `vectors/vectors.json`) | **CC0-1.0** (`LICENSE-SPEC`) for spec & vectors; BSD-3-Clause for verifier; **AGPL-3.0-or-later** for `vectors/samples.lua` | **Spec & golden vectors (`vectors.json`) may be reused freely** without attribution or copyleft obligations. Do **not** copy `vectors/samples.lua`. |

**Recommended project license:** **MIT** (or Apache-2.0). By writing all Kotlin code fresh from protocol specifications and CC0 test vectors (crediting Tukks's MIT `./onyx-plugin` for the Onyx `Metadata` provider findings), **Boox KOSync Bridge** stays 100% permissively licensed with zero GPL/AGPL contamination.

---

## 8. Verdict & First Milestone

### Verdict: **VIABLE WITH CAVEATS**

The project is **technically sound and low-risk to build**. Every critical unknown — KOSync authentication and response quirks, exact KOReader partial MD5 byte offsets, Android 13 storage access, and unprivileged read/write access to Onyx's `Metadata` ContentProvider on BOOX Go 7 — has been confirmed from primary sources. The caveats (per-book polling without a get-all endpoint, exact-file hash coupling, Onyx App Freeze setup, Onyx pre-indexing requirement, and percentage-only fidelity without reading-time stats) are well-understood and cleanly mitigated by the architecture above.

### Smallest First Milestone (M1: End-to-End Proof on Real BOOX Go 7)

**Goal:** Prove the complete chain on a physical BOOX device — from reading a book in Kobalt (or KOReader), syncing to a real KOSync server (Grimmory `/api/koreader` and/or `koreader-sync-server`), tapping **Sync Now** in Boox KOSync Bridge, and observing the updated percentage and reading/finished state in the stock **Onyx Books Library** UI.

**In scope for M1:**
1. Minimal Gradle Kotlin Android project (`minSdk = 26`, `targetSdk = 33`/`34`), plain View-based single-screen Activity (no Compose, no WorkManager/SQLite cache/Quick Settings Tile yet).
2. Manifest with `INTERNET`, `ACCESS_NETWORK_STATE`, `MANAGE_EXTERNAL_STORAGE` (+ `READ_EXTERNAL_STORAGE` `maxSdkVersion="29"`), `usesCleartextTraffic="true"`, `allowBackup="false"`, and `<queries>` for both `com.onyx.kreader` and `com.onyx.content.database.ContentProvider`.
3. `PartialMd5Hasher.kt` implementing the 12-offset KOReader partial MD5 algorithm, **proven by JVM unit tests against all 7 synthetic golden vectors** from `pid1/kosync-conformance/vectors/vectors.json`.
4. `KosyncClient.kt` (OkHttp, `followRedirects(false)`, `Accept: application/vnd.koreader.v1+json`, `x-auth-user` / `x-auth-key`) implementing `verifyAuth()` (`GET /users/auth`) and `fetchProgress(hash)` (`GET /syncs/progress/:hash`), handling reference server, Grimmory, and Techy-Notes absent-progress responses — **proven by MockWebServer JVM unit tests**.
5. `OnyxMetadataStore.kt` wrapping `acquireUnstableContentProviderClient(METADATA_URI)` for `listIndexedBooks()` (explicit 8-column projection), `applyProgressBatch()`, and sending `com.onyx.statisticswidget.action.UPDATE`.
6. `SyncEngine.kt` orchestrating preflight auth → query Onyx `Metadata` → hash existing local files → bounded-parallel `GET /syncs/progress/:hash` → map `percentage` to `progress` & `readingStatus` → batch update Onyx `Metadata` → return structured sync summary.
7. `MainActivity.kt`: All Files Access prompt, Server URL / Username / Password inputs, `[Test & Save]`, `[Sync Now]`, and scrollable sync log / counts display.

**Device verification checklist for M1 completion:**
- [ ] Sideload debug APK to BOOX Go 7 via `adb install`, unfreeze app, grant All Files Access.
- [ ] Enter KOSync credentials, verify `[Test & Save]` succeeds (`GET /users/auth`).
- [ ] Advance a test EPUB in Kobalt (e.g., to ~25%) and let Kobalt push to KOSync; confirm stock Onyx Library still shows unopened/0%.
- [ ] Tap `[Sync Now]` in Boox KOSync Bridge; verify log shows `matched >= 1, updated >= 1`.
- [ ] Confirm via `adb shell content query --uri content://com.onyx.content.database.ContentProvider/Metadata` AND visually in the stock **Onyx Books Library** that percentage (~25%), `readingStatus=1`, and updated `lastAccess` appear properly (and test a book at ≥99.5% for `readingStatus=2` / `"1/1"`).
- [ ] Confirm a book read *only* in NeoReader (absent from KOSync) is untouched.

**Deferred to M2 (after M1 proves the chain on-device):**
- `WorkManager` periodic sync + `BOOT_COMPLETED` receiver + Quick Settings `TileService`
- SQLite `book_cache` (path/size/mtime → cached hash + two-tier periodic polling for large libraries)
- NeoReader newer-`lastAccess` conflict protection & bridge write-history tracking
- Filename matching mode toggle, folder-prefix filter, configurable finished threshold
- Android Keystore AES-256-GCM encryption for stored `x-auth-key`

### Estimated Scope for Milestone 1

| File | Purpose | Rough Size |
|---|---|---:|
| `settings.gradle.kts`, `build.gradle.kts`, `app/build.gradle.kts` | Gradle + Kotlin + OkHttp + Coroutines + JUnit/MockWebServer config | ~110 lines |
| `app/src/main/AndroidManifest.xml` | Permissions, `<queries>`, `MainActivity`, `allowBackup="false"` | ~45 lines |
| `app/src/main/res/layout/activity_main.xml` + `values/strings.xml` + `themes.xml` | Monochrome high-contrast single-screen settings & sync UI | ~180 lines |
| `.../hash/PartialMd5Hasher.kt` | Exact 12-offset KOReader partial MD5 + password MD5 helper | ~80 lines |
| `.../kosync/KosyncClient.kt` | OkHttp client for `/users/auth` and `/syncs/progress/:document` + cross-server response parser | ~220 lines |
| `.../onyx/OnyxMetadataStore.kt` | Safe `ContentProvider` query (explicit projection) + `applyBatch` update + widget broadcast | ~150 lines |
| `.../sync/SyncEngine.kt` | End-to-end orchestrator (preflight, hash, bounded concurrent GETs, diff, batch write, report) | ~180 lines |
| `.../data/ConfigStore.kt` | Private `SharedPreferences` wrapper for server URL, username, derived `x-auth-key` | ~60 lines |
| `.../ui/MainActivity.kt` | Setup permission check, credentials form, `Test & Save`, `Sync Now`, result output | ~200 lines |
| `app/src/test/.../PartialMd5HasherTest.kt` + `KosyncClientTest.kt` | Golden vector tests (7 synthetic vectors) + MockWebServer tests (ref/Grimmory/404/401/412) | ~220 lines |
| **Total (M1)** | **~12–14 files** | **~1,400–1,500 LOC** (of which ~1,100 app + ~220 tests) |
