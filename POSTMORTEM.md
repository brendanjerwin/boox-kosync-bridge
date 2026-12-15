# Postmortem — v0.1.0 auth failures, and the v0.1.1–v0.1.3 guards

Date: 2026-12-15. Scope: Boox KOSync Bridge v0.1.0 → v0.1.3.

Governing engineering rule for everything below: *whenever a bug
happens, the right answer is always to make it impossible for that kind of
bug to have happened* — by re-architecture or deterministic generation
where those are available, not merely by adding a test that detects the
instance. Every claim in this document was adversarially reviewed across
two rounds against that rule (see "Adversarial code review" below); claims
that did not survive review were structurally fixed or downgraded in
writing.

## What happened

v0.1.0 was installed on a real device and failed on first contact with
both of its counterparties:

1. **Proxy → Grimmory (the Test button):** configured with the upstream
   URL, username, and KOReader-sync password, the app's Test returned
   **401**.
2. **Kobalt → proxy (local sign-in):** with Kobalt pointed at the proxy
   and a random password entered in Kobalt, sign-in failed with
   "server rejected the sync credentials."

Both shipped behind a "21/21 unit tests pass" claim. The release workflow
ran **no tests at all** — checkout, build, publish.

## Bug 2 — local credentials forwarded upstream (the design bug)

**Root cause.** `KosyncProxyEngine` had no local handling for
`/users/auth` at all: the request fell into `handlePassthrough()` and was
forwarded upstream with whatever credentials the local client had
presented. `buildForwardHeaders()` forwarded the presented
`x-auth-user`/`x-auth-key` **verbatim**, using the configured credentials
only as a fallback when the client omitted the headers — under a code
comment claiming this was required "per KOSync proxy contract." No such
contract exists; the comment was an invented justification for the
behaviour. `UpstreamQueueFlusher` had the same defect: it preferred each
queued item's stored (presented) credentials over the configured ones.
Kobalt's random password was therefore sent to the real upstream server,
which correctly rejected it, and the rejection was relayed to Kobalt as if
Kobalt's own credentials were wrong.

This also inverted the intended design: Boox KOSync Bridge is a generic
loopback KOSync proxy that must accept **ANY** local credentials (the
listener binds `127.0.0.1` only on a single-user device — never widen the
bind address) and authenticate upstream exclusively with its own
configured pair.

**Bug class:** *credentials crossing a trust boundary they should never
cross — presented local credentials flowing upstream, or configured
upstream credentials leaking back across the local boundary.*

**Mechanism that makes the class structurally impossible — re-architecture
in four layers:**

1. **Unexpressible in the transport types.** `UpstreamRequest` carries
   **no generic header map and no credential fields** — only `(method,
   pathAndQuery, accept, contentType, body)`. `UpstreamForwarder.forward`
   accepts only `UpstreamRequest` (no `baseUrl`, no `BridgeConfig`, no
   credentials). `OkHttpUpstreamForwarder` holds `BridgeConfigProvider`
   directly and applies credentials exclusively inside a file-private
   `execute(...)` helper via a file-private `WireCredentials` type. There
   is no public factory for ad-hoc credentials and no generic header bag
   into which a sync caller can smuggle `x-auth-*` or `Authorization`.
   Making a sync path (`KosyncProxyEngine`, `UpstreamQueueFlusher`) pass
   presented credentials is a **compile-time error**.
2. **Credential-free queue schema.** `QueuedUpdate` and `UpdateQueueStore`
   carry neither `authUser` nor `authKey`. Coalescing, lookup, and removal
   key strictly by `document` (single-user device, single configured
   upstream account). SQLite schema v2 performs a non-destructive v1 → v2
   migration that preserves the latest queued update per document from
   v0.1.0 while dropping the `auth_user` and `auth_key` columns completely
   — scrubbing dead credentials at rest and preventing v0.1.0 leftovers
   (or a Bridge username edit) from surviving a newer live PUT and
   clobbering progress on piggyback flush.
3. **Closed 5-endpoint route surface (no passthrough).** `handlePassthrough`
   is deleted completely. The proxy serves exactly 5 explicit `(method,
   route)` pairs — local `GET /users/auth`, local `POST /users/create`,
   local `GET /healthcheck`, proxied `PUT /syncs/progress`, and proxied
   `GET /syncs/progress/{bookHash}` (with canonical generated upstream
   path reconstruction and traversal rejection). Every other request —
   including account-mutating routes on generic KOSync servers (`DELETE
   /users/me`, `PUT /users/password`), client discovery probes (`/`,
   `/kosync`), wrong HTTP methods, and path traversal (`/users/../../…`,
   `/syncs/progress/..`) — is refused locally with 404 and zero upstream
   traffic.
4. **Reverse-boundary isolation + loopback invariant.** `handleLocalAuth`
   and `handleLocalCreate` do not access `configProvider` at all, so an
   unauthenticated local caller can never extract the user's configured
   upstream username. `LoopbackProxyServer` hardcodes `127.0.0.1` with no
   bind-address parameter, documents the accept-any security dependency,
   and is pinned by `listenerBindsStrictlyToLoopback127001`.

**Supporting behaviour changes:** when upstream rejects the *bridge's*
credentials on a progress PUT (401/403), the update is queued and
acknowledged locally (`{"document":...,"timestamp":...}`, matching
reference KOSync and accepted by both KOReader and Kobalt) instead of
relaying 401/403 and dropping the update. On GET progress, upstream
401/403 serves a queued copy if present, and otherwise returns a local
502 — which both Kobalt (`status >= 500 → kosync.server_error`, WorkManager
retryable) and KOReader treat as a server/network error rather than a
local reader credential rejection.

## Bug 1 — the Test button 401 (proxy → Grimmory)

**What the evidence shows.** Every layer of Grimmory's actual KOSync
implementation (`grimmory-tools/grimmory @ 9b7772ce139f526640edd8cfd61bc5fe3b2c45f9`)
was inspected directly:

- **Route & security chain:** `KoreaderController` is
  `@RequestMapping("/api/koreader")` with `@GetMapping("/users/auth")`.
  `SecurityConfig.koreaderSecurityChain` matches `/api/koreader/**` and
  installs `KoreaderAuthFilter` before `UsernamePasswordAuthenticationFilter`
  and `AuthenticationCheckFilter` after it. If `KoreaderAuthFilter` does
  not populate `SecurityContext`, `AuthenticationCheckFilter` sends HTTP
  401 (`HttpServletResponse.SC_UNAUTHORIZED`) before `KoreaderController`
  is reached.
- **Credential storage & hashing (refuting the lowercasing rumour):**
  Inspecting the full write and read chain (`koreader-settings-component.ts`
  → `koreader.service.ts` `PUT /api/v1/koreader-users/me` →
  `KoreaderUserController.upsertCurrentUser` →
  `KoreaderUserService.upsertUser` → `Md5Util.md5Hex` →
  `KoreaderAuthFilter.doFilterInternal`) confirms that **Grimmory does NOT
  lowercase the username or the raw password before hashing**. The
  frontend and controller pass both strings verbatim; `KoreaderUserService`
  stores `passwordMD5 = Md5Util.md5Hex(rawPassword)` (`MessageDigest.getInstance("MD5")`
  over `StandardCharsets.UTF_8`, formatted as lowercase hex `"%02x"`).
  `KoreaderAuthFilter` looks up `koreaderUserRepository.findByUsername(x-auth-user)`
  and byte-compares `HexFormat.of().parseHex(user.getPasswordMD5())`
  against `HexFormat.of().parseHex(x-auth-key)` via `MessageDigest.isEqual`.
  Only the hex digest output is lowercase — identical to `PartialMd5Hasher.md5Hex`,
  KOReader's `md5(password)`, and Kobalt's `QCryptographicHash::Md5(...).toHex()`.
- **Auth vs. sync-enabled gate:** `KoreaderService.authorizeUser()` calls
  `getAuthDetails()` (NOT `getAuthDetailsWithSyncCheck()`) and returns
  `200 {"username": name}`. Only `getProgress` and `saveProgress` enforce
  `ensureSyncEnabled()` (throwing `ApiError.GENERIC_UNAUTHORIZED`, 401).
  So `syncEnabled = false` cannot cause a 401 on `GET /users/auth`.
- **Response shape:** `KosyncProtocol.isAuthResponseValid` accepts both
  Grimmory's `{"username":"<name>"}` and reference `koreader-sync-server`'s
  `{"authorized":"OK"}`.

Because v0.1.0's request construction matched Grimmory's verified contract,
the 401 was Grimmory rejecting the saved `(username, passwordMD5)` pair
inside `KoreaderAuthFilter` → `AuthenticationCheckFilter`. Which element
of the pair mismatched cannot be determined without inspecting the live
credentials, and this postmortem does not speculate or claim user error
(candidates include the separate KOReader-sync password vs. account
password, or username formatting as saved in Grimmory vs. the Bridge).
What *is* an app defect is that v0.1.0 gave no diagnostic signal: its
401 failure message was a bare `"Unauthorized (HTTP 401)"` with the
target URL, username sent, and server response body all discarded.

**Genuine app defects in this class, fixed structurally:**

- **Two separate request constructions (Test vs. sync).** In v0.1.0,
  `verifyCredentials` and `forward` assembled headers and Accept rules
  separately, free to diverge. Both now execute through the **single
  file-private `OkHttpUpstreamForwarder.execute(...)`** builder with one
  `KosyncProtocol.acceptHeader(...)` rule and one generated set of header
  names (`GeneratedKosyncContract.HEADER_USER` / `HEADER_KEY`).
- **Undiagnosable 401s.** A Test 401 now reports `GET <fullUrl>`, the
  username sent, and a snippet of the server's response body (or `(empty)`),
  while never printing the auth key. (A v0.1.1 404 hint that referenced
  `GeneratedKosyncContract.ROUTE_PREFIX` was removed in v0.1.3 under the
  genericity ruling; see Addendum v0.1.3.)

**Bug class:** *hand-written encodings of counterparty protocol contracts,
duplicated across paths, free to diverge, with undiagnosable failures.*

## Why v0.1.0's test suite gave false assurance

The v0.1.0 suite verified the app against itself:

- `UpstreamKosyncClientTest.forwardsAuthHeadersAndAcceptUnchanged`,
  `KosyncProxyIntegrationTest.putProgressWritesOnyxAndForwardsHeadersUnchanged`,
  and `getUsersAuthForwardsHeadersUnchanged` **asserted the buggy
  behaviour as the specification**.
- Every test's "upstream" was a passive `MockWebServer` returning
  pre-enqueued responses without verifying credentials, so no test could
  fail on an auth mismatch or derivation bug.
- `unauthorized401OnPutIsPropagatedVerbatimAndNotQueued` enshrined the
  second half of Bug 2 (propagating upstream 401 and dropping the queue).
- `.github/workflows/release.yml` ran **no tests at all**, and Gradle's
  default JUnit runner exits 0 even if 0 tests are discovered/executed.

## The rebuilt guard: multi-counterparty deterministic generation & CI gates

Because Boox KOSync Bridge is a **generic KOSync proxy** (supporting
`sync.koreader.rocks`, `koreader-sync-server`, Grimmory, and other
standard KOSync servers, as well as KOReader, Kobalt, and other standard
KOSync clients), `tools/generate_contract.py` fetches and cross-checks
**all four pinned public counterparty repositories**:

1. **Grimmory (upstream server):** `grimmory-tools/grimmory @ 9b7772ce139f526640edd8cfd61bc5fe3b2c45f9`
   (`KoreaderController`, `KoreaderService`, `KoreaderUserService`,
   `Md5Util`, `KoreaderAuthFilter`, `AuthenticationCheckFilter`,
   `SecurityConfig`, `KoreaderProgress`)
2. **KOReader (reference client):** `koreader/koreader @ fa594c68ebcac8241264623a3eae1ecef42f7c17`
   (`plugins/kosync.koplugin/KOSyncClient.lua`, `api.json`)
3. **Reference `koreader-sync-server`:** `koreader/koreader-sync-server @ 46ef6b84a3930b3f0265efac74899f2256c158f1`
   (`config/routes.lua`, `app/controllers/1/syncs_controller.lua`)
4. **Kobalt (on-device reader client):** `nicoverbruggen/kobalt @ 288a2bdb7bb4019a6ee005e9c461b4933c4aa8cc`
   (`src/sync/kosync.cpp`, `kosync_transport.cpp`, `kosync_progress.cpp`)

The generator uses brace-balanced method extraction and cross-counterparty
equality checks (exiting non-zero with zero output if any pattern is
missing or any two counterparties disagree), and emits two files:

- `app/src/main/java/com/booxkosync/bridge/kosync/GeneratedKosyncContract.kt`
  — every extractable generic protocol wire constant consumed directly by
  production code: `AUTH_PATH`, `CREATE_PATH`, `PROGRESS_PUT_PATH`,
  `PROGRESS_GET_PATH_TEMPLATE`, `HEALTHCHECK_PATH`, `HEADER_USER`,
  `HEADER_KEY`, `ACCEPT_V1`, `AUTH_OK_FIELD/VALUE`, `AUTH_USER_FIELD`,
  `CREATE_SUCCESS_STATUS`, `HEALTHCHECK_STATE_FIELD/VALUE`, and all six
  `KoreaderProgress` DTO `FIELD_*` constants. Every single constant is
  consumed by production code; none is unused. (Server-brand constants such
  as `ROUTE_PREFIX` and `HTML_TITLE` were removed from production generation
  in v0.1.3 and live exclusively in the test fixture `GrimmoryContract.kt`.)
- `app/src/test/java/com/booxkosync/bridge/contract/GrimmoryContract.kt`
  — fixture constants, independent Python `hashlib` MD5 known-answer
  vectors (including a non-ASCII UTF-8 vector `"café-pässwörd-日本語"`),
  and `GrimmoryStubDispatcher` (which uses real hex decoding +
  `MessageDigest.isEqual`, mirrors `SecurityConfig` +
  `AuthenticationCheckFilter` on all routes including unauthenticated
  `/users/create`, models `syncEnabled` and unknown-book / no-progress
  404s, and derives GET routing and DTO fields strictly from the extracted
  constants).

**CI & build-system guards:**

- `.github/workflows/release.yml` and `.github/workflows/ci.yml` both run
  `python3 tools/generate_contract.py --check` followed by
  `./gradlew testDebugUnitTest --stacktrace`.
- `app/build.gradle.kts` installs a `TestListener` on all unit test tasks
  that logs the exact executed/passed/failed/skipped counts and **throws a
  `GradleException` if `testCount == 0`**, making a silent zero-test false
  pass structurally impossible.
- End-to-end integration tests exercise the real loopback proxy against
  **both** the generated Grimmory stub AND a root-path reference
  `koreader-sync-server`-style upstream (strict case-sensitive lowercase
  `x-auth-key`, `Accept` 412 enforcement, `{"authorized":"OK"}`,
  `{"document","timestamp"}` ack, and `200 {}` on absent documents),
  proving generic KOSync compatibility is preserved.

## Adversarial code review

Reviews were conducted against the project's standing bug rule: attempt to refute
the claim that each bug class is now impossible; fail any guard that
relies on a test or convention where re-architecture or deterministic
generation was available; inventory every remaining hand-written
counterparty assumption.

### Round 1 (prior worker's pass) — Verdict: FAIL

| # | Finding | Disposition |
|---|---------|-------------|
| 1 | Generation stopped at the test source set; production kept hand-written copies | Emitted `GeneratedKosyncContract.kt` into `app/src/main` |
| 2 | `upstreamAuthHeaders` returned a plain `Map` forwarded verbatim | Introduced `UpstreamCredentials` + transport raw-header drop (later superseded in Round 2) |
| 3 | Stub unmodelled `syncEnabled`, unknown-book 404, and DTO fields | Added DTO extraction, `syncEnabled`, unknown-book 404 |
| 4 | GET progress propagated upstream 401/403 when unqueued | Local 502 fallback |
| 5 | Passthrough attached configured credentials to arbitrary paths | Restricted passthrough to `/users/` and `/syncs/` (later deleted entirely in Round 2) |
| 6 | Generated-file header overclaimed dispatcher control flow as extracted | Split header into EXTRACTED vs. HAND-MODELLED |
| 7 | Accept handling diverged between Test and engine | Unified on `KosyncProtocol.acceptHeader` |
| 8 | Unpinned local/client shapes unnamed | Listed in Residual risk (later moved into generation in Round 2) |
| 9 | Queue rows persisted unused configured `authKey` | Stopped passing `authKey` at call site (structurally removed in Round 2) |
| 10 | Missing stub tests for missing headers / non-hex keys | Added tests |

### Round 2 (pre-v0.1.1 release audit) — Initial Verdict: FAIL → Fixed → Final Verdict: PASS

Attempting to refute Round 1's claims uncovered **7 substantive flaws**
where Round 1 had fixed instances, left escape hatches, or falsely
declared counterparty contracts ungeneratable:

| # | Adversarial Finding | Rule Criterion | Structural Fix Applied |
|---|---------------------|----------------|------------------------|
| R2-1 | **Public credential escape hatch + generic header bag.** `UpstreamCredentials.forTest(String, String)` was a public static factory usable from any sync path, and `UpstreamRequest.headers` remained a generic `Map<String, String>` guarded only by a runtime denylist (which also omitted `.lowercase()` on generated header constants and allowed `Authorization`/`Cookie`). | (a) Made the leak harder, not impossible | Deleted `UpstreamCredentials.kt`; removed `headers` map and `auth` from `UpstreamRequest`; made `UpstreamForwarder.forward(request)` credential-free (`OkHttpUpstreamForwarder` reads `BridgeConfigProvider` directly); moved `WireCredentials` and the single shared `execute(...)` helper to `private` inside `UpstreamKosyncClient.kt`. Passing presented credentials from any sync path is now a compile error. |
| R2-2 | **Queue still carried per-item credentials and had an `authUser` clobber bug.** Round 1 only passed `authKey = null` at one call site, leaving `QueuedUpdate.authKey`, `UpdateQueueStore.enqueueOrReplace(..., authKey)`, and `authUser`-scoped lookups intact. Because `removeByDocument(doc, authUser)` filtered by `authUser` while `flushAll()` drained all rows, a v0.1.0 leftover row (or a row queued before a username change) survived a newer live PUT and then piggyback-flushed over it, clobbering newer progress upstream. | (a) Instance fix; real data-clobbering bug | Removed `authUser` and `authKey` from `QueuedUpdate` and `UpdateQueueStore` completely; keyed all queue operations strictly by `document`; added non-destructive SQLite schema v1 → v2 migration preserving the latest row per document while dropping credential columns. |
| R2-3 | **Remaining passthrough was still an open credential-wielding surface.** `startsWith("/users/") \|\| startsWith("/syncs/")` still permitted path traversal (`/users/../../admin`), account-mutating endpoints on generic KOSync servers (`DELETE /users/me`, `PUT /users/password`) invoked with configured credentials, `POST /users/auth` leaking upstream, and verbatim 401/403 relay on passthrough routes. | (a) Left an open boundary crossing | Deleted `handlePassthrough` completely. The proxy now exposes a closed 5-endpoint allowlist (`GET /users/auth`, `POST /users/create`, `GET /healthcheck`, `PUT /syncs/progress`, `GET /syncs/progress/{bookHash}`); everything else returns 404 locally with zero upstream calls. |
| R2-4 | **Local auth endpoints leaked configured upstream username.** `handleLocalAuth` and `handleLocalCreate` fell back to `configProvider.getConfig().username` when the local client omitted a username. | (a) Reverse trust-boundary leak | Removed `configProvider` access from `handleLocalAuth` and `handleLocalCreate`; they echo only what the local client presented (or `""`). |
| R2-5 | **Unused generated constants, unguarded raw `request.target` forwarding, inaccurate stub filter chain, ASCII-only MD5 vectors, and false "closed Qt build" claim.** `GeneratedKosyncContract.ROUTE_PREFIX` and `PROGRESS_GET_PATH_TEMPLATE` were never referenced in production (`extractDocumentFromGetProgressPath` hardcoded `PROGRESS_PUT_PATH + "/"` and `KosyncProxyEngine` forwarded raw `request.target`, allowing prefix doubling and `..` traversal). `GrimmoryStubDispatcher` hardcoded `"/syncs/progress/"` and `"document"` and omitted `AuthenticationCheckFilter`. `POSTMORTEM.md` falsely claimed Kobalt was a closed Qt build when `nicoverbruggen/kobalt`, `koreader/koreader`, and `koreader/koreader-sync-server` are all public on GitHub. MD5 KAT vectors had no non-ASCII UTF-8 case. | (b) & (c) Hand-written constants where deterministic generation was available | Extended `tools/generate_contract.py` to extract and cross-check all four public counterparties (Grimmory, KOReader, reference `koreader-sync-server`, Kobalt) into `GeneratedKosyncContract.kt` and `GrimmoryContract.kt`; consumed every generated constant in production; reconstructed canonical upstream PUT/GET paths and rejected traversal segments; added non-ASCII UTF-8 MD5 KAT vector; updated stub to use `PROGRESS_GET_PATH_TEMPLATE`, `FIELD_DOCUMENT`, real hex decode + `MessageDigest.isEqual`, and `AuthenticationCheckFilter` semantics. |
| R2-6 | **Silent zero-test pass risk in Gradle.** Observed locally during verification that Gradle's default test runner can exit 0 when 0 tests execute. | (b) Build gate could pass without running tests | Added a `TestListener` in `app/build.gradle.kts` that prints exact counts and throws `GradleException` on `testCount == 0`, plus added `.github/workflows/ci.yml` to run contract `--check` and unit tests on every push to `main` and PR. |
| R2-7 | **Loopback bind security invariant undocumented in `LoopbackProxyServer` and unasserted by tests.** | Security invariant guard | Documented the accept-any loopback basis in `LoopbackProxyServer`, exposed `boundHostAddress`, and added `listenerBindsStrictlyToLoopback127001`. |

**Round 2 Final Verdict: PASS.**
- **(a) Class impossibility:**
  - *Bug 2 class (local/upstream credential crossing):* Structurally prevented at compile time for sync paths (no `headers` map or `auth` field on `UpstreamRequest`; no credentials parameter on `UpstreamForwarder.forward`; file-private `WireCredentials` and `execute`; credential-free `QueuedUpdate`/SQLite v2; closed 5-endpoint allowlist with no passthrough; zero `configProvider` access in local auth endpoints; hardcoded `127.0.0.1` bind).
  - *Bug 1 class (divergent hand-written wire contract / undiagnosable 401):* Single file-private `execute(...)` shared by Test and sync; every extractable wire constant generated from pinned counterparty sources into `GeneratedKosyncContract.kt` and consumed directly by production code; 401 diagnostics include URL, username, and response snippet (never the key).
- **(b) Re-architecture / generation vs. tests:** No guard remains merely a test where re-architecture or deterministic generation was available; the remaining ungeneratable items are inventoried explicitly under Residual risk below.
- **(c) Complete inventory of remaining hand-written counterparty assumptions:** Every remaining item is explicitly listed in Residual risk below.

## Residual risk (explicit inventory of remaining unpinned assumptions)

- **Pin staleness.** `tools/generate_contract.py` pins four repository
  commits (`grimmory @ 9b7772ce`, `koreader @ fa594c68`,
  `koreader-sync-server @ 46ef6b84`, `kobalt @ 288a2bdb`). If any deployed
  server or reader app changes its wire contract in a newer release, CI
  still passes against the pinned commits until a human updates the pin
  and re-runs the generator (`--ref` for Grimmory). Because the Bridge
  cannot inspect a remote server's version at runtime, this is the
  structural floor.
- **HTTP 412 `Accept` rejection semantics.** `KosyncProxyEngine` and
  `OkHttpUpstreamForwarder.verifyCredentials` treat HTTP 412 as "server
  rejected Accept header." In reference `koreader-sync-server`, that 412
  originates inside its external OpenResty `gin` router dependency rather
  than in `koreader-sync-server`'s own Lua controllers, and Grimmory never
  emits 412. The branch is a harmless diagnostic/pass-through fallback for
  reference KOSync servers, covered by the generic reference-server
  integration test.
- **GET-from-queue payload synthesis & local 502 wording.**
  `KosyncProtocol.enrichQueuedPayloadForGet` injects `timestamp` (using
  generated `FIELD_TIMESTAMP`) into the client's queued PUT JSON when
  serving offline or upstream-401 GET fallbacks; the JSON structure itself
  is behavioural rather than a static constant and is verified by
  integration tests against the fields Kobalt's `parseProgress` and
  KOReader's `getProgress` require. Likewise, while the `>= 500` status
  class for unqueued upstream-401/403 GET fallback is cross-checked
  against Kobalt's `kosync_transport.cpp` (`status >= 500 →
  kosync.server_error`), the local `{"message":"..."}` text is local to
  the Bridge.
- **Cross-server absent-book GET encodings.** Different KOSync servers
  signal "no progress for this book" differently (`200 {}` in reference
  `koreader-sync-server`, `200 []` in some third-party servers, `404` or
  `200` with `percentage: null` in Grimmory). `KosyncProtocol.parseProgressPayload`
  treats empty objects, arrays, and null/missing percentages as "no Onyx
  update" and relays the upstream response verbatim; this behaviour is
  pinned by unit and integration tests against both reference and Grimmory
  stubs.
- **Stub control-flow modelling.** As noted in `GrimmoryContract.kt`'s
  generated header, while Grimmory's constants, filter chain membership,
  and derivation primitives are mechanically extracted, the stub
  dispatcher's Kotlin control flow is hand-modelled to mirror those
  extracted facts rather than compiled from Grimmory's Java bytecode.
- **Non-standard Basic-Auth KOSync servers.** Calibre-Web Automated
  (`cwa`) / Calibre-Web NextGen (`cwng`) deviate from standard
  `x-auth-user`/`x-auth-key` headers and use HTTP Basic Auth; Boox KOSync
  Bridge deliberately targets standard KOSync header auth only.

## Addendum (v0.1.2) — Deceptive HTTP 401 on wrong upstream API prefix (`/api/v1/users/auth`)

**What happened on-device with v0.1.1.** Local auth (Bug 2) succeeded
live on the Boox. The v0.1.1 Test Upstream diagnostic immediately revealed
what v0.1.0 had hidden:

> `401 Unauthorized on api/v1/users/auth`

**Root cause (verified by raw curl + Grimmory source).**
1. Raw `curl` against a live self-hosted Grimmory instance with valid
   `[KOSYNC_CREDS]` (`x-auth-user` + `x-auth-key = MD5(password)`) proved
   the credential pair was valid:
   - `GET <grimmory>/api/koreader/users/auth` → **HTTP 200** `{"username":"..."}`
   - `GET <grimmory>/api/v1/users/auth` → **HTTP 401**
     `{"status":401,"error":"Unauthorized","path":"/api/v1/users/auth"}`
   - `GET <grimmory>/users/auth` → **HTTP 200 `text/html`** Angular SPA
     fallback (`<title>Grimmory</title>`)
2. In Grimmory's `SecurityConfig.java` (`@Order(10)` `jwtApiSecurityChain`),
   **any** `/api/**` route outside `/api/koreader/**` — including
   `/api/v1/**` (the native REST/OPDS prefix users commonly paste) and
   `/api/v1/koreader/**` — is matched by `jwtAuthenticationFilter` +
   `authenticationCheckFilter`. Because KOSync clients send `x-auth-*`
   instead of a JWT Bearer token, Grimmory returns **HTTP 401 Unauthorized**
   rather than 404, masquerading as bad credentials. Meanwhile, entering
   the bare server root (`https://<grimmory>`) hits the Angular SPA
   fallback (`200 text/html`), producing a confusing non-JSON failure.
3. Boox KOSync Bridge's `KosyncProtocol.normalizeBaseUrl` only trimmed
   slashes and did no endpoint normalization or discovery (unlike Kobalt's
   `Transport::discoverServer`, which probes `<root>/` without credentials
   and auto-resolves `<title>Grimmory</title>` → `/api/koreader`).

**Bug class:** *misleading auth failures caused by a user entering a valid
server origin, non-KOSync API prefix (`/api/v1`), or pasted endpoint path
(`/users/auth`), which the app concatenates blindly instead of normalizing
or discovering the canonical same-origin KOSync endpoint.*

**Class-level structural fix (v0.1.2, preserving full generic KOSync
compatibility):**

1. **Deterministic endpoint-suffix normalization (`KosyncProtocol.normalizeBaseUrl`):**
   strips accidentally pasted KOSync endpoint suffixes (`/users/auth`,
   `/users/create`, `/syncs/progress`, `/syncs/progress/<doc>`,
   `/healthcheck`) while leaving generic base URLs untouched.
2. **Credential-free, same-origin endpoint discovery
   (`OkHttpUpstreamForwarder.discoverKosyncEndpoint`):** when `Test
   Upstream` receives a plausible wrong-path status (`401`, `404`, `405`,
   or non-KOSync `200` HTML — never on `3xx` redirects), and on `Save &
   Restart`, probes `<root>/` on the **exact same `scheme://host:port`**
   with `Accept: text/html`, **zero credentials**, no cookies, no
   redirects, 1.5s timeout, and a 128 KiB read cap. If `<title>` matches
   Grimmory or BookOrbit (extracted by `tools/generate_contract.py` from
   Grimmory's `frontend/src/index.html` and Kobalt's `kosync_transport.cpp`),
   it resolves the canonical path (`/api/koreader` or `/api/v1/koreader`)
   and updates the settings URL field. Generic KOSync servers (e.g.
   `sync.koreader.rocks` or self-hosted servers returning `200` on the
   entered URL) take **zero** discovery requests on Test and are left
   untouched on Save.
3. **Contract-generated stub fidelity + sharper diagnostics:**
   `tools/generate_contract.py` now extracts Grimmory's `index.html`
   `<title>`, verifies `jwtApiSecurityChain` guards `"/api/**"`, and
   cross-checks Kobalt's discovery titles/prefixes. `GrimmoryStubDispatcher`
   reproduces both the `/api/v1` deceptive 401 and the root SPA HTML
   fallback, tested end-to-end in `GrimmoryContractTest`. When discovery
   cannot identify the host (e.g., behind a reverse proxy with a custom
   landing page), Test still reports explicit HTML-vs-JSON and `/api/v1`
   path hints alongside the exact URL hit.
4. **Live end-to-end verification (`LiveGrimmoryHarness`):** opt-in
   `./gradlew :app:runLiveGrimmoryHarness` verified the app's real
   `KosyncProtocol`, `OkHttpUpstreamForwarder`, `PartialMd5Hasher`,
   `LoopbackProxyServer`, and `KosyncProxyEngine` live against the real
   Grimmory server across all four user URL shapes (`/api/v1`, root,
   pasted `/users/auth`, canonical `/api/koreader`) using `[KOSYNC_CREDS]`,
   plus a non-destructive real-book GET → PUT → KOSync read-back →
   Grimmory native REST API read-back (`[GRIMMORY_ACCOUNT_CREDS]`,
   confirming server-side `lastReadTime` persistence) → exact restore.

**Adversarial check (v0.1.2):**
- Does discovery weaken security? No: probes send zero credentials/cookies,
  refuse redirects, cap body size/timeout, and only alter the path on the
  exact same origin.
- Does discovery couple the app to Grimmory? No: generic KOSync servers
  succeed on the first request with zero discovery probes and fail open to
  the normalized entered URL.
- Residual risk: a Grimmory/BookOrbit instance fronted by an auth gateway
  or custom reverse proxy whose `/` does not return `<title>Grimmory</title>`
  will not auto-discover; it falls back cleanly to the explicit URL +
  `/api/v1`/HTML diagnostic messages.

## Addendum (v0.1.3) — Genericity ruling & Kobalt-matching percentage truncation

### Part A — Genericity ruling: removing server-brand URL discovery

**Design ruling.** Confirming that the on-device configuration had carried a
wrong base URL (`/api/kosync`) showed that brand-specific URL rewriting was
the wrong layer of abstraction — the Bridge must stay strictly generic:

> *"This app should not have server-specific URL editing; URL handling needs
> to stay generic."*

**What was removed and why:**
- **Production brand constants (`tools/generate_contract.py` → `GeneratedKosyncContract.kt`):**
  removed `ROUTE_PREFIX` (`"/api/koreader"`), `BOOKORBIT_ROUTE_PREFIX`
  (`"/api/v1/koreader"`), `GRIMMORY_HTML_TITLE`, and `BOOKORBIT_HTML_TITLE`
  from production generation, along with Kobalt HTML-title discovery
  extraction. `GrimmoryContract.kt` in `app/src/test/` retains `ROUTE_PREFIX`
  and `HTML_TITLE` strictly as test-fixture data so contract tests can still
  simulate Grimmory's `/api/**` 401 and SPA HTML fallback responses.
- **HTML probing and brand path rewriting (`KosyncProtocol.kt`, `UpstreamKosyncClient.kt`, `MainActivity.kt`):**
  deleted `DISCOVERY_TITLE_REGEX`, `KNOWN_API_DISCOVERY_SUFFIXES`,
  `discoveryRootCandidates`, `parseDiscoveredRoutePrefixFromHtml`,
  `discoverKosyncEndpoint`, `shouldAttemptEndpointDiscovery`,
  `executeAuthCheck`, `isValidAuthOutcome`, `DISCOVERY_TIMEOUT_MS`,
  `MAX_DISCOVERY_BYTES`, and the async discovery path on `Save & Restart`.
  Renamed `AuthTestResult` fields (`resolvedBaseUrl` / `suggestedBaseUrl`) to
  a single `normalizedBaseUrl: String?`, populated **only** when
  protocol-level normalization stripped a pasted KOSync endpoint suffix (or
  query/fragment).
- **Server-brand hints in user-facing UI and diagnostics (`UpstreamKosyncClient.kt`, `activity_main.xml`):**
  removed all mentions of Grimmory, BookOrbit, `/api/koreader`, and `/api/v1`
  brand coaching from failure diagnostics and the URL input hint (now
  `https://sync.koreader.rocks or https://host/kosync-base-path`).

**Resulting URL & diagnostic contract:**
1. **The user owns the upstream base URL.** The app never guesses server
   brands, never sends hidden root `/` discovery probes, and never rewrites
   arbitrary paths (`/api/kosync`, `/api/v1`, `/custom-sync`, bare server
   roots).
2. **Protocol-generic normalization only (`KosyncProtocol.normalizeBaseUrl`).**
   Trims whitespace, query/fragment, and trailing slashes, and strips
   accidentally pasted KOSync protocol endpoint suffixes derived from
   `GeneratedKosyncContract` (`/users/auth`, `/users/create`,
   `/syncs/progress`, `/syncs/progress/<doc>`, `/healthcheck`).
3. **Explicit, generic diagnostics (`OkHttpUpstreamForwarder.verifyCredentials`).**
   Issues strictly **1** HTTP request (`GET <normalizedBaseUrl>/users/auth`)
   through the single private `execute(...)` transport builder shared with
   `forward(...)`. Every failure reports the exact `GET <fullUrl>`, HTTP
   status, HTML-vs-JSON mismatch when applicable, and response snippet (never
   the auth key, never a server brand name), making a wrong base URL
   self-evident without brand coaching.
4. **v0.1.1 security & credential-boundary architecture untouched.** Compile-time
   credential isolation (`UpstreamRequest`, file-private `WireCredentials` /
   `execute`), credential-free SQLite queue v2, closed 5-endpoint allowlist,
   accept-any local auth, and `127.0.0.1`-only bind remain unchanged.

### Part B — Percentage truncation alignment (matching Kobalt)

**Discrepancy observed on-device.** At fraction `0.895`, Kobalt displayed
`89%`, while the Onyx Books library and Bridge's "Last forwarded" label
displayed `90%`.

**Primary-source evidence (`nicoverbruggen/kobalt @ 288a2bdb7bb4019a6ee005e9c461b4933c4aa8cc`):**
- `src/reading/document_navigator.cpp:313-322` (`progressPercent()`): truncates
  fractions via `qBound(0, int(fraction.toDouble() * 100), 100)` when using
  `book_fraction`, and delegates to `pageProgressPercent(...)` when page counts
  are known (`// When the estimate has page counts, keep exact percentages such as 29/50.`).
- `src/reading/reading_progress.cpp:4-19` (`pageProgressPercent()`): rounds
  down via integer division `int(100 * (qint64(qBound(0, page, pages - 1)) + 1) / pages)`.

**Structural fix (preventing divergence & IEEE-754 off-by-one):**
- Replaced both duplicated `(x * 100.0).roundToInt()` calls in
  `KosyncProtocol.mapPercentageToOnyx` and `KosyncProtocol.formatPercentLabel`
  with a **single shared helper**, `KosyncProtocol.fractionToTruncatedPercent(Double)`,
  so Onyx writes and Bridge status labels can never diverge on rounding mode.
- Implemented truncation via `BigDecimal.valueOf(clamped).movePointRight(2).toInt()`
  so exact fractions such as `0.29`, `0.57`, and `0.58` (`29/50`) do not
  underflow by 1% due to IEEE-754 binary64 multiplication
  (`0.58 * 100.0 == 57.99999999999999`), while preserving exact truncation on
  `0.895 → 89`, `0.8999 → 89`, and `0.90 → 90`.
- Preserved existing `1..99` clamping on Onyx reading rows and
  `DEFAULT_FINISH_THRESHOLD = 0.995`.
- Extended `tools/generate_contract.py` to mechanically assert both Kobalt
  truncation expressions in `document_navigator.cpp` and `reading_progress.cpp`,
  and pinned the boundaries (`0.895`, `0.8999`, `0.90`, `0.29`, `0.57`,
  `29/50 = 0.58`, `0.002`, `0.994`, `0.995`, `1.0`) in
  `KosyncProtocolTest.percentageConversionTruncatesToMatchKobaltAcrossBoundariesAndExactFractions`.

### Round 3 Adversarial Review (pre-v0.1.3 release audit) — Verdict: PASS

Reviewed against **both** the project's standing bug rule and the genericity
ruling:

- **(a) Bug-class impossibility (Bugs 1 & 2) preserved:**
  - *Bug 2 (credential trust-boundary crossing):* Completely untouched from
    Round 2 — `UpstreamRequest` has no header map or credential fields,
    `WireCredentials` and `execute(...)` remain file-private, queue schema v2
    is credential-free, local endpoints never read `configProvider`, and the
    proxy remains a closed 5-endpoint surface bound strictly to `127.0.0.1`.
  - *Bug 1 (divergent request construction / undiagnosable 401):* Simplified
    further — `verifyCredentials` now makes a single direct call into the
    exact same private `execute(...)` builder as `forward(...)` (no secondary
    discovery HTTP client or retry wrapper) and always prints `GET <fullUrl>`,
    HTTP status, username (on 401), HTML-vs-JSON detection, and response body
    snippet without leaking `authKey`.
- **(b) Genericity guard — structural + generation + behavioral tests:**
  - *Structural / deterministic generation:* `tools/generate_contract.py`
    emits **zero** server-brand route prefixes or HTML titles into
    `app/src/main/.../GeneratedKosyncContract.kt`, enforced in CI by
    `python3 tools/generate_contract.py --check`. Production source files
    contain zero HTML discovery parsers, zero brand prefix tables, and zero
    user-facing server-brand strings (`grep -iE 'grimmory|bookorbit|booklore|api/koreader|route_prefix|html_title|discover' app/src/main/`
    matches only historical/provenance KDoc comments).
  - *Reflection & behavioral proofs:*
    - `KosyncProtocolTest.generatedProductionContractContainsZeroServerBrandConstants`
      reflects over `GeneratedKosyncContract` and fails if any brand constant
      or route prefix is re-introduced into production generation.
    - `UpstreamKosyncClientTest.verifyCredentialsIsStrictlyGenericForUnknownServersWithZeroDiscoveryProbes`
      and `verifyCredentialsNeverProbesOrRewritesBrandedHtmlServers` prove
      that both an unknown server (`<title>CustomEbookVault</title>`) and a
      branded HTML server (`<title>BookOrbit</title>`) receive strictly 1
      request (`GET <entered>/users/auth`), zero discovery probes, zero URL
      rewriting, and brand-free diagnostics.
    - `GrimmoryContractTest.verifyCredentialsDoesNotRewriteWrongGrimmoryApiPathsAndReportsExact401`
      and `verifyCredentialsDoesNotRewriteGrimmoryServerRootSpaHtmlAndReportsExactFailure`
      prove the same against the generated Grimmory stub for `/api/kosync`,
      `/api/v1`, and bare server root, while
      `verifyCredentialsNormalizesPastedAuthEndpointDirectly` proves
      protocol-level `/users/auth` stripping still works in 1 request.
- **(c) Unpinned counterparty assumptions inventory:** No new hand-written
  counterparty assumptions were introduced; removing the HTML `<title>`
  heuristic actually **eliminated** the v0.1.2 HTML-title fragility listed in
  v0.1.2's residual risk. The remaining unpinned items are unchanged from the
  Residual risk section above.

## Addendum (v0.1.5) — Kobalt / KOReader optional `metadata` & generic unknown-field pass-through

*(Note: v0.1.4 shipped a full codebase hardening pass — persisted forward-only
progress baseline guard for the same-device Kobalt regression incident,
codebase-wide defaults audit, typed domain models, concurrency/wire/Onyx/lint
fixes, and JaCoCo/Robolectric coverage expansion; see [REVIEW.md](REVIEW.md).)*

### 1. Contract findings (extracted & cross-checked in `tools/generate_contract.py`)

All four pinned counterparty sources were audited and mechanically pinned in
`tools/generate_contract.py` (emitting `KosyncMetadataContract` and disposition
flags on `GrimmoryContract` in `app/src/test/.../contract/GrimmoryContract.kt`,
while keeping `app/src/main/.../GeneratedKosyncContract.kt` strictly generic and
metadata-agnostic):

- **Kobalt (`nicoverbruggen/kobalt @ 288a2bdb`):**
  - Qt/C++ client (`src/sync/kosync_progress.h:316-319`,
    `src/sync/kosync_progress.cpp:126-154`, `src/sync/kosync.cpp:235,611-619`)
    and Android worker (`src/hosts/android/app/src/org/kobalt/android/KosyncWork.java:164-170`):
    gated behind opt-in `send_metadata` (default `false`). When enabled on
    `PUT /syncs/progress`, attaches an optional nested JSON object `"metadata"`
    containing any non-empty subset of `{"filename", "title", "authors"}`
    (omitting empty fields and omitting the `"metadata"` key altogether when
    empty). `parseProgress` on GET ignores unknown fields.
- **KOReader (`koreader/koreader @ fa594c68`):**
  - `plugins/kosync.koplugin/api.json:36-46`, `main.lua:66,453-457,700-709`,
    `KOSyncClient.lua:127-134`: exact same opt-in `send_metadata` gate and
    nested `"metadata"` object (`filename`, `title`, `authors`) on
    `PUT /syncs/progress`. Cross-checked equal against both Kobalt C++ and
    Kobalt Android in `tools/generate_contract.py`.
- **Reference `koreader-sync-server` (`koreader/koreader-sync-server @ 46ef6b84`):**
  - `app/controllers/1/syncs_controller.lua:195-292`: `update_progress` reads
    only `document`, `percentage`, `progress`, `device`, and `device_id`,
    **accepting and ignoring** unknown top-level JSON fields such as `metadata`
    (`REF_SERVER_ACCEPTS_UNKNOWN_PUT_FIELDS = true`,
    `REF_SERVER_STORES_METADATA = false`). `get_progress` reads only those 5
    Redis hash fields + `document` (`REF_SERVER_GET_EMITS_METADATA = false`).
- **Grimmory (`grimmory-tools/grimmory @ 9b7772ce`):**
  - `KoreaderProgress.java` declares strictly `timestamp`, `document`,
    `percentage`, `progress`, `device`, and `device_id` (no `metadata` field
    and no `@JsonIgnoreProperties(ignoreUnknown = false)`).
  - `backend/build.gradle.kts:10,176-177` runs Spring Boot `4.2.0` + Jackson 3
    (`tools.jackson.core:jackson-databind`), where
    `DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES` defaults to `false`,
    and `application.yaml:77-79` does not enable
    `fail-on-unknown-properties: true`.
  - **Grimmory disposition:** **accepts and silently ignores** `metadata` and
    other unknown fields on `PUT /api/koreader/syncs/progress` (returns HTTP
    `200 {"status":"progress updated"}` and persists reading progress normally);
    **does not store** KOSync `metadata` and **never emits** it on
    `GET /api/koreader/syncs/progress/{bookHash}`
    (`ACCEPTS_UNKNOWN_PUT_FIELDS = true`, `STORES_METADATA = false`,
    `GET_EMITS_METADATA = false`).

### 2. Full Bridge body-path audit & fix

Every path a progress payload traverses in the Bridge was audited:

| Path | Body Handling | Result |
|---|---|---|
| Live `PUT /syncs/progress` (`KosyncProxyEngine` → `OkHttpUpstreamForwarder`) | Parses `bodyText` read-only; forwards exact raw `request.body: ByteArray` via `ByteArray.toRequestBody(mediaType)`. | **Byte-for-byte verbatim** (no fix needed) |
| Offline queue enqueue & replay (`SqlitePendingUpdateStore` → `UpstreamQueueFlusher`) | Stores verbatim UTF-8 `request_body` in SQLite `TEXT` and replays `item.requestBody.toByteArray(Charsets.UTF_8)`. | **Byte-for-byte verbatim** (no fix needed; pinned in Robolectric real-SQLite test) |
| Live `GET /syncs/progress/{bookHash}` relay (`KosyncProxyEngine`) | Parses `outcome.body` read-only for baseline/Onyx; returns `LocalHttpResponse.fromUpstream(outcome)` with raw `outcome.body: ByteArray`. | **Byte-for-byte verbatim** (custom servers returning `metadata` or unknown fields pass through unchanged) |
| Baseline-guard drop path (`KosyncProxyEngine` + `UpstreamQueueFlusher`) | `parseProgressPayload` ignores unknown keys cleanly; `< baseline` drops without forwarding/queueing; `>= baseline` (incl. equal percentage when user turns on `send_metadata`) forwards verbatim. | **Verified clean** (pinned in unit & live tests) |
| **Queued GET fallback (`KosyncProtocol.enrichQueuedPayloadForGet`)** | **Previously re-serialized via `JSONObject(rawPutBody).toString()` unconditionally** — even when `timestamp` already existed, and re-serializing all existing fields when adding `timestamp` (reordering keys, escaping `/` → `\/` on Android `org.json`, normalizing float formatting like `0.50` → `0.5`). | **Fixed structurally:** returns `rawPutBody` **verbatim** if non-null `timestamp` is present; when `timestamp` is absent on a standard JSON object, validates JSON structure and splices `,"timestamp":<epoch>` directly before the closing `}` so all existing bytes (`metadata`, arbitrary unknown fields, key order, numeric formatting, unescaped `/`, non-ASCII UTF-8) survive **byte-for-byte**; falls back to `JSONObject.put` only when an explicit `"timestamp": null` must be replaced in-place. |

### 3. Live verification against a self-hosted Grimmory instance (non-destructive, both credential sets)

Executed `./gradlew :app:runLiveGrimmoryHarness` against a self-hosted Grimmory
instance on an indexed library book, keeping `[KOSYNC_CREDS]`
(`/api/koreader/**` only) and `[GRIMMORY_ACCOUNT_CREDS]` (`/api/v1/**` native
REST read-back only) strictly separated via local env files and tapping the
outbound `OkHttpClient` with a wire interceptor:

1. **Baseline guard with metadata:** after pulling the existing progress
   baseline, a `0%` PUT carrying full `metadata` was dropped locally
   (`X-Boox-KOSync-Dropped: regression`, 0 upstream PUTs sent).
2. **Direct live metadata PUT (`[KOSYNC_CREDS]`):** pushed full
   `metadata: {filename, title, authors}` + arbitrary unknown object
   `x_bridge_opaque_probe` through `LoopbackProxyServer` → `KosyncProxyEngine` →
   `OkHttpUpstreamForwarder`. Outbound wire bytes matched the local PUT
   **byte-for-byte**; Grimmory returned `HTTP 200 {"status":"progress updated"}`.
   - `[KOSYNC_CREDS]` GET read-back confirmed `device='BooxBridge-v015-DirectMeta'`
     persisted, with `hasMetadata=false`, `hasOpaqueProbe=false`.
   - `[GRIMMORY_ACCOUNT_CREDS]` native `GET /api/v1/books/<id>` confirmed
     `lastReadTime` advanced, `nativeTitleUnchanged=true`, and
     `probeStoredInNativeBook=false`.
3. **Offline-queued metadata PUT → queued GET fallback → `UpstreamQueueFlusher`
   replay (`[KOSYNC_CREDS]`):** simulated offline queue enqueue of a subset
   `metadata: {filename, title}` + `x_queued_opaque` PUT, proved queued GET
   fallback preserved the raw payload bytes verbatim before the spliced
   `"timestamp"`, then flushed via `UpstreamQueueFlusher` to Grimmory.
   Outbound replayed wire bytes matched **byte-for-byte** (`HTTP 200`);
   `[KOSYNC_CREDS]` GET confirmed `device='BooxBridge-v015-QueuedMeta'`
   (`hasMetadata=false`, `hasOpaqueProbe=false`), and `[GRIMMORY_ACCOUNT_CREDS]`
   native read-back confirmed `lastReadTime` advanced again with
   `probeStored=false`.
4. **Proven verbatim restore:** restored the book's exact original `device`,
   `device_id`, `percentage`, and `progress`, then verified exact match via
   both `[KOSYNC_CREDS]` GET and `[GRIMMORY_ACCOUNT_CREDS]` native read-back
   (original native title intact, zero probe artifacts).

**Factual server disposition summary:** Real Grimmory accepts metadata-bearing
and unknown-field KOSync PUTs cleanly (`HTTP 200`), persists the reading
progress normally, and **ignores** `metadata` (neither mutating native book
metadata nor returning `metadata` on KOSync GET). The Bridge's obligation is
faithful opaque delivery — it is never the component that loses `metadata` or
any other unknown field, so custom servers that DO consume `metadata` receive it
intact on both live and offline-queued paths.

### 4. Round 5 Adversarial Diff Review (pre-v0.1.5) — Verdict: PASS

- **(a) Bug-class impossibility (silent field stripping):** Production code
  contains **zero** `metadata` special-casing — live PUT, live GET, offline
  SQLite queue storage/replay, and queued GET fallback enrichment now ALL carry
  unknown fields opaquely without re-serializing known-field subsets. Stripping
  `metadata` OR any future reader-extension field is structurally prevented
  across every path.
- **(b) Deterministic generation vs. hand-written tests:** Kobalt C++, Kobalt
  Android `KosyncWork`, KOReader `api.json`/`main.lua`/`KOSyncClient.lua`,
  reference `koreader-sync-server`, and Grimmory DTO/Jackson dispositions are
  all mechanically extracted and cross-checked in `tools/generate_contract.py`
  (CI-enforced via `--check`).
- **(c) Residual risk & standing invariants:** Pin staleness remains the
  structural floor (if a counterparty changes its metadata handling after the
  pinned commits, regenerating updates the contract loudly). Upstream servers
  vary in whether they store, ignore, or reject unknown fields — the Bridge
  delivers opaquely and surfaces any non-2xx upstream status explicitly. All
  v0.1.4 standing invariants (forward-only baseline guard, generic URL handling,
  accept-any local auth on `127.0.0.1`, compile-time credential isolation,
  Kobalt truncation, closed 5-endpoint surface) remain untouched and verified.
