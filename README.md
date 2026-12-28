# Boox KOSync Bridge

A local **KOSync proxy** for Android-based Onyx Boox e-readers. Point your
reader app (Kobalt, KOReader, Readest, or any standard KOSync client) at the
Bridge on `http://127.0.0.1:<port>` instead of directly at your sync server.
Whenever your reader syncs, the Bridge:

1. **Updates the stock Onyx Books library database** with your reading
   percentage and reading/finished status, so progress for books read outside
   NeoReader shows up natively in the Boox library.
2. **Forwards the sync request to your upstream KOSync server** with durable
   offline store-and-forward queueing (if the server is unreachable, updates
   queue in SQLite and retry with backoff via WorkManager — progress is never
   dropped).

Boox KOSync Bridge speaks the standard KOSync HTTP protocol only (no
server-specific APIs or URL rewriting), so it works with any standard
KOSync-compatible server — including `sync.koreader.rocks`, self-hosted
`koreader-sync-server`, Grimmory, and custom servers.

## Features

- **Event-driven, battery-friendly proxy:** holds a blocking loopback
  `ServerSocket.accept()` inside a low-priority Foreground Service with zero
  polling loops, zero idle CPU/radio usage, and zero held wakelocks.
- **Store-and-forward offline queue:** updates made offline or during upstream
  outages persist in SQLite and flush automatically on the next sync or via
  WorkManager exponential backoff.
- **On-demand Tailscale connection for tailnet upstreams:** when the configured
  upstream host is a Tailscale MagicDNS name (`*.ts.net`) or RFC 6598 CGNAT
  address (`100.64.0.0/10`), forward attempts automatically request the
  Tailscale Android tunnel via `com.tailscale.ipn.CONNECT_VPN` and wait with
  bounded deadlines, per-probe timeouts, and jittered exponential backoff
  before forwarding (keeping updates queued if the tunnel cannot be raised).
  LAN and public servers bypass Tailscale handling completely, with zero idle
  timers or polling.
- **Timestamp-based newest-wins sync reconciliation:** pull merges, live
  pushes, offline queue replays, and Onyx Library updates compare the records'
  own KOSync timestamps (never percentage heuristics, arrival order, or
  file-open times). Stale local progress preserves its original timestamp so it
  cannot clobber newer upstream progress, while genuinely newer progress —
  including re-reading an earlier chapter — pushes cleanly. Missing or invalid
  timestamps surface as explicit errors rather than defaulting to `now`.
- **Opaque raw-body forwarding:** progress payloads — including optional
  Kobalt/KOReader `metadata` (`filename`, `title`, `authors`) and any custom
  server fields — pass through byte-for-byte intact on both live and queued
  paths.
- **Strict local/upstream credential boundary:** local loopback clients can
  authenticate with any placeholder credentials (never validated or forwarded
  upstream); outbound requests carry only the Bridge's configured upstream
  credentials.
- **High-contrast e-ink UI:** single-screen monochrome interface with live sync
  status, queued-update counter, upstream connection test, and Boox setup
  checklist.

## Installation

Pre-built signed APKs are published on **GitHub Releases** and can be installed
and kept up to date with **[Obtainium](https://github.com/ImranR98/Obtainium)**:

1. In Obtainium, add this repository's GitHub URL and install the latest
   `app-release.apk` asset (or download and sideload it directly from the
   Releases page).
2. Open **Boox KOSync Bridge** once and complete the on-screen Boox setup
   checklist:
   - **All Files Access:** required on Android 11+ to compute KOReader partial
     MD5 hashes for local book files so synced hashes match Onyx library rows.
   - **Unfreeze & Battery Exemption:** Boox firmware freezes newly installed
     apps by default. Long-press the app icon → **Unfreeze**, disable
     auto-freeze in Boox App Management, and grant battery-optimization
     exemption so the loopback listener stays alive across sleeps.

## Configuration

### 1. Configure Boox KOSync Bridge

Open the app and enter your upstream KOSync server details:

- **Upstream KOSync server URL:** the full base URL of your KOSync endpoint
  (for example, `https://sync.koreader.rocks` or
  `https://books.example.com/api/koreader`).
- **Username:** your KOSync username.
- **KOReader-sync password:** the password whose lowercase MD5 hash is sent as
  `x-auth-key`. *(Some servers use a dedicated KOReader-sync password separate
  from your main web-account password.)*
- **Proxy listen port:** defaults to `8080` (configurable to any unprivileged
  port `1024–65535`).

Tap **Test Upstream** to verify connectivity (`GET <baseUrl>/users/auth`), then
tap **Save & Restart**.

### 2. Point your reader app at the Bridge

In Kobalt, KOReader, Readest, or another KOSync client:

- **Custom sync server URL:** `http://127.0.0.1:8080` (matching your configured
  listen port).
- **Username & password:** enter any non-empty placeholder values. Local auth
  endpoints (`/users/auth`, `/users/create`) always succeed locally and those
  local credentials never leave the device.

> **Note:** Make sure your books are stored in a folder scanned by the stock
> Onyx Books Library (**Library Settings → Select folders → Rescan**); the
> Bridge updates existing Onyx library rows and does not insert unindexed files.

## How it works

- **Loopback-only listener (`127.0.0.1`):** the HTTP/1.1 proxy binds strictly
  to `127.0.0.1` on a single-user device, which is what makes accepting
  arbitrary local credentials safe. The bind address is hardcoded to loopback
  and cannot be widened.
- **Closed 5-endpoint KOSync surface:** the proxy handles only
  `GET /users/auth`, `POST /users/create`, `GET /healthcheck`,
  `PUT /syncs/progress`, and `GET /syncs/progress/{bookHash}`. All other paths
  and methods are rejected locally with HTTP `404` and never touch upstream.
- **Compile-time credential isolation:** outbound requests use a typed
  `UpstreamRequest` with no generic header map and no credential fields.
  Upstream `x-auth-user` and `x-auth-key` headers are attached exclusively
  inside the transport from the Bridge's stored configuration, and the offline
  SQLite queue stores no credentials at all.
- **Onyx library matching:** synced progress uses KOReader's partial-MD5
  document hash (12 × 1 KiB exponential file samples, ≤ 12 KiB read per book,
  cached in SQLite by path/size/mtime) with a filename-MD5 fallback to match
  indexed books in `content://com.onyx.content.database.ContentProvider/Metadata`.
  Percentages are truncated toward zero (`floor(fraction * 100)`) to match
  reader display conventions.
- **Why a loopback proxy instead of Android IPC:** alternatives such as custom
  intents, AIDL, or patching individual reader apps were rejected because a
  blocking loopback `accept()` is already event-driven with zero idle battery
  cost, requires zero patches to third-party readers, and works uniformly with
  every standard KOSync client.

## Building from source

Requires JDK 17+ and Android SDK (`platforms;android-34`, `build-tools;34.0.0`
/ `35.0.0`).

```bash
# Verify generated protocol contract files match pinned counterparty sources
python3 tools/generate_contract.py --check

# Run full unit test suite (pure JVM + Robolectric SQLite/Android tests)
./gradlew testDebugUnitTest

# Generate JaCoCo coverage report and run Android Lint
./gradlew jacocoTestReport lintDebug

# Build a release APK (unsigned locally unless signing env vars are set)
./gradlew assembleRelease
```

Release builds in GitHub Actions sign APKs via repository secrets
(`KEYSTORE_BASE64`, `KEYSTORE_PASSWORD`, `KEY_ALIAS`, `KEY_PASSWORD`) and
verify the signer SHA-256 against `EXPECTED_CERT_SHA256`; no keystore is
committed to this repository.

## Engineering documentation & credits

- [POSTMORTEM.md](POSTMORTEM.md) — protocol contract generation, security
  boundary architecture, and incident postmortems.
- [REVIEW.md](REVIEW.md) — full codebase hardening audit, defaults audit, and
  coverage metrics.
- Onyx `Metadata` `ContentProvider` write path informed by
  [Tukks/onyxbooxsync.koplugin](https://github.com/Tukks/onyxbooxsync.koplugin)
  (MIT License).
