# Boox KOSync Bridge

A local **KOSync proxy** for Onyx Boox devices. Reader apps (Kobalt,
KOReader, Readest) are pointed at the Bridge instead of directly at a
KOSync server. On every sync the Bridge:

1. **Writes the read percentage/status into the stock Boox library
   database**, so the Onyx Books library shows honest progress for
   books read outside NeoReader.
2. **Forwards the update to the real upstream KOSync server**
   (store-and-forward: if upstream is unreachable, the update is
   queued and retried — progress is never dropped).

The Bridge speaks the standard KOSync protocol only (the KOReader sync
protocol — deliberately no vendor-native APIs), so it works against
any KOSync-compatible server, for any user.

## Problem

Reader apps on Boox sync reading progress to a KOSync server, but the
stock Onyx Books library never learns it, so its library shows no
per-book percentage or reading status for anything read outside
NeoReader.

## Design

### Proxy, not poller

Battery efficiency is the point of this design. The Bridge never polls
the upstream server. It is a lightweight local listener that wakes only
when a reader app syncs to it.

### Listener model (hard requirements)

- A **Foreground Service** holds a thread blocked on
  `ServerSocket.accept()`, bound to **loopback (127.0.0.1) only**.
  Blocking accept is the battery story: zero CPU, zero wakelocks, zero
  radio while idle (loopback never touches Wi-Fi/cellular); the kernel
  wakes the thread only when a reader actually connects.
- **No polling loop anywhere**, including no idle keep-alive.
- **Survival:** `START_STICKY` restart if killed. The app requests
  exemption from battery optimization
  (`REQUEST_IGNORE_BATTERY_OPTIMIZATIONS`), and the configuration
  screen includes a setup step that walks the user through
  whitelisting the app in Boox's own battery/freeze settings, since
  Boox firmware aggressively freezes background apps.
- **Upstream forwarding** rides on the wake caused by the reader's
  sync. If upstream is unreachable, updates queue and retry via
  **WorkManager/JobScheduler with backoff** (OS-batched network
  windows) — never a held wakelock, never a hand-rolled retry timer.
- The foreground-service persistent notification is accepted as the
  cost of staying alive; keep it minimal and low-priority.

### Protocol notes

- KOSync auth is `x-auth-user` + `x-auth-key` headers, where the key
  is the lowercase MD5 of the KOReader-sync password.
- **Credential model (corrected in v0.1.1 — see POSTMORTEM.md):** the
  proxy holds its OWN configured copy of the upstream credentials and
  uses only those when forwarding — sync paths cannot pass presented
  credentials or arbitrary headers through the transport type, and the
  offline queue stores no credentials at all. Credentials presented by a
  local client are accepted without validation and are NEVER forwarded:
  `/users/auth`, `/users/create`, and `/healthcheck` are answered locally
  with success (never echoing configured upstream credentials), and the
  proxy exposes a closed 5-endpoint KOSync surface with no generic
  passthrough. This is safe because the listener binds `127.0.0.1` only,
  on a single-user device — do not widen the bind address. The KOSync
  wire constants used by production code and the Grimmory contract test
  double are deterministically generated from pinned public counterparty
  sources (Grimmory, KOReader, reference `koreader-sync-server`, and
  Kobalt) via `tools/generate_contract.py`.
- KOSync has **no "get all progress" endpoint** — progress is per
  document hash. The proxy doesn't need one: it sees every update as
  it flows through.
- Document identity is KOReader's partial-MD5 document hash; the
  proxy matches the synced hash to the local book file to write the
  Boox library row (write path proven by the reference plugin in
  `./onyx-plugin`, MIT, by Tukks — reference only, not part of this
  project's tree; see VIABILITY.md for the full evidence trail, which
  remains valid for the write path and protocol details).

### Configuration screen

- Upstream KOSync server URL
- Username
- KOReader-sync password (**a separate credential** from any
  server-account password — it is the password whose MD5 is the
  `x-auth-key`)
- Proxy listen port
- Sync status / last-forwarded state (last sync time, last forwarded
  update, queued-update count, last error)
- Battery-whitelist setup step (see Listener model)

## Build & install

GitHub Actions builds a release APK on tagged releases and publishes
it to GitHub Releases, so the app can be installed and auto-updated
via **Obtainium**. Release signing is wired to GitHub Actions secrets
(`KEYSTORE_BASE64`, `KEYSTORE_PASSWORD`, `KEY_ALIAS`, `KEY_PASSWORD`);
no keystore is committed to the repo.

## Status

Proxy architecture adopted. Supersedes the
original companion-app (pull/poll) design — see "Superseded design"
below. VIABILITY.md's protocol and Onyx-write evidence carries over;
its polling architecture does not.

## Superseded design

The original design was a standalone companion app that *pulled*
progress from the KOSync server per book hash on a schedule and wrote
it into the Boox library. It was viable (VIABILITY.md, 2026-12-14,
"VIABLE WITH CAVEATS") but required periodic polling — exactly the
battery cost the proxy design eliminates. The companion design is
**superseded** and retained in git history for reference only.

## Target

BOOX Go 7 first; any Android-based Onyx device in principle.

## Considered and rejected: Android-native IPC instead of the loopback listener

Alternatives to the loopback KOSync listener were considered: explicit
intents/broadcasts, a bound service / AIDL interface, and a
ContentProvider write performed by Kobalt — including the variant
that patches Kobalt to emit one of these. All were rejected:

1. **No battery win.** The blocking loopback `accept()` is already
   fully event-driven with zero idle cost; a Binder call wakes the
   Bridge the same way a TCP connection to loopback does.
2. **Merge debt.** Every IPC option requires forking or patching
   Kobalt, a fast-moving beta — a perpetual merge burden for no
   functional gain.
3. **Disproportionate invasiveness.** Kobalt is Qt-based, so
   Android-native IPC glue inside it is far more invasive than the
   size of the feature warrants.
4. **Generality is a project goal.** The KOSync proxy works for
   KOReader and any other KOSync client unchanged; a Kobalt-specific
   hook would not.

The loopback proxy stands as the design.
