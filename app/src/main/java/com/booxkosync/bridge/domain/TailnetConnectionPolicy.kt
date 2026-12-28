package com.booxkosync.bridge.domain

import java.util.concurrent.TimeUnit
import java.util.concurrent.locks.ReentrantLock

/**
 * Verified Tailscale Android app intent contract.
 *
 * Verified directly against `tailscale/tailscale-android`
 * (`main` @ `a160125fdda6341ee68e7f37eda820282f31a538`, 2026-12-28):
 * - `android/build.gradle.kts`: `namespace = "com.tailscale.ipn"`
 * - `android/src/main/AndroidManifest.xml`: exported `<receiver android:name="IPNReceiver">`
 *   filtering `<action android:name="com.tailscale.ipn.CONNECT_VPN" />`
 * - `android/src/main/java/com/tailscale/ipn/IPNReceiver.java`:
 *   `public static final String INTENT_CONNECT_VPN = "com.tailscale.ipn.CONNECT_VPN";`
 *   which enqueues expedited `StartVPNWorker` (with `FOREGROUND_SERVICE_TYPE_SYSTEM_EXEMPTED`
 *   foreground info) to start `IPNService` (`ACTION_START_VPN`).
 *
 * The BroadcastReceiver path (`IPNReceiver`) is used rather than `AutomationActivity`
 * because the proxy runs in a background ForegroundService / WorkManager Worker while
 * the reader app holds foreground focus — Android 10+ Background Activity Launch (BAL)
 * silently drops background `startActivity()` calls, whereas an explicit broadcast to
 * `IPNReceiver` works from both background and foreground without stealing focus or
 * flashing e-ink screens, and supports all Tailscale Android releases since v1.40.0.
 */
object TailscaleIntentContract {
    const val PACKAGE_NAME = "com.tailscale.ipn"
    const val ACTION_CONNECT_VPN = "com.tailscale.ipn.CONNECT_VPN"
    const val RECEIVER_CLASS_NAME = "com.tailscale.ipn.IPNReceiver"
}

/**
 * Strict, validated timing budget for raising a tailnet tunnel and confirming
 * server reachability.
 *
 * Enforces bounded overall deadline, bounded per-probe timeouts, capped
 * exponential backoff, and bounded jitter ratio — invalid values throw
 * immediately instead of silently defaulting.
 */
data class TailnetConnectionBudget(
    val overallDeadlineMs: Long,
    val perProbeTimeoutMs: Long,
    val initialBackoffMs: Long,
    val maxBackoffMs: Long,
    val jitterRatio: Double
) {
    init {
        require(overallDeadlineMs > 0L) {
            "overallDeadlineMs must be > 0, was $overallDeadlineMs"
        }
        require(perProbeTimeoutMs > 0L) {
            "perProbeTimeoutMs must be > 0, was $perProbeTimeoutMs"
        }
        require(perProbeTimeoutMs <= overallDeadlineMs) {
            "perProbeTimeoutMs ($perProbeTimeoutMs) must be <= overallDeadlineMs ($overallDeadlineMs)"
        }
        require(initialBackoffMs > 0L) {
            "initialBackoffMs must be > 0, was $initialBackoffMs"
        }
        require(maxBackoffMs >= initialBackoffMs) {
            "maxBackoffMs ($maxBackoffMs) must be >= initialBackoffMs ($initialBackoffMs)"
        }
        require(jitterRatio.isFinite() && jitterRatio in 0.0..1.0) {
            "jitterRatio must be finite in [0.0, 1.0], was $jitterRatio"
        }
    }

    companion object {
        /**
         * Production budget tuned for Tailscale Android tunnel bring-up:
         * - 12 s overall deadline (covers cold-start WireGuard/DERP handshake while
         *   staying bounded for local sync and WorkManager retries)
         * - 1.5 s per-probe timeout (prevents a dropped SYN to `100.64.0.0/10` from
         *   consuming the entire budget before retrying once `tun0` comes up)
         * - Exponential backoff `250 ms -> 500 ms -> 1000 ms -> 1500 ms` with up to
         *   25% additive jitter to avoid lockstep retries
         */
        val DEFAULT = TailnetConnectionBudget(
            overallDeadlineMs = 12_000L,
            perProbeTimeoutMs = 1_500L,
            initialBackoffMs = 250L,
            maxBackoffMs = 1_500L,
            jitterRatio = 0.25
        )
    }
}

/**
 * Pure, deterministic retry/backoff/deadline calculations (zero I/O, zero clocks,
 * zero randomness — caller supplies [jitterSample] in `[0.0, 1.0)`).
 */
object TailnetBackoffMath {

    /**
     * Computes the per-call probe timeout strictly bounded by both
     * [budget.perProbeTimeoutMs] and [remainingBudgetMs]. Returns `null` when
     * no time remains in the overall deadline.
     */
    fun nextProbeTimeoutMs(
        budget: TailnetConnectionBudget,
        remainingBudgetMs: Long
    ): Long? {
        if (remainingBudgetMs <= 0L) return null
        return minOf(budget.perProbeTimeoutMs, remainingBudgetMs)
    }

    /**
     * Computes the exponential backoff + additive jitter sleep duration before
     * the next retry after 1-based [failedAttempt] (`1, 2, 3, ...`).
     *
     * Returns `null` when [remainingBudgetMs] is exhausted OR sleeping the
     * computed backoff would leave zero milliseconds for another probe —
     * preventing fruitless trailing sleeps right into deadline expiration.
     */
    fun nextDelayBeforeRetryMs(
        failedAttempt: Int,
        budget: TailnetConnectionBudget,
        jitterSample: Double,
        remainingBudgetMs: Long
    ): Long? {
        require(failedAttempt >= 1) { "failedAttempt must be >= 1, was $failedAttempt" }
        require(jitterSample.isFinite() && jitterSample >= 0.0 && jitterSample < 1.0) {
            "jitterSample must be finite in [0.0, 1.0), was $jitterSample"
        }
        if (remainingBudgetMs <= 0L) return null

        val shift = (failedAttempt - 1).coerceAtMost(30)
        val rawExponential = try {
            Math.multiplyExact(budget.initialBackoffMs, 1L shl shift)
        } catch (_: ArithmeticException) {
            Long.MAX_VALUE
        }
        val cappedBase = minOf(rawExponential, budget.maxBackoffMs)
        val maxJitterMs = (cappedBase.toDouble() * budget.jitterRatio).toLong().coerceAtLeast(0L)
        val jitterMs = (jitterSample * (maxJitterMs + 1L)).toLong().coerceAtMost(maxJitterMs)
        val totalDelay = try {
            Math.addExact(cappedBase, jitterMs)
        } catch (_: ArithmeticException) {
            Long.MAX_VALUE
        }

        return if (totalDelay < remainingBudgetMs) totalDelay else null
    }
}

/**
 * Device VPN transport state observed by the platform adapter.
 */
enum class VpnTransportState {
    ACTIVE,
    INACTIVE,
    UNKNOWN
}

/**
 * Outcome of firing the platform Tailscale connect intent.
 */
sealed class TailscaleConnectRequestResult {
    data object Requested : TailscaleConnectRequestResult()
    data class AppNotInstalled(val reason: String) : TailscaleConnectRequestResult()
    data class DispatchFailed(val reason: String) : TailscaleConnectRequestResult()
}

/**
 * Outcome of a single bounded reachability probe to a [ServerEndpoint].
 */
sealed class ReachabilityProbeResult {
    data object Reachable : ReachabilityProbeResult()
    data class Unreachable(val reason: String) : ReachabilityProbeResult()
}

/**
 * Domain port implemented by the Android Tailscale intent adapter.
 */
interface TailscaleTunnelRequester {
    fun currentVpnTransportState(): VpnTransportState
    fun requestConnect(): TailscaleConnectRequestResult
}

/**
 * Domain port implemented by the bounded network reachability probe adapter.
 */
interface EndpointReachabilityProbe {
    fun probe(endpoint: ServerEndpoint, timeoutMs: Long): ReachabilityProbeResult
}

/**
 * Outcome of ensuring a tailnet connection before forwarding an upstream KOSync request.
 */
sealed class EnsureTailnetOutcome {
    /** Target server is LAN/loopback/public — Tailscale policy does not apply. */
    data object NotTailnet : EnsureTailnetOutcome()

    /** Target is on a tailnet and was already reachable over an active VPN (no intent fired). */
    data object AlreadyConnected : EnsureTailnetOutcome()

    /** Tailscale connect intent was dispatched and the target became reachable within budget. */
    data class Connected(val attempts: Int, val elapsedMs: Long) : EnsureTailnetOutcome()

    /** Tailscale Android app is missing or cannot accept the connect intent (explicit failure). */
    data class TailscaleUnavailable(val reason: String) : EnsureTailnetOutcome()

    /** Target did not become reachable before the bounded overall deadline expired. */
    data class TimedOut(
        val endpoint: ServerEndpoint,
        val attempts: Int,
        val elapsedMs: Long,
        val lastError: String
    ) : EnsureTailnetOutcome()

    /** Calling thread was interrupted while waiting for tunnel bring-up. */
    data class Interrupted(val endpoint: ServerEndpoint) : EnsureTailnetOutcome()
}

/**
 * Port consumed by the upstream KOSync transport before forwarding.
 */
interface TailnetConnectionEnsurer {
    fun ensureConnection(baseUrl: BaseUrl): EnsureTailnetOutcome
}

/**
 * Pure domain policy ensuring a Tailscale tunnel is up and the target server
 * is reachable before forwarding to a tailnet address.
 *
 * Invariants:
 * - Zero overhead and zero side effects for non-tailnet (LAN/public) URLs.
 * - Event-driven on forward attempts only (no background timers or polling).
 * - Avoids firing redundant `CONNECT_VPN` broadcasts when a VPN transport is
 *   already active and a bounded reachability probe succeeds immediately.
 * - Fails explicitly (never silently skips) when the Tailscale app is not
 *   installed or cannot accept the connect intent.
 * - Strictly enforces an overall deadline across lock acquisition, per-probe
 *   timeouts, and exponential-backoff + jitter retries.
 * - Serializes concurrent bring-up requests via [singleFlightLock] so parallel
 *   sync requests do not fire overlapping `CONNECT_VPN` broadcasts that cancel
 *   each other via Tailscale's `ExistingWorkPolicy.REPLACE`.
 */
class TailnetConnectionPolicy(
    private val tunnelRequester: TailscaleTunnelRequester,
    private val reachabilityProbe: EndpointReachabilityProbe,
    private val budget: TailnetConnectionBudget,
    private val monotonicTimeMs: () -> Long,
    private val sleeper: (Long) -> Unit,
    private val jitterSource: () -> Double,
    private val singleFlightLock: ReentrantLock = SHARED_CONNECT_LOCK
) : TailnetConnectionEnsurer {

    override fun ensureConnection(baseUrl: BaseUrl): EnsureTailnetOutcome {
        val classification = TailnetAddress.classify(baseUrl)
        if (!classification.isTailnet) {
            return EnsureTailnetOutcome.NotTailnet
        }

        val endpoint = baseUrl.endpoint
        val startMs = monotonicTimeMs()
        val deadlineMs = startMs + budget.overallDeadlineMs

        val lockWaitMs = (deadlineMs - monotonicTimeMs()).coerceAtLeast(0L)
        val acquired = try {
            singleFlightLock.tryLock(lockWaitMs, TimeUnit.MILLISECONDS)
        } catch (_: InterruptedException) {
            Thread.currentThread().interrupt()
            return EnsureTailnetOutcome.Interrupted(endpoint)
        }
        if (!acquired) {
            return EnsureTailnetOutcome.TimedOut(
                endpoint = endpoint,
                attempts = 0,
                elapsedMs = (monotonicTimeMs() - startMs).coerceAtLeast(0L),
                lastError = "Timed out waiting for in-flight Tailscale connection attempt"
            )
        }

        try {
            return ensureLocked(endpoint, startMs, deadlineMs)
        } finally {
            singleFlightLock.unlock()
        }
    }

    private fun ensureLocked(
        endpoint: ServerEndpoint,
        startMs: Long,
        deadlineMs: Long
    ): EnsureTailnetOutcome {
        var attempts = 0
        var lastError = "No reachability probe completed before deadline"

        // Fast path: when a VPN transport is already active, verify reachability
        // once with a bounded timeout before waking Tailscale's broadcast worker.
        if (tunnelRequester.currentVpnTransportState() == VpnTransportState.ACTIVE) {
            val fastTimeout = TailnetBackoffMath.nextProbeTimeoutMs(
                budget = budget,
                remainingBudgetMs = deadlineMs - monotonicTimeMs()
            ) ?: return EnsureTailnetOutcome.TimedOut(
                endpoint = endpoint,
                attempts = attempts,
                elapsedMs = (monotonicTimeMs() - startMs).coerceAtLeast(0L),
                lastError = lastError
            )
            attempts++
            when (val probe = reachabilityProbe.probe(endpoint, fastTimeout)) {
                ReachabilityProbeResult.Reachable -> return EnsureTailnetOutcome.AlreadyConnected
                is ReachabilityProbeResult.Unreachable -> lastError = probe.reason
            }
        }

        // Tunnel is inactive, unknown, or active-but-unreachable: dispatch the
        // Tailscale connect intent. Missing app or dispatch failure is explicit.
        when (val connectResult = tunnelRequester.requestConnect()) {
            is TailscaleConnectRequestResult.AppNotInstalled ->
                return EnsureTailnetOutcome.TailscaleUnavailable(connectResult.reason)
            is TailscaleConnectRequestResult.DispatchFailed ->
                return EnsureTailnetOutcome.TailscaleUnavailable(connectResult.reason)
            TailscaleConnectRequestResult.Requested -> Unit
        }

        // Wait for the server to become reachable within the remaining overall
        // deadline using per-probe timeouts and exponential backoff + jitter.
        var failedAfterIntent = 0
        while (true) {
            val remainingBeforeProbe = deadlineMs - monotonicTimeMs()
            val probeTimeout = TailnetBackoffMath.nextProbeTimeoutMs(budget, remainingBeforeProbe)
                ?: return EnsureTailnetOutcome.TimedOut(
                    endpoint = endpoint,
                    attempts = attempts,
                    elapsedMs = (monotonicTimeMs() - startMs).coerceAtLeast(0L),
                    lastError = lastError
                )

            attempts++
            when (val probe = reachabilityProbe.probe(endpoint, probeTimeout)) {
                ReachabilityProbeResult.Reachable -> {
                    return EnsureTailnetOutcome.Connected(
                        attempts = attempts,
                        elapsedMs = (monotonicTimeMs() - startMs).coerceAtLeast(0L)
                    )
                }
                is ReachabilityProbeResult.Unreachable -> {
                    lastError = probe.reason
                }
            }

            failedAfterIntent++
            val remainingAfterProbe = deadlineMs - monotonicTimeMs()
            val delayMs = TailnetBackoffMath.nextDelayBeforeRetryMs(
                failedAttempt = failedAfterIntent,
                budget = budget,
                jitterSample = jitterSource(),
                remainingBudgetMs = remainingAfterProbe
            ) ?: return EnsureTailnetOutcome.TimedOut(
                endpoint = endpoint,
                attempts = attempts,
                elapsedMs = (monotonicTimeMs() - startMs).coerceAtLeast(0L),
                lastError = lastError
            )

            try {
                sleeper(delayMs)
            } catch (_: InterruptedException) {
                Thread.currentThread().interrupt()
                return EnsureTailnetOutcome.Interrupted(endpoint)
            }
        }
    }

    companion object {
        internal val SHARED_CONNECT_LOCK = ReentrantLock()
    }
}
