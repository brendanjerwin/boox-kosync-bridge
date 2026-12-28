package com.booxkosync.bridge.domain

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Assert.fail
import org.junit.Test
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.locks.ReentrantLock

class TailnetConnectionPolicyTest {

    private fun url(raw: String): BaseUrl = requireNotNull(BaseUrl.parseOrNull(raw))

    @Test
    fun budgetRejectsInvalidParametersExplicitly() {
        fun assertInvalid(block: () -> TailnetConnectionBudget) {
            try {
                block()
                fail("Expected IllegalArgumentException")
            } catch (_: IllegalArgumentException) {
                // expected
            }
        }

        assertInvalid { TailnetConnectionBudget(0, 100, 10, 50, 0.25) }
        assertInvalid { TailnetConnectionBudget(1000, 0, 10, 50, 0.25) }
        assertInvalid { TailnetConnectionBudget(1000, 1001, 10, 50, 0.25) }
        assertInvalid { TailnetConnectionBudget(1000, 500, 0, 50, 0.25) }
        assertInvalid { TailnetConnectionBudget(1000, 500, 100, 50, 0.25) }
        assertInvalid { TailnetConnectionBudget(1000, 500, 50, 100, -0.01) }
        assertInvalid { TailnetConnectionBudget(1000, 500, 50, 100, 1.01) }
        assertInvalid { TailnetConnectionBudget(1000, 500, 50, 100, Double.NaN) }
        assertInvalid { TailnetConnectionBudget(1000, 500, 50, 100, Double.POSITIVE_INFINITY) }
    }

    @Test
    fun backoffMathComputesExponentialProgressionJitterOverflowSafetyAndDeadlineBounds() {
        val budget = TailnetConnectionBudget(
            overallDeadlineMs = 12_000L,
            perProbeTimeoutMs = 1_500L,
            initialBackoffMs = 250L,
            maxBackoffMs = 1_500L,
            jitterRatio = 0.25
        )

        // Exponential base with zero jitter: 250, 500, 1000, 1500, 1500
        assertEquals(250L, TailnetBackoffMath.nextDelayBeforeRetryMs(1, budget, 0.0, 10_000L))
        assertEquals(500L, TailnetBackoffMath.nextDelayBeforeRetryMs(2, budget, 0.0, 10_000L))
        assertEquals(1_000L, TailnetBackoffMath.nextDelayBeforeRetryMs(3, budget, 0.0, 10_000L))
        assertEquals(1_500L, TailnetBackoffMath.nextDelayBeforeRetryMs(4, budget, 0.0, 10_000L))
        assertEquals(1_500L, TailnetBackoffMath.nextDelayBeforeRetryMs(50, budget, 0.0, 10_000L))

        // Additive jitter: at attempt 3 (base=1000, maxJitter=250)
        assertEquals(1_125L, TailnetBackoffMath.nextDelayBeforeRetryMs(3, budget, 0.5, 10_000L))
        assertEquals(1_250L, TailnetBackoffMath.nextDelayBeforeRetryMs(3, budget, 0.9999, 10_000L))

        // Returns null when remaining budget cannot fit sleep + probe (no pointless trailing sleep)
        assertNull(TailnetBackoffMath.nextDelayBeforeRetryMs(1, budget, 0.0, 250L))
        assertNull(TailnetBackoffMath.nextDelayBeforeRetryMs(1, budget, 0.0, 200L))
        assertNull(TailnetBackoffMath.nextDelayBeforeRetryMs(1, budget, 0.0, 0L))
        assertEquals(250L, TailnetBackoffMath.nextDelayBeforeRetryMs(1, budget, 0.0, 251L))

        // Per-probe timeout bounds
        assertEquals(1_500L, TailnetBackoffMath.nextProbeTimeoutMs(budget, 5_000L))
        assertEquals(400L, TailnetBackoffMath.nextProbeTimeoutMs(budget, 400L))
        assertNull(TailnetBackoffMath.nextProbeTimeoutMs(budget, 0L))
        assertNull(TailnetBackoffMath.nextProbeTimeoutMs(budget, -10L))
    }

    @Test
    fun nonTailnetLanAndPublicServersBypassPolicyWithZeroSideEffects() {
        val policy = TailnetConnectionPolicy(
            tunnelRequester = object : TailscaleTunnelRequester {
                override fun currentVpnTransportState(): VpnTransportState = throw AssertionError("must not check VPN")
                override fun requestConnect(): TailscaleConnectRequestResult = throw AssertionError("must not fire intent")
            },
            reachabilityProbe = object : EndpointReachabilityProbe {
                override fun probe(endpoint: ServerEndpoint, timeoutMs: Long): ReachabilityProbeResult =
                    throw AssertionError("must not probe non-tailnet $endpoint")
            },
            budget = TailnetConnectionBudget.DEFAULT,
            monotonicTimeMs = { throw AssertionError("must not read clock") },
            sleeper = { throw AssertionError("must not sleep") },
            jitterSource = { throw AssertionError("must not sample jitter") },
            singleFlightLock = ReentrantLock()
        )

        assertEquals(EnsureTailnetOutcome.NotTailnet, policy.ensureConnection(url("https://sync.koreader.rocks")))
        assertEquals(EnsureTailnetOutcome.NotTailnet, policy.ensureConnection(url("http://192.168.1.25:8080/kosync")))
        assertEquals(EnsureTailnetOutcome.NotTailnet, policy.ensureConnection(url("http://10.0.0.8/sync")))
        assertEquals(EnsureTailnetOutcome.NotTailnet, policy.ensureConnection(url("http://127.0.0.1:8080")))
    }

    @Test
    fun activeVpnWithReachableServerShortCircuitsWithoutFiringIntent() {
        var now = 1_000L
        var intentCount = 0
        val probeTimeouts = mutableListOf<Long>()
        val policy = TailnetConnectionPolicy(
            tunnelRequester = object : TailscaleTunnelRequester {
                override fun currentVpnTransportState() = VpnTransportState.ACTIVE
                override fun requestConnect(): TailscaleConnectRequestResult {
                    intentCount++
                    return TailscaleConnectRequestResult.Requested
                }
            },
            reachabilityProbe = object : EndpointReachabilityProbe {
                override fun probe(endpoint: ServerEndpoint, timeoutMs: Long): ReachabilityProbeResult {
                    assertEquals(ServerEndpoint("node.tailnet.ts.net", 443), endpoint)
                    probeTimeouts.add(timeoutMs)
                    now += 25L
                    return ReachabilityProbeResult.Reachable
                }
            },
            budget = TailnetConnectionBudget.DEFAULT,
            monotonicTimeMs = { now },
            sleeper = { fail("must not sleep when already reachable") },
            jitterSource = { 0.0 },
            singleFlightLock = ReentrantLock()
        )

        val outcome = policy.ensureConnection(url("https://node.tailnet.ts.net/api/sync"))
        assertEquals(EnsureTailnetOutcome.AlreadyConnected, outcome)
        assertEquals("must not wake Tailscale when VPN is already active and reachable", 0, intentCount)
        assertEquals(listOf(1_500L), probeTimeouts)
    }

    @Test
    fun inactiveVpnWhenTailscaleAppNotInstalledFailsExplicitlyWithZeroProbes() {
        var intentCount = 0
        val policy = TailnetConnectionPolicy(
            tunnelRequester = object : TailscaleTunnelRequester {
                override fun currentVpnTransportState() = VpnTransportState.INACTIVE
                override fun requestConnect(): TailscaleConnectRequestResult {
                    intentCount++
                    return TailscaleConnectRequestResult.AppNotInstalled("Tailscale Android app (com.tailscale.ipn) is not installed")
                }
            },
            reachabilityProbe = object : EndpointReachabilityProbe {
                override fun probe(endpoint: ServerEndpoint, timeoutMs: Long): ReachabilityProbeResult =
                    throw AssertionError("must not probe when Tailscale app is missing")
            },
            budget = TailnetConnectionBudget.DEFAULT,
            monotonicTimeMs = { 100L },
            sleeper = { fail("must not sleep when Tailscale app is missing") },
            jitterSource = { 0.0 },
            singleFlightLock = ReentrantLock()
        )

        val outcome = policy.ensureConnection(url("http://100.64.10.20:8080/sync"))
        assertTrue(outcome is EnsureTailnetOutcome.TailscaleUnavailable)
        assertTrue((outcome as EnsureTailnetOutcome.TailscaleUnavailable).reason.contains("com.tailscale.ipn"))
        assertEquals(1, intentCount)
    }

    @Test
    fun inactiveVpnFiresIntentOnceAndRetriesWithExponentialBackoffAndJitterUntilReachable() {
        var now = 0L
        var intentCount = 0
        val probeTimeouts = mutableListOf<Long>()
        val sleeps = mutableListOf<Long>()
        val jitterSamples = ArrayDeque(listOf(0.5, 0.0)) // attempt 1 -> 250 + 31 = 281, attempt 2 -> 500 + 0 = 500
        var probeCalls = 0

        val budget = TailnetConnectionBudget(
            overallDeadlineMs = 10_000L,
            perProbeTimeoutMs = 1_500L,
            initialBackoffMs = 250L,
            maxBackoffMs = 1_500L,
            jitterRatio = 0.25
        )
        val policy = TailnetConnectionPolicy(
            tunnelRequester = object : TailscaleTunnelRequester {
                override fun currentVpnTransportState() = VpnTransportState.INACTIVE
                override fun requestConnect(): TailscaleConnectRequestResult {
                    intentCount++
                    return TailscaleConnectRequestResult.Requested
                }
            },
            reachabilityProbe = object : EndpointReachabilityProbe {
                override fun probe(endpoint: ServerEndpoint, timeoutMs: Long): ReachabilityProbeResult {
                    assertEquals(ServerEndpoint("100.100.10.5", 8443), endpoint)
                    probeTimeouts.add(timeoutMs)
                    probeCalls++
                    now += 100L
                    return if (probeCalls < 3) {
                        ReachabilityProbeResult.Unreachable("connect refused #$probeCalls")
                    } else {
                        ReachabilityProbeResult.Reachable
                    }
                }
            },
            budget = budget,
            monotonicTimeMs = { now },
            sleeper = { ms ->
                sleeps.add(ms)
                now += ms
            },
            jitterSource = { jitterSamples.removeFirst() },
            singleFlightLock = ReentrantLock()
        )

        val outcome = policy.ensureConnection(url("https://100.100.10.5:8443/sync"))
        assertEquals(1, intentCount)
        assertEquals(listOf(1_500L, 1_500L, 1_500L), probeTimeouts)
        assertEquals(listOf(281L, 500L), sleeps)
        assertEquals(EnsureTailnetOutcome.Connected(attempts = 3, elapsedMs = 1_081L), outcome)
    }

    @Test
    fun activeVpnButUnreachableDispatchesIntentAndRetriesWithinSingleOverallDeadline() {
        var now = 0L
        var intentCount = 0
        var probeCalls = 0
        val policy = TailnetConnectionPolicy(
            tunnelRequester = object : TailscaleTunnelRequester {
                override fun currentVpnTransportState() = VpnTransportState.ACTIVE
                override fun requestConnect(): TailscaleConnectRequestResult {
                    intentCount++
                    return TailscaleConnectRequestResult.Requested
                }
            },
            reachabilityProbe = object : EndpointReachabilityProbe {
                override fun probe(endpoint: ServerEndpoint, timeoutMs: Long): ReachabilityProbeResult {
                    probeCalls++
                    now += 200L
                    return if (probeCalls == 1) {
                        ReachabilityProbeResult.Unreachable("stale tunnel")
                    } else {
                        ReachabilityProbeResult.Reachable
                    }
                }
            },
            budget = TailnetConnectionBudget(
                overallDeadlineMs = 2_000L,
                perProbeTimeoutMs = 1_000L,
                initialBackoffMs = 200L,
                maxBackoffMs = 500L,
                jitterRatio = 0.0
            ),
            monotonicTimeMs = { now },
            sleeper = { now += it },
            jitterSource = { 0.0 },
            singleFlightLock = ReentrantLock()
        )

        val outcome = policy.ensureConnection(url("https://reader.tail123.ts.net"))
        assertEquals(1, intentCount)
        assertEquals(EnsureTailnetOutcome.Connected(attempts = 2, elapsedMs = 400L), outcome)
    }

    @Test
    fun unknownVpnStateNeverAssumesConnectedAndDispatchesIntent() {
        var intentCount = 0
        val policy = TailnetConnectionPolicy(
            tunnelRequester = object : TailscaleTunnelRequester {
                override fun currentVpnTransportState() = VpnTransportState.UNKNOWN
                override fun requestConnect(): TailscaleConnectRequestResult {
                    intentCount++
                    return TailscaleConnectRequestResult.Requested
                }
            },
            reachabilityProbe = object : EndpointReachabilityProbe {
                override fun probe(endpoint: ServerEndpoint, timeoutMs: Long) = ReachabilityProbeResult.Reachable
            },
            budget = TailnetConnectionBudget.DEFAULT,
            monotonicTimeMs = { 500L },
            sleeper = { fail("no sleep needed after immediate probe success") },
            jitterSource = { 0.0 },
            singleFlightLock = ReentrantLock()
        )

        val outcome = policy.ensureConnection(url("https://host.tail123.ts.net"))
        assertEquals(1, intentCount)
        assertEquals(EnsureTailnetOutcome.Connected(attempts = 1, elapsedMs = 0L), outcome)
    }

    @Test
    fun enforcesOverallDeadlineClampsFinalProbeAndSkipsFruitlessTrailingSleep() {
        var now = 0L
        val probeTimeouts = mutableListOf<Long>()
        val sleeps = mutableListOf<Long>()
        val budget = TailnetConnectionBudget(
            overallDeadlineMs = 1_000L,
            perProbeTimeoutMs = 400L,
            initialBackoffMs = 200L,
            maxBackoffMs = 500L,
            jitterRatio = 0.0
        )
        val policy = TailnetConnectionPolicy(
            tunnelRequester = object : TailscaleTunnelRequester {
                override fun currentVpnTransportState() = VpnTransportState.INACTIVE
                override fun requestConnect() = TailscaleConnectRequestResult.Requested
            },
            reachabilityProbe = object : EndpointReachabilityProbe {
                override fun probe(endpoint: ServerEndpoint, timeoutMs: Long): ReachabilityProbeResult {
                    probeTimeouts.add(timeoutMs)
                    now += timeoutMs // simulate each probe timing out completely
                    return ReachabilityProbeResult.Unreachable("timed out")
                }
            },
            budget = budget,
            monotonicTimeMs = { now },
            sleeper = { ms ->
                sleeps.add(ms)
                now += ms
            },
            jitterSource = { 0.0 },
            singleFlightLock = ReentrantLock()
        )

        val outcome = policy.ensureConnection(url("http://100.64.0.1:8080"))
        assertTrue(outcome is EnsureTailnetOutcome.TimedOut)
        val timedOut = outcome as EnsureTailnetOutcome.TimedOut
        // Attempt 1: timeout 400ms (now=400), sleep 200ms (now=600)
        // Attempt 2: timeout 400ms (now=1000), remaining=0 -> stop cleanly without sleeping
        assertEquals(listOf(400L, 400L), probeTimeouts)
        assertEquals(listOf(200L), sleeps)
        assertEquals(2, timedOut.attempts)
        assertEquals(1_000L, timedOut.elapsedMs)
        assertEquals("timed out", timedOut.lastError)
    }

    @Test
    fun restoresInterruptFlagWhenInterruptedDuringBackoffSleep() {
        val policy = TailnetConnectionPolicy(
            tunnelRequester = object : TailscaleTunnelRequester {
                override fun currentVpnTransportState() = VpnTransportState.INACTIVE
                override fun requestConnect() = TailscaleConnectRequestResult.Requested
            },
            reachabilityProbe = object : EndpointReachabilityProbe {
                override fun probe(endpoint: ServerEndpoint, timeoutMs: Long) =
                    ReachabilityProbeResult.Unreachable("still down")
            },
            budget = TailnetConnectionBudget.DEFAULT,
            monotonicTimeMs = { 0L },
            sleeper = { throw InterruptedException("stop") },
            jitterSource = { 0.0 },
            singleFlightLock = ReentrantLock()
        )

        try {
            val outcome = policy.ensureConnection(url("https://node.tail.ts.net"))
            assertTrue(outcome is EnsureTailnetOutcome.Interrupted)
            assertTrue("interrupt flag must be restored", Thread.currentThread().isInterrupted)
        } finally {
            Thread.interrupted() // clear interrupt flag for subsequent tests on this thread
        }
    }

    @Test
    fun serializesConcurrentTailnetRequestsSoOnlyOneConnectIntentFires() {
        val lock = ReentrantLock()
        val intentCalls = AtomicInteger(0)
        val firstInProbe = CountDownLatch(1)
        val releaseFirstProbe = CountDownLatch(1)
        val vpnActive = AtomicBoolean(false)

        val policy = TailnetConnectionPolicy(
            tunnelRequester = object : TailscaleTunnelRequester {
                override fun currentVpnTransportState(): VpnTransportState =
                    if (vpnActive.get()) VpnTransportState.ACTIVE else VpnTransportState.INACTIVE

                override fun requestConnect(): TailscaleConnectRequestResult {
                    intentCalls.incrementAndGet()
                    return TailscaleConnectRequestResult.Requested
                }
            },
            reachabilityProbe = object : EndpointReachabilityProbe {
                override fun probe(endpoint: ServerEndpoint, timeoutMs: Long): ReachabilityProbeResult {
                    if (!vpnActive.get()) {
                        firstInProbe.countDown()
                        releaseFirstProbe.await(5, TimeUnit.SECONDS)
                        vpnActive.set(true)
                    }
                    return ReachabilityProbeResult.Reachable
                }
            },
            budget = TailnetConnectionBudget.DEFAULT,
            monotonicTimeMs = { System.nanoTime() / 1_000_000L },
            sleeper = { Thread.sleep(it) },
            jitterSource = { 0.0 },
            singleFlightLock = lock
        )

        val pool = Executors.newFixedThreadPool(2)
        try {
            val f1 = pool.submit<EnsureTailnetOutcome> {
                policy.ensureConnection(url("https://node.tailnet.ts.net"))
            }
            assertTrue(firstInProbe.await(5, TimeUnit.SECONDS))

            val f2 = pool.submit<EnsureTailnetOutcome> {
                policy.ensureConnection(url("https://node.tailnet.ts.net"))
            }
            Thread.sleep(50L)
            assertFalse("second caller must wait on single-flight lock", f2.isDone)

            releaseFirstProbe.countDown()
            val out1 = f1.get(5, TimeUnit.SECONDS)
            val out2 = f2.get(5, TimeUnit.SECONDS)

            assertTrue(out1 is EnsureTailnetOutcome.Connected)
            assertEquals(EnsureTailnetOutcome.AlreadyConnected, out2)
            assertEquals("only one CONNECT_VPN intent must fire for concurrent requests", 1, intentCalls.get())
        } finally {
            pool.shutdownNow()
        }
    }
}
