package com.booxkosync.bridge.tailnet

import com.booxkosync.bridge.domain.EndpointReachabilityProbe
import com.booxkosync.bridge.domain.ReachabilityProbeResult
import com.booxkosync.bridge.domain.ServerEndpoint
import com.booxkosync.bridge.domain.TailnetConnectionBudget
import com.booxkosync.bridge.domain.TailnetConnectionEnsurer
import com.booxkosync.bridge.domain.TailnetConnectionPolicy
import com.booxkosync.bridge.domain.TailscaleConnectRequestResult
import com.booxkosync.bridge.domain.TailscaleTunnelRequester
import com.booxkosync.bridge.domain.VpnTransportState
import java.util.concurrent.locks.ReentrantLock

/**
 * Shared test [TailnetConnectionEnsurer] helpers.
 *
 * [assertNeverInvokedForNonTailnet] runs the real [TailnetConnectionPolicy]
 * backed by failing ports so every non-tailnet (LAN / loopback / public) test
 * proves at runtime that neither Tailscale intents nor reachability probes are
 * ever touched.
 */
object TestTailnetEnsurers {

    fun assertNeverInvokedForNonTailnet(): TailnetConnectionEnsurer = TailnetConnectionPolicy(
        tunnelRequester = object : TailscaleTunnelRequester {
            override fun currentVpnTransportState(): VpnTransportState {
                throw AssertionError("Tailscale VPN state must not be queried for non-tailnet URL")
            }

            override fun requestConnect(): TailscaleConnectRequestResult {
                throw AssertionError("Tailscale connect intent must not be fired for non-tailnet URL")
            }
        },
        reachabilityProbe = object : EndpointReachabilityProbe {
            override fun probe(endpoint: ServerEndpoint, timeoutMs: Long): ReachabilityProbeResult {
                throw AssertionError("Tailnet reachability probe must not run for non-tailnet URL $endpoint")
            }
        },
        budget = TailnetConnectionBudget.DEFAULT,
        monotonicTimeMs = { 0L },
        sleeper = { throw AssertionError("Must not sleep for non-tailnet URL") },
        jitterSource = { 0.0 },
        singleFlightLock = ReentrantLock()
    )
}
