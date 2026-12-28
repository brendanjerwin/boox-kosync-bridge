package com.booxkosync.bridge.tailnet

import android.content.Context
import com.booxkosync.bridge.domain.TailnetConnectionBudget
import com.booxkosync.bridge.domain.TailnetConnectionEnsurer
import com.booxkosync.bridge.domain.TailnetConnectionPolicy
import java.io.Closeable
import java.util.concurrent.ThreadLocalRandom

/**
 * [TailnetConnectionEnsurer] coupled with its owned [Closeable] probe resources
 * so service, worker, and UI owners release bounded probe threads deterministically.
 */
class ManagedTailnetEnsurer(
    private val delegate: TailnetConnectionEnsurer,
    private val resource: Closeable
) : TailnetConnectionEnsurer by delegate, Closeable by resource

/**
 * Composition root wiring the pure domain [TailnetConnectionPolicy] with the
 * Android Tailscale intent adapter and bounded socket reachability probe.
 */
object AndroidTailnetConnector {

    fun createEnsurer(
        context: Context,
        budget: TailnetConnectionBudget = TailnetConnectionBudget.DEFAULT
    ): ManagedTailnetEnsurer {
        val requester = AndroidTailscaleTunnelRequester(context)
        val probe = SocketEndpointReachabilityProbe()
        val policy = TailnetConnectionPolicy(
            tunnelRequester = requester,
            reachabilityProbe = probe,
            budget = budget,
            monotonicTimeMs = { System.nanoTime() / 1_000_000L },
            sleeper = { delayMs -> Thread.sleep(delayMs) },
            jitterSource = { ThreadLocalRandom.current().nextDouble() }
        )
        return ManagedTailnetEnsurer(policy, probe)
    }
}
