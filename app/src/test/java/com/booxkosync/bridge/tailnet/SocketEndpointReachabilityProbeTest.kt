package com.booxkosync.bridge.tailnet

import com.booxkosync.bridge.domain.ReachabilityProbeResult
import com.booxkosync.bridge.domain.ServerEndpoint
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Test
import java.net.InetAddress
import java.net.ServerSocket
import java.net.UnknownHostException
import java.util.concurrent.atomic.AtomicInteger

class SocketEndpointReachabilityProbeTest {

    @Test
    fun reportsReachableForListeningSocketAndUnreachableForClosedPort() {
        ServerSocket(0, 5, InetAddress.getByName("127.0.0.1")).use { server ->
            val openPort = server.localPort
            SocketEndpointReachabilityProbe().use { probe ->
                val ok = probe.probe(ServerEndpoint("127.0.0.1", openPort), timeoutMs = 1_500L)
                assertEquals(ReachabilityProbeResult.Reachable, ok)
            }
        }

        val closedPort = ServerSocket(0, 5, InetAddress.getByName("127.0.0.1")).use { it.localPort }
        SocketEndpointReachabilityProbe().use { probe ->
            val failed = probe.probe(ServerEndpoint("127.0.0.1", closedPort), timeoutMs = 1_500L)
            assertTrue("expected Unreachable, got $failed", failed is ReachabilityProbeResult.Unreachable)
        }
    }

    @Test
    fun enforcesStrictPerCallTimeoutEvenWhenDnsResolutionHangs() {
        val probe = SocketEndpointReachabilityProbe(
            dnsResolver = {
                Thread.sleep(10_000L)
                arrayOf(InetAddress.getByName("127.0.0.1"))
            }
        )
        probe.use {
            val start = System.nanoTime()
            val result = it.probe(ServerEndpoint("hanging.tailnet.ts.net", 443), timeoutMs = 150L)
            val elapsedMs = (System.nanoTime() - start) / 1_000_000L

            assertTrue("expected Unreachable timeout, got $result", result is ReachabilityProbeResult.Unreachable)
            assertTrue((result as ReachabilityProbeResult.Unreachable).reason.contains("Timed out"))
            assertTrue("hanging DNS must be aborted near 150ms, took ${elapsedMs}ms", elapsedMs < 1_500L)
        }
    }

    @Test
    fun reResolvesDnsFreshOnEveryProbeAttemptWithoutPinningStaleFailure() {
        ServerSocket(0, 5, InetAddress.getByName("127.0.0.1")).use { server ->
            val attempts = AtomicInteger(0)
            val probe = SocketEndpointReachabilityProbe(
                dnsResolver = { host ->
                    if (attempts.incrementAndGet() == 1) {
                        throw UnknownHostException("MagicDNS not ready for $host")
                    }
                    arrayOf(InetAddress.getByName("127.0.0.1"))
                }
            )
            probe.use {
                val first = it.probe(ServerEndpoint("books.tailnet.ts.net", server.localPort), timeoutMs = 1_000L)
                assertTrue(first is ReachabilityProbeResult.Unreachable)
                assertTrue((first as ReachabilityProbeResult.Unreachable).reason.contains("DNS lookup failed"))

                val second = it.probe(ServerEndpoint("books.tailnet.ts.net", server.localPort), timeoutMs = 1_000L)
                assertEquals(ReachabilityProbeResult.Reachable, second)
                assertEquals(2, attempts.get())
            }
        }
    }

    @Test
    fun rejectsNonPositiveTimeoutImmediately() {
        SocketEndpointReachabilityProbe().use { probe ->
            val result = probe.probe(ServerEndpoint("127.0.0.1", 80), timeoutMs = 0L)
            assertTrue(result is ReachabilityProbeResult.Unreachable)
        }
    }
}
