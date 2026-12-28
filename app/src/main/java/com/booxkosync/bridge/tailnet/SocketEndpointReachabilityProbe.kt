package com.booxkosync.bridge.tailnet

import com.booxkosync.bridge.domain.EndpointReachabilityProbe
import com.booxkosync.bridge.domain.ReachabilityProbeResult
import com.booxkosync.bridge.domain.ServerEndpoint
import java.io.Closeable
import java.io.IOException
import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.Socket
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.Callable
import java.util.concurrent.ExecutionException
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.ThreadFactory
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference

/**
 * Bounded TCP + fresh-DNS reachability probe adapter.
 *
 * Network resilience invariants:
 * - Re-resolves DNS fresh on every attempt (never pins a cached [InetAddress]
 *   across retries so newly available MagicDNS answers take effect immediately).
 * - Enforces [timeoutMs] across BOTH DNS resolution AND TCP connect via a
 *   bounded future timeout, closing any active socket immediately on timeout so
 *   a stalled resolver or dropped SYN to `100.64.0.0/10` can never exceed the
 *   per-call budget or overall deadline.
 * - Uses a bounded daemon thread pool with `allowCoreThreadTimeOut = true` so
 *   zero probe threads remain resident while the proxy is idle.
 */
class SocketEndpointReachabilityProbe(
    private val dnsResolver: (String) -> Array<InetAddress> = { host -> InetAddress.getAllByName(host) },
    private val socketFactory: () -> Socket = { Socket() },
    private val monotonicTimeNs: () -> Long = { System.nanoTime() }
) : EndpointReachabilityProbe, Closeable {

    private val threadCounter = AtomicInteger(1)
    private val executor = ThreadPoolExecutor(
        MAX_PROBE_THREADS,
        MAX_PROBE_THREADS,
        THREAD_IDLE_TIMEOUT_SECONDS,
        TimeUnit.SECONDS,
        ArrayBlockingQueue(MAX_QUEUED_PROBES),
        ThreadFactory { runnable ->
            Thread(runnable, "kosync-tailnet-probe-${threadCounter.getAndIncrement()}").apply {
                isDaemon = true
            }
        }
    ).apply {
        allowCoreThreadTimeOut(true)
    }

    override fun probe(endpoint: ServerEndpoint, timeoutMs: Long): ReachabilityProbeResult {
        if (timeoutMs <= 0L) {
            return ReachabilityProbeResult.Unreachable("Reachability probe timeout exhausted for $endpoint")
        }

        val probeDeadlineNs = monotonicTimeNs() + TimeUnit.MILLISECONDS.toNanos(timeoutMs)
        val activeSocket = AtomicReference<Socket?>(null)
        val cancelled = AtomicBoolean(false)

        val future = try {
            executor.submit(Callable {
                probeOnce(endpoint, probeDeadlineNs, activeSocket, cancelled)
            })
        } catch (_: RejectedExecutionException) {
            return ReachabilityProbeResult.Unreachable("Reachability probe executor busy for $endpoint")
        }

        return try {
            future.get(timeoutMs, TimeUnit.MILLISECONDS)
        } catch (_: TimeoutException) {
            cancelled.set(true)
            runCatching { activeSocket.getAndSet(null)?.close() }
            future.cancel(true)
            ReachabilityProbeResult.Unreachable("Timed out connecting to $endpoint after ${timeoutMs}ms")
        } catch (_: InterruptedException) {
            cancelled.set(true)
            runCatching { activeSocket.getAndSet(null)?.close() }
            future.cancel(true)
            Thread.currentThread().interrupt()
            ReachabilityProbeResult.Unreachable("Interrupted while probing $endpoint")
        } catch (e: ExecutionException) {
            val cause = e.cause ?: e
            ReachabilityProbeResult.Unreachable(
                "Reachability probe failed for $endpoint: ${cause.message ?: cause.javaClass.simpleName}"
            )
        }
    }

    private fun probeOnce(
        endpoint: ServerEndpoint,
        probeDeadlineNs: Long,
        activeSocket: AtomicReference<Socket?>,
        cancelled: AtomicBoolean
    ): ReachabilityProbeResult {
        val addresses = try {
            dnsResolver(endpoint.host)
        } catch (e: Exception) {
            return ReachabilityProbeResult.Unreachable(
                "DNS lookup failed for ${endpoint.host}: ${e.message ?: e.javaClass.simpleName}"
            )
        }

        if (addresses.isEmpty()) {
            return ReachabilityProbeResult.Unreachable("DNS returned no addresses for ${endpoint.host}")
        }

        var lastError = "Unable to connect to $endpoint"
        for (addr in addresses) {
            if (cancelled.get() || Thread.currentThread().isInterrupted) {
                return ReachabilityProbeResult.Unreachable("Probe interrupted for $endpoint")
            }
            val remainingNs = probeDeadlineNs - monotonicTimeNs()
            if (remainingNs <= 0L) {
                return ReachabilityProbeResult.Unreachable("Timed out connecting to $endpoint")
            }
            val connectTimeoutMs = TimeUnit.NANOSECONDS.toMillis(remainingNs)
                .coerceAtLeast(1L)
                .coerceAtMost(Int.MAX_VALUE.toLong())
                .toInt()

            val socket = socketFactory()
            activeSocket.set(socket)
            if (cancelled.get() || Thread.currentThread().isInterrupted) {
                activeSocket.compareAndSet(socket, null)
                runCatching { socket.close() }
                return ReachabilityProbeResult.Unreachable("Probe cancelled for $endpoint")
            }
            try {
                socket.connect(InetSocketAddress(addr, endpoint.port), connectTimeoutMs)
                return ReachabilityProbeResult.Reachable
            } catch (e: IOException) {
                lastError = e.message ?: e.javaClass.simpleName
            } catch (e: Exception) {
                lastError = e.message ?: e.javaClass.simpleName
            } finally {
                activeSocket.compareAndSet(socket, null)
                runCatching { socket.close() }
            }
        }

        return ReachabilityProbeResult.Unreachable("Connect to $endpoint failed: $lastError")
    }

    override fun close() {
        executor.shutdownNow()
    }

    companion object {
        private const val MAX_PROBE_THREADS = 4
        private const val MAX_QUEUED_PROBES = 8
        private const val THREAD_IDLE_TIMEOUT_SECONDS = 10L
    }
}
