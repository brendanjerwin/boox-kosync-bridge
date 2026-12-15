package com.booxkosync.bridge.proxy

import java.io.IOException
import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.net.Socket
import java.net.SocketException
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

/**
 * Loopback-only HTTP listener built directly on blocking `ServerSocket.accept()`.
 *
 * Security & battery design invariants:
 * - Bound strictly to `127.0.0.1` (hardcoded — never `0.0.0.0`, no bind-address
 *   parameter). Do NOT widen the bind address: loopback-only on a single-user
 *   device is the security basis that makes [KosyncProxyEngine]'s accept-any
 *   local credential policy safe (and also ensures idle loopback never touches
 *   Wi-Fi/cellular).
 * - `soTimeout = 0` (infinite kernel sleep in `accept()` — zero polling loops, zero keep-alives).
 * - Worker threads auto-terminate after 15s of inactivity (`allowCoreThreadTimeOut = true`),
 *   leaving only the single sleeping `accept()` thread resident while idle.
 */
class LoopbackProxyServer(
    private val requestedPort: Int,
    private val requestHandler: (LocalHttpRequest) -> LocalHttpResponse,
    private val onFatalError: (Throwable) -> Unit = {}
) {

    private val running = AtomicBoolean(false)

    @Volatile
    private var serverSocket: ServerSocket? = null

    @Volatile
    private var acceptThread: Thread? = null

    @Volatile
    private var workerPool: ThreadPoolExecutor? = null

    val actualPort: Int
        get() = serverSocket?.localPort ?: -1

    val boundHostAddress: String?
        get() = serverSocket?.inetAddress?.hostAddress

    val isRunning: Boolean
        get() = running.get() && serverSocket?.isClosed == false

    @Throws(IOException::class)
    fun start() {
        if (!running.compareAndSet(false, true)) return

        val loopback = InetAddress.getByAddress(byteArrayOf(127, 0, 0, 1))
        val socket = ServerSocket()
        try {
            socket.reuseAddress = true
            socket.soTimeout = 0 // Infinite blocking accept: zero CPU while idle
            socket.bind(InetSocketAddress(loopback, requestedPort), 50)
        } catch (e: Exception) {
            running.set(false)
            runCatching { socket.close() }
            throw e
        }

        val pool = ThreadPoolExecutor(
            MAX_WORKERS,
            MAX_WORKERS,
            WORKER_IDLE_TIMEOUT_SECONDS,
            TimeUnit.SECONDS,
            LinkedBlockingQueue()
        ).apply {
            allowCoreThreadTimeOut(true)
        }

        serverSocket = socket
        workerPool = pool

        val thread = Thread({ acceptLoop(socket, pool) }, "kosync-loopback-accept").apply {
            isDaemon = true
        }
        acceptThread = thread
        thread.start()
    }

    fun stop() {
        if (!running.compareAndSet(true, false)) return

        runCatching { serverSocket?.close() }
        serverSocket = null

        acceptThread?.let { t ->
            runCatching { t.join(1_000) }
        }
        acceptThread = null

        workerPool?.let { pool ->
            pool.shutdownNow()
        }
        workerPool = null
    }

    private fun acceptLoop(socket: ServerSocket, pool: ThreadPoolExecutor) {
        try {
            while (running.get() && !socket.isClosed) {
                val client = try {
                    socket.accept()
                } catch (e: SocketException) {
                    if (!running.get() || socket.isClosed) {
                        break
                    }
                    throw e
                }

                try {
                    pool.execute { handleClient(client) }
                } catch (_: Exception) {
                    runCatching { client.close() }
                }
            }
        } catch (t: Throwable) {
            if (running.get()) {
                onFatalError(t)
            }
        } finally {
            running.set(false)
            runCatching { socket.close() }
        }
    }

    private fun handleClient(client: Socket) {
        client.use { sock ->
            try {
                sock.soTimeout = CLIENT_SOCKET_TIMEOUT_MS
                val input = sock.getInputStream()
                val output = sock.getOutputStream()
                val request = HttpWireCodec.readRequest(input, output) ?: return
                val response = try {
                    requestHandler(request)
                } catch (t: Throwable) {
                    LocalHttpResponse.json(
                        statusCode = 500,
                        jsonBody = """{"message":"Local proxy error: ${t.message?.replace("\"", "'") ?: "unknown"}"}"""
                    )
                }
                HttpWireCodec.writeResponse(output, response)
            } catch (_: IOException) {
                // Client disconnected or timed out; nothing to do.
            }
        }
    }

    companion object {
        private const val MAX_WORKERS = 4
        private const val WORKER_IDLE_TIMEOUT_SECONDS = 15L
        private const val CLIENT_SOCKET_TIMEOUT_MS = 15_000
    }
}
