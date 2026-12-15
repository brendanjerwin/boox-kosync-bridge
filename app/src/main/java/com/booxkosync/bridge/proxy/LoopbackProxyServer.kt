package com.booxkosync.bridge.proxy

import com.booxkosync.bridge.domain.ListenPort
import com.booxkosync.bridge.kosync.KosyncProtocol
import java.io.BufferedInputStream
import java.io.IOException
import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.net.Socket
import java.net.SocketException
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.RejectedExecutionException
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
 * - Bounded worker queue ([MAX_PENDING_CONNECTIONS]) prevents local memory exhaustion.
 * - Each `start()` binds a dedicated per-generation [AtomicBoolean] flag so an
 *   exiting accept thread from a prior run can never clobber a restarted instance.
 */
class LoopbackProxyServer(
    private val requestedPort: ListenPort,
    private val requestHandler: (LocalHttpRequest) -> LocalHttpResponse,
    private val onFatalError: (Throwable) -> Unit = {}
) {

    private val lifecycleLock = Any()

    @Volatile
    private var activeRunFlag: AtomicBoolean? = null

    @Volatile
    private var serverSocket: ServerSocket? = null

    @Volatile
    private var acceptThread: Thread? = null

    @Volatile
    private var workerPool: ThreadPoolExecutor? = null

    val actualPort: Int?
        get() = serverSocket?.localPort?.takeIf { it > 0 }

    val boundHostAddress: String?
        get() = serverSocket?.inetAddress?.hostAddress

    val isRunning: Boolean
        get() = activeRunFlag?.get() == true && serverSocket?.isClosed == false

    @Throws(IOException::class)
    fun start() {
        synchronized(lifecycleLock) {
            if (activeRunFlag?.get() == true) return

            val loopback = InetAddress.getByAddress(byteArrayOf(127, 0, 0, 1))
            val socket = ServerSocket()
            try {
                socket.reuseAddress = true
                socket.soTimeout = 0 // Infinite blocking accept: zero CPU while idle
                socket.bind(InetSocketAddress(loopback, requestedPort.value), 50)
            } catch (e: Exception) {
                runCatching { socket.close() }
                throw e
            }

            val runFlag = AtomicBoolean(true)
            val pool = ThreadPoolExecutor(
                MAX_WORKERS,
                MAX_WORKERS,
                WORKER_IDLE_TIMEOUT_SECONDS,
                TimeUnit.SECONDS,
                ArrayBlockingQueue(MAX_PENDING_CONNECTIONS)
            ).apply {
                allowCoreThreadTimeOut(true)
            }

            activeRunFlag = runFlag
            serverSocket = socket
            workerPool = pool

            val thread = Thread({ acceptLoop(socket, pool, runFlag) }, "kosync-loopback-accept").apply {
                isDaemon = true
            }
            acceptThread = thread
            thread.start()
        }
    }

    fun stop() {
        val threadToJoin: Thread?
        val poolToShutdown: ThreadPoolExecutor?
        synchronized(lifecycleLock) {
            val flag = activeRunFlag ?: return
            if (!flag.compareAndSet(true, false)) return
            activeRunFlag = null

            runCatching { serverSocket?.close() }
            serverSocket = null

            threadToJoin = acceptThread
            acceptThread = null

            poolToShutdown = workerPool
            workerPool = null
        }

        threadToJoin?.let { t ->
            runCatching { t.join(1_000) }
        }
        poolToShutdown?.shutdownNow()
    }

    private fun acceptLoop(
        socket: ServerSocket,
        pool: ThreadPoolExecutor,
        runFlag: AtomicBoolean
    ) {
        try {
            while (runFlag.get() && !socket.isClosed) {
                val client = try {
                    socket.accept()
                } catch (e: SocketException) {
                    if (!runFlag.get() || socket.isClosed) {
                        break
                    }
                    throw e
                }

                try {
                    pool.execute { handleClient(client) }
                } catch (_: RejectedExecutionException) {
                    rejectOverloadedClient(client)
                } catch (_: Exception) {
                    runCatching { client.close() }
                }
            }
        } catch (t: Throwable) {
            if (runFlag.get()) {
                onFatalError(t)
            }
        } finally {
            runFlag.set(false)
            runCatching { socket.close() }
        }
    }

    private fun rejectOverloadedClient(client: Socket) {
        client.use { sock ->
            runCatching {
                sock.soTimeout = 1_000
                HttpWireCodec.writeResponse(
                    sock.getOutputStream(),
                    LocalHttpResponse.json(
                        statusCode = 503,
                        jsonBody = KosyncProtocol.jsonMessage("Local proxy busy — retry shortly")
                    )
                )
            }
        }
    }

    private fun handleClient(client: Socket) {
        client.use { sock ->
            try {
                sock.soTimeout = CLIENT_SOCKET_TIMEOUT_MS
                val input = BufferedInputStream(sock.getInputStream(), SOCKET_READ_BUFFER_BYTES)
                val output = sock.getOutputStream()
                val request = try {
                    HttpWireCodec.readRequest(input, output) ?: return
                } catch (e: HttpParseException) {
                    runCatching {
                        HttpWireCodec.writeResponse(
                            output,
                            LocalHttpResponse.json(
                                statusCode = e.statusCode,
                                jsonBody = KosyncProtocol.jsonMessage(e.message ?: "Bad Request")
                            )
                        )
                    }
                    return
                }
                val response = try {
                    requestHandler(request)
                } catch (t: Throwable) {
                    LocalHttpResponse.json(
                        statusCode = 500,
                        jsonBody = KosyncProtocol.jsonMessage(
                            "Local proxy error: ${t.message ?: t.javaClass.simpleName}"
                        )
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
        private const val MAX_PENDING_CONNECTIONS = 32
        private const val WORKER_IDLE_TIMEOUT_SECONDS = 15L
        private const val CLIENT_SOCKET_TIMEOUT_MS = 15_000
        private const val SOCKET_READ_BUFFER_BYTES = 8 * 1024
    }
}
