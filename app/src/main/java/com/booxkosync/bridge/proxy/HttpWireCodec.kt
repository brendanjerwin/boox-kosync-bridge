package com.booxkosync.bridge.proxy

import com.booxkosync.bridge.kosync.KosyncProtocol
import com.booxkosync.bridge.kosync.OkHttpUpstreamForwarder
import com.booxkosync.bridge.kosync.UpstreamOutcome
import java.io.ByteArrayOutputStream
import java.io.IOException
import java.io.InputStream
import java.io.OutputStream

data class LocalHttpRequest(
    val method: String,
    val target: String,
    val httpVersion: String,
    val headers: Map<String, String>,
    val body: ByteArray
) {
    fun header(name: String): String? {
        headers[name]?.let { return it }
        return headers.entries.firstOrNull { it.key.equals(name, ignoreCase = true) }?.value
    }
}

data class LocalHttpResponse(
    val statusCode: Int,
    val statusMessage: String,
    val headers: List<Pair<String, String>> = emptyList(),
    val body: ByteArray = ByteArray(0)
) {
    companion object {
        fun json(
            statusCode: Int,
            jsonBody: String,
            extraHeaders: List<Pair<String, String>> = emptyList()
        ): LocalHttpResponse {
            val allHeaders = buildList {
                add("Content-Type" to KosyncProtocol.CONTENT_TYPE_JSON)
                addAll(extraHeaders)
            }
            return LocalHttpResponse(
                statusCode = statusCode,
                statusMessage = OkHttpUpstreamForwarder.defaultReasonPhrase(statusCode),
                headers = allHeaders,
                body = jsonBody.toByteArray(Charsets.UTF_8)
            )
        }

        fun fromUpstream(upstream: UpstreamOutcome.HttpResponse): LocalHttpResponse {
            return LocalHttpResponse(
                statusCode = upstream.statusCode,
                statusMessage = upstream.statusMessage,
                headers = upstream.headers,
                body = upstream.body
            )
        }
    }
}

/**
 * Minimal, strict HTTP/1.1 codec for the loopback KOSync proxy socket.
 *
 * Supports Content-Length, Transfer-Encoding: chunked, and Expect: 100-continue
 * (sent by Qt QNetworkAccessManager / Kobalt and curl on PUT requests).
 * Always responds with explicit Content-Length and Connection: close so no
 * idle worker sockets or threads linger between syncs.
 */
object HttpWireCodec {

    private const val MAX_HEADER_LINE_BYTES = 16 * 1024
    private const val MAX_HEADER_COUNT = 128
    private const val MAX_BODY_BYTES = 2 * 1024 * 1024

    fun readRequest(input: InputStream, output: OutputStream): LocalHttpRequest? {
        val requestLine = readAsciiLine(input) ?: return null
        if (requestLine.isEmpty()) return null

        val parts = requestLine.split(' ')
        if (parts.size < 2) {
            throw IOException("Malformed HTTP request line: $requestLine")
        }
        val method = parts[0].trim().uppercase()
        val rawTarget = parts[1].trim()
        val target = normalizeRequestTarget(rawTarget)
        val version = if (parts.size >= 3) parts[2].trim() else "HTTP/1.1"

        val headers = LinkedHashMap<String, String>()
        var headerCount = 0
        while (true) {
            val line = readAsciiLine(input) ?: break
            if (line.isEmpty()) break
            headerCount++
            if (headerCount > MAX_HEADER_COUNT) {
                throw IOException("Too many HTTP headers")
            }
            val colonIdx = line.indexOf(':')
            if (colonIdx <= 0) continue
            val name = line.substring(0, colonIdx).trim()
            val value = line.substring(colonIdx + 1).trim()
            headers[name] = value
        }

        val expectHeader = headers.entries
            .firstOrNull { it.key.equals("Expect", ignoreCase = true) }
            ?.value
        if (expectHeader != null && expectHeader.contains("100-continue", ignoreCase = true)) {
            output.write("HTTP/1.1 100 Continue\r\n\r\n".toByteArray(Charsets.US_ASCII))
            output.flush()
        }

        val transferEncoding = headers.entries
            .firstOrNull { it.key.equals("Transfer-Encoding", ignoreCase = true) }
            ?.value
        val contentLengthHeader = headers.entries
            .firstOrNull { it.key.equals("Content-Length", ignoreCase = true) }
            ?.value

        val body: ByteArray = when {
            transferEncoding != null && transferEncoding.contains("chunked", ignoreCase = true) ->
                readChunkedBody(input)
            contentLengthHeader != null -> {
                val len = contentLengthHeader.toIntOrNull()
                    ?: throw IOException("Invalid Content-Length: $contentLengthHeader")
                if (len < 0 || len > MAX_BODY_BYTES) {
                    throw IOException("Unsupported Content-Length: $len")
                }
                readFixedLength(input, len)
            }
            else -> ByteArray(0)
        }

        return LocalHttpRequest(
            method = method,
            target = target,
            httpVersion = version,
            headers = headers,
            body = body
        )
    }

    fun writeResponse(output: OutputStream, response: LocalHttpResponse) {
        val sb = StringBuilder(256)
        sb.append("HTTP/1.1 ")
            .append(response.statusCode)
            .append(' ')
            .append(response.statusMessage)
            .append("\r\n")

        var hasContentType = false
        for ((name, value) in response.headers) {
            val lower = name.lowercase()
            if (lower == "content-length" || lower == "connection" || lower == "transfer-encoding") {
                continue
            }
            if (lower == "content-type") hasContentType = true
            val safeName = name.replace("\r", "").replace("\n", "")
            val safeValue = value.replace("\r", "").replace("\n", "")
            sb.append(safeName).append(": ").append(safeValue).append("\r\n")
        }

        if (!hasContentType && response.body.isNotEmpty()) {
            sb.append("Content-Type: ").append(KosyncProtocol.CONTENT_TYPE_JSON).append("\r\n")
        }
        sb.append("Content-Length: ").append(response.body.size).append("\r\n")
        sb.append("Connection: close\r\n\r\n")

        output.write(sb.toString().toByteArray(Charsets.ISO_8859_1))
        if (response.body.isNotEmpty()) {
            output.write(response.body)
        }
        output.flush()
    }

    private fun normalizeRequestTarget(rawTarget: String): String {
        if (rawTarget.startsWith("http://", ignoreCase = true) ||
            rawTarget.startsWith("https://", ignoreCase = true)
        ) {
            val schemeEnd = rawTarget.indexOf("://") + 3
            val pathStart = rawTarget.indexOf('/', schemeEnd)
            return if (pathStart >= 0) rawTarget.substring(pathStart) else "/"
        }
        return rawTarget
    }

    private fun readFixedLength(input: InputStream, length: Int): ByteArray {
        if (length == 0) return ByteArray(0)
        val buf = ByteArray(length)
        var offset = 0
        while (offset < length) {
            val read = input.read(buf, offset, length - offset)
            if (read == -1) {
                throw IOException("Unexpected EOF while reading HTTP body ($offset/$length bytes)")
            }
            offset += read
        }
        return buf
    }

    private fun readChunkedBody(input: InputStream): ByteArray {
        val out = ByteArrayOutputStream()
        while (true) {
            val sizeLine = readAsciiLine(input)
                ?: throw IOException("Unexpected EOF reading chunk size")
            val hex = sizeLine.substringBefore(';').trim()
            val chunkSize = hex.toIntOrNull(16)
                ?: throw IOException("Invalid chunk size: $sizeLine")
            if (chunkSize == 0) {
                // Consume optional trailing headers until blank line
                while (true) {
                    val trailer = readAsciiLine(input) ?: break
                    if (trailer.isEmpty()) break
                }
                break
            }
            if (out.size() + chunkSize > MAX_BODY_BYTES) {
                throw IOException("Chunked HTTP body exceeds limit")
            }
            val chunk = readFixedLength(input, chunkSize)
            out.write(chunk)
            // Consume CRLF terminating the chunk
            readAsciiLine(input)
        }
        return out.toByteArray()
    }

    private fun readAsciiLine(input: InputStream): String? {
        val out = ByteArrayOutputStream(128)
        var sawAny = false
        while (true) {
            val b = input.read()
            if (b == -1) {
                return if (sawAny) out.toString(Charsets.ISO_8859_1.name()) else null
            }
            sawAny = true
            if (b == '\n'.code) {
                val bytes = out.toByteArray()
                val end = if (bytes.isNotEmpty() && bytes.last() == '\r'.code.toByte()) {
                    bytes.size - 1
                } else {
                    bytes.size
                }
                return String(bytes, 0, end, Charsets.ISO_8859_1)
            }
            if (out.size() >= MAX_HEADER_LINE_BYTES) {
                throw IOException("HTTP header line too long")
            }
            out.write(b)
        }
    }
}
