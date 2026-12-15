package com.booxkosync.bridge.proxy

import com.booxkosync.bridge.domain.HttpStatus
import com.booxkosync.bridge.kosync.KosyncProtocol
import com.booxkosync.bridge.kosync.UpstreamOutcome
import java.io.ByteArrayOutputStream
import java.io.IOException
import java.io.InputStream
import java.io.OutputStream

/**
 * Typed HTTP/1.1 framing or syntax error thrown by [HttpWireCodec.readRequest],
 * allowing [LoopbackProxyServer] to return an explicit `400`/`413` response
 * rather than silently dropping the TCP connection.
 */
class HttpParseException(
    val statusCode: Int,
    message: String
) : IOException(message)

data class LocalHttpRequest(
    val method: String,
    val target: String,
    val httpVersion: String,
    val headers: Map<String, String>,
    val body: ByteArray
) {
    /**
     * Case-insensitive header lookup. [HttpWireCodec.readRequest] normalizes
     * all header keys to lowercase so lookups are O(1) without duplicate case variants.
     */
    fun header(name: String): String? {
        headers[name.lowercase()]?.let { return it }
        headers[name]?.let { return it }
        return headers.entries.firstOrNull { it.key.equals(name, ignoreCase = true) }?.value
    }

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is LocalHttpRequest) return false
        return method == other.method &&
            target == other.target &&
            httpVersion == other.httpVersion &&
            headers == other.headers &&
            body.contentEquals(other.body)
    }

    override fun hashCode(): Int {
        var result = method.hashCode()
        result = 31 * result + target.hashCode()
        result = 31 * result + httpVersion.hashCode()
        result = 31 * result + headers.hashCode()
        result = 31 * result + body.contentHashCode()
        return result
    }
}

data class LocalHttpResponse(
    val statusCode: Int,
    val statusMessage: String,
    val headers: List<Pair<String, String>> = emptyList(),
    val body: ByteArray = ByteArray(0)
) {
    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is LocalHttpResponse) return false
        return statusCode == other.statusCode &&
            statusMessage == other.statusMessage &&
            headers == other.headers &&
            body.contentEquals(other.body)
    }

    override fun hashCode(): Int {
        var result = statusCode
        result = 31 * result + statusMessage.hashCode()
        result = 31 * result + headers.hashCode()
        result = 31 * result + body.contentHashCode()
        return result
    }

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
                statusMessage = HttpStatus.reasonPhrase(statusCode),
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

    internal const val MAX_HEADER_LINE_BYTES = 16 * 1024
    internal const val MAX_HEADER_COUNT = 128
    internal const val MAX_BODY_BYTES = 2 * 1024 * 1024

    fun readRequest(input: InputStream, output: OutputStream): LocalHttpRequest? {
        val requestLine = readAsciiLine(input) ?: return null
        if (requestLine.isEmpty()) return null

        val parts = requestLine.split(' ')
        if (parts.size != 3 || parts[0].isBlank() || parts[1].isBlank() || !parts[2].startsWith("HTTP/")) {
            throw HttpParseException(400, "Malformed HTTP request line")
        }
        val method = parts[0].trim().uppercase()
        val rawTarget = parts[1].trim()
        val target = normalizeRequestTarget(rawTarget)
        val version = parts[2].trim()

        val headers = LinkedHashMap<String, String>()
        var headerCount = 0
        while (true) {
            val line = readAsciiLine(input) ?: break
            if (line.isEmpty()) break
            headerCount++
            if (headerCount > MAX_HEADER_COUNT) {
                throw HttpParseException(400, "Too many HTTP headers")
            }
            val colonIdx = line.indexOf(':')
            if (colonIdx <= 0) continue
            val name = line.substring(0, colonIdx).trim().lowercase()
            if (name.isEmpty()) continue
            val value = line.substring(colonIdx + 1).trim()
            headers[name] = value
        }

        val expectHeader = headers["expect"]
        if (expectHeader != null && expectHeader.contains("100-continue", ignoreCase = true)) {
            output.write("HTTP/1.1 100 Continue\r\n\r\n".toByteArray(Charsets.US_ASCII))
            output.flush()
        }

        val transferEncoding = headers["transfer-encoding"]
        val contentLengthHeader = headers["content-length"]

        val body: ByteArray = when {
            transferEncoding != null && transferEncoding.contains("chunked", ignoreCase = true) ->
                readChunkedBody(input)
            contentLengthHeader != null -> {
                val len = contentLengthHeader.toIntOrNull()
                    ?: throw HttpParseException(400, "Invalid Content-Length: $contentLengthHeader")
                if (len < 0) {
                    throw HttpParseException(400, "Negative Content-Length: $len")
                }
                if (len > MAX_BODY_BYTES) {
                    throw HttpParseException(413, "HTTP body exceeds limit ($len > $MAX_BODY_BYTES)")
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
            .append(sanitizeHeaderText(response.statusMessage))
            .append("\r\n")

        var hasContentType = false
        for ((name, value) in response.headers) {
            val lower = name.lowercase()
            if (lower == "content-length" || lower == "connection" || lower == "transfer-encoding") {
                continue
            }
            if (lower == "content-type") hasContentType = true
            sb.append(sanitizeHeaderText(name))
                .append(": ")
                .append(sanitizeHeaderText(value))
                .append("\r\n")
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

    private fun sanitizeHeaderText(raw: String): String =
        raw.replace("\r", "").replace("\n", "").replace("\u0000", "")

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
                ?: throw HttpParseException(400, "Unexpected EOF reading chunk size")
            val hex = sizeLine.substringBefore(';').trim()
            if (hex.isEmpty() || !hex.all { it in '0'..'9' || it in 'a'..'f' || it in 'A'..'F' }) {
                throw HttpParseException(400, "Invalid chunk size: $sizeLine")
            }
            val chunkSizeLong = hex.toLongOrNull(16)
                ?: throw HttpParseException(413, "Chunk size exceeds limit: $sizeLine")
            if (chunkSizeLong == 0L) {
                // Consume optional trailing headers until blank line
                while (true) {
                    val trailer = readAsciiLine(input) ?: break
                    if (trailer.isEmpty()) break
                }
                break
            }
            if (chunkSizeLong > (MAX_BODY_BYTES - out.size()).toLong()) {
                throw HttpParseException(413, "Chunked HTTP body exceeds limit")
            }
            val chunk = readFixedLength(input, chunkSizeLong.toInt())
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
                throw HttpParseException(400, "HTTP header line too long")
            }
            out.write(b)
        }
    }
}
