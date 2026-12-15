package com.booxkosync.bridge.proxy

import com.booxkosync.bridge.domain.ListenPort
import com.booxkosync.bridge.kosync.KosyncProtocol
import org.json.JSONObject
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotEquals
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Assert.fail
import org.junit.Test
import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.io.IOException
import java.net.Socket

class HttpWireCodecAndServerTest {

    private fun parseRaw(raw: String): LocalHttpRequest? {
        return HttpWireCodec.readRequest(
            ByteArrayInputStream(raw.toByteArray(Charsets.ISO_8859_1)),
            ByteArrayOutputStream()
        )
    }

    @Test
    fun readRequestNormalizesHeadersLowercaseHandlesAbsoluteTargetAndChunkedExtensions() {
        val raw = buildString {
            append("PUT http://127.0.0.1:8080/syncs/progress HTTP/1.1\r\n")
            append("Host: 127.0.0.1:8080\r\n")
            append("X-Auth-User: first\r\n")
            append("x-auth-user: second\r\n")
            append("MalformedNoColonHeader\r\n")
            append("Transfer-Encoding: chunked\r\n\r\n")
            append("5;ext=1\r\nhello\r\n")
            append("0\r\nX-Trailer: ignored\r\n\r\n")
        }
        val req = parseRaw(raw)!!
        assertEquals("PUT", req.method)
        assertEquals("/syncs/progress", req.target)
        assertEquals("HTTP/1.1", req.httpVersion)
        assertEquals("second", req.header("X-AUTH-USER"))
        assertEquals("hello", req.body.toString(Charsets.UTF_8))

        // Absolute target with no path defaults to root "/"
        val rootReq = parseRaw("GET http://127.0.0.1:8080 HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n")!!
        assertEquals("/", rootReq.target)
        assertNull(parseRaw(""))
        assertNull(parseRaw("\r\n"))
    }

    @Test
    fun readRequestRejectsMalformedLinesBadContentLengthOverflowAndNegativeChunks() {
        val badRequests = listOf(
            "GET\r\n\r\n" to 400,
            "GET /only-two-tokens\r\n\r\n" to 400,
            "GET /bad-ver FTP/1.0\r\n\r\n" to 400,
            "PUT /x HTTP/1.1\r\nContent-Length: abc\r\n\r\n" to 400,
            "PUT /x HTTP/1.1\r\nContent-Length: -5\r\n\r\n" to 400,
            "PUT /x HTTP/1.1\r\nContent-Length: 9999999\r\n\r\n" to 413,
            "PUT /x HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n-1\r\n" to 400,
            "PUT /x HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\nnothex\r\n" to 400,
            "PUT /x HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n7fffffff\r\n" to 413,
            "PUT /x HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\nffffffffffffffffffff\r\n" to 413
        )
        for ((raw, expectedCode) in badRequests) {
            try {
                parseRaw(raw)
                fail("Expected HttpParseException($expectedCode) for $raw")
            } catch (e: HttpParseException) {
                assertEquals("Wrong status for $raw", expectedCode, e.statusCode)
            }
        }

        // Too many headers (> 128)
        val manyHeaders = buildString {
            append("GET /x HTTP/1.1\r\n")
            repeat(HttpWireCodec.MAX_HEADER_COUNT + 1) { append("X-H-$it: v\r\n") }
            append("\r\n")
        }
        try {
            parseRaw(manyHeaders)
            fail("Expected HttpParseException(400) for >128 headers")
        } catch (e: HttpParseException) {
            assertEquals(400, e.statusCode)
        }

        // Truncated fixed-length body throws IOException
        try {
            parseRaw("PUT /x HTTP/1.1\r\nContent-Length: 10\r\n\r\nabc")
            fail("Expected IOException for truncated body")
        } catch (_: IOException) {
            // expected
        }
    }

    @Test
    fun writeResponseSanitizesCrlfInStatusAndHeadersAndUsesContentEquality() {
        val out = ByteArrayOutputStream()
        HttpWireCodec.writeResponse(
            out,
            LocalHttpResponse(
                statusCode = 200,
                statusMessage = "OK\r\nInjected: bad",
                headers = listOf(
                    "Content-Length" to "999",
                    "Connection" to "keep-alive",
                    "Transfer-Encoding" to "chunked",
                    "X-Safe\r\nEvil" to "val\r\nX-Inject: 1"
                ),
                body = """{"ok":true}""".toByteArray(Charsets.UTF_8)
            )
        )
        val text = out.toString(Charsets.ISO_8859_1.name())
        assertTrue(text.startsWith("HTTP/1.1 200 OKInjected: bad\r\n"))
        assertFalse("CRLF must be stripped so no injected header line is created", text.contains("\r\nX-Inject:"))
        assertFalse("CRLF must be stripped from status line", text.contains("\r\nInjected:"))
        assertTrue(text.contains("Content-Type: ${KosyncProtocol.CONTENT_TYPE_JSON}\r\n"))
        assertTrue(text.contains("Content-Length: 11\r\n"))
        assertTrue(text.contains("Connection: close\r\n"))

        val r1 = LocalHttpRequest("GET", "/a", "HTTP/1.1", mapOf("k" to "v"), byteArrayOf(1, 2))
        val r2 = LocalHttpRequest("GET", "/a", "HTTP/1.1", mapOf("k" to "v"), byteArrayOf(1, 2))
        val r3 = LocalHttpRequest("GET", "/a", "HTTP/1.1", mapOf("k" to "v"), byteArrayOf(1, 3))
        assertEquals(r1, r2)
        assertEquals(r1.hashCode(), r2.hashCode())
        assertNotEquals(r1, r3)

        val resp1 = LocalHttpResponse.json(200, "{}")
        val resp2 = LocalHttpResponse.json(200, "{}")
        val resp3 = LocalHttpResponse.json(200, "{\"a\":1}")
        assertEquals(resp1, resp2)
        assertEquals(resp1.hashCode(), resp2.hashCode())
        assertNotEquals(resp1, resp3)
    }

    @Test
    fun loopbackServerHandlesMalformedHttpHandlerExceptionsAndIdempotentLifecycle() {
        val server = LoopbackProxyServer(
            requestedPort = ListenPort.ephemeral(),
            requestHandler = { req ->
                if (req.target == "/boom") {
                    throw IllegalStateException("Crash with \"quotes\", \\backslash\\ and\nnewline")
                }
                LocalHttpResponse.json(200, KosyncProtocol.jsonMessage("ok"))
            }
        )
        server.start()
        // Second start() is idempotent
        server.start()
        try {
            assertTrue(server.isRunning)
            val port = requireNotNull(server.actualPort)
            assertEquals("127.0.0.1", server.boundHostAddress)

            // 1. Malformed HTTP request gets explicit 400 JSON response (not silent EOF)
            val badResp = sendRaw(port, "MALFORMED_LINE\r\n\r\n")
            assertTrue("Expected HTTP 400, got: $badResp", badResp.startsWith("HTTP/1.1 400"))
            assertTrue(badResp.contains("Malformed HTTP request line"))

            // 2. Oversized Content-Length gets explicit 413 JSON response
            val bigResp = sendRaw(port, "PUT /syncs/progress HTTP/1.1\r\nContent-Length: 9999999\r\n\r\n")
            assertTrue("Expected HTTP 413, got: $bigResp", bigResp.startsWith("HTTP/1.1 413"))

            // 3. Handler exception produces valid escaped JSON 500
            val errResp = sendRaw(port, "GET /boom HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n")
            assertTrue("Expected HTTP 500, got: $errResp", errResp.startsWith("HTTP/1.1 500"))
            val errBody = errResp.substringAfter("\r\n\r\n")
            val parsed = JSONObject(errBody)
            assertTrue(parsed.getString("message").contains("\"quotes\""))
            assertTrue(parsed.getString("message").contains("\\backslash\\"))

            // 4. Port-in-use failure cleans up cleanly
            val conflicting = LoopbackProxyServer(
                requestedPort = requireNotNull(ListenPort.parseUserPort(port)),
                requestHandler = { LocalHttpResponse.json(200, "{}") }
            )
            try {
                conflicting.start()
                fail("Expected IOException binding occupied port $port")
            } catch (_: IOException) {
                assertFalse(conflicting.isRunning)
                assertNull(conflicting.actualPort)
            }
        } finally {
            server.stop()
            // Second stop() is idempotent
            server.stop()
            assertFalse(server.isRunning)
            assertNull(server.actualPort)
        }
    }

    private fun sendRaw(port: Int, payload: String): String {
        Socket("127.0.0.1", port).use { sock ->
            sock.soTimeout = 5_000
            val out = sock.getOutputStream()
            out.write(payload.toByteArray(Charsets.ISO_8859_1))
            out.flush()
            return sock.getInputStream().readBytes().toString(Charsets.UTF_8)
        }
    }
}
