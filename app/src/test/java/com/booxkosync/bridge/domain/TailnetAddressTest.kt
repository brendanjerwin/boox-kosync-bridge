package com.booxkosync.bridge.domain

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class TailnetAddressTest {

    @Test
    fun classifiesMagicDnsHostsCaseInsensitivelyAndRejectsInvalidForms() {
        val validMagicDns = listOf(
            "mybox.tail1234.ts.net" to "mybox.tail1234.ts.net",
            "MYBOX.TAIL1234.TS.NET" to "mybox.tail1234.ts.net",
            "mybox.tail1234.ts.net." to "mybox.tail1234.ts.net",
            "reader-server.ts.net" to "reader-server.ts.net",
            "a.b.c.ts.net" to "a.b.c.ts.net",
            "100.64.0.1.ts.net" to "100.64.0.1.ts.net"
        )
        for ((input, expectedNormalized) in validMagicDns) {
            val result = TailnetAddress.classifyHost(input)
            assertEquals("expected TailnetMagicDns for $input", AddressClassification.TailnetMagicDns(expectedNormalized), result)
            assertTrue(result.isTailnet)
            assertTrue(TailnetAddress.isTailnetHost(input))
        }

        val nonTailnetNames = listOf(
            "",
            "   ",
            "ts.net",
            "ts.net.",
            ".ts.net",
            "box..ts.net",
            "box.ts.net..",
            "-bad.ts.net",
            "bad-.ts.net",
            "notts.net",
            "evil-ts.net",
            "box.ts.net.example.com",
            "box.ts.network",
            "sync.koreader.rocks",
            "books.example.com",
            "localhost",
            "books.local"
        )
        for (input in nonTailnetNames) {
            val result = TailnetAddress.classifyHost(input)
            assertEquals("expected NonTailnet for '$input'", AddressClassification.NonTailnet, result)
            assertFalse(result.isTailnet)
            assertFalse(TailnetAddress.isTailnetHost(input))
        }
    }

    @Test
    fun classifiesRfc6598CgnatRangeStrictlyAtBitBoundaries() {
        val inRange = listOf(
            "100.64.0.0",
            "100.64.0.1",
            "100.80.12.34",
            "100.100.100.100",
            "100.127.255.254",
            "100.127.255.255"
        )
        for (ip in inRange) {
            val result = TailnetAddress.classifyHost(ip)
            assertEquals("expected TailnetCgnatIpv4 for $ip", AddressClassification.TailnetCgnatIpv4(ip), result)
            assertTrue(result.isTailnet)
        }

        val outOfRangeOrInvalid = listOf(
            "100.63.255.255", // 1 below 100.64.0.0/10
            "100.128.0.0",    // 1 above 100.127.255.255
            "99.64.0.1",
            "101.64.0.1",
            "100.0.0.1",
            "100.255.255.255",
            "100.064.0.1",    // ambiguous octal leading zero
            "100.64.00.1",
            "100.64.0.256",
            "100.64.0.-1",
            "100.64.0.+1",
            "100.64.0",       // 3-octet shorthand
            "100.64.0.1.2",
            "192.168.1.50",   // LAN
            "10.0.0.5",       // LAN
            "172.16.0.1",     // LAN
            "127.0.0.1",      // loopback
            "8.8.8.8",        // public
            "::1",
            "2001:db8::1"
        )
        for (ip in outOfRangeOrInvalid) {
            val result = TailnetAddress.classifyHost(ip)
            assertEquals("expected NonTailnet for '$ip'", AddressClassification.NonTailnet, result)
            assertFalse(result.isTailnet)
        }
    }

    @Test
    fun baseUrlClassifiesTailnetVsLanVsPublicAndExtractsValidatedEndpoints() {
        val tsHttps = (BaseUrl.parse("https://books.tailnet.ts.net/api/sync") as BaseUrlParseResult.Valid).url
        assertEquals(ServerEndpoint("books.tailnet.ts.net", 443), tsHttps.endpoint)
        assertTrue(TailnetAddress.isTailnet(tsHttps))
        assertEquals(AddressClassification.TailnetMagicDns("books.tailnet.ts.net"), TailnetAddress.classify(tsHttps))

        val cgnatHttp = (BaseUrl.parse("http://100.64.12.34:8080/kosync") as BaseUrlParseResult.Valid).url
        assertEquals(ServerEndpoint("100.64.12.34", 8080), cgnatHttp.endpoint)
        assertTrue(TailnetAddress.isTailnet(cgnatHttp))
        assertEquals(AddressClassification.TailnetCgnatIpv4("100.64.12.34"), TailnetAddress.classify(cgnatHttp))

        val lanHttp = (BaseUrl.parse("http://192.168.1.10:8080") as BaseUrlParseResult.Valid).url
        assertEquals(ServerEndpoint("192.168.1.10", 8080), lanHttp.endpoint)
        assertFalse(TailnetAddress.isTailnet(lanHttp))

        val publicHttps = (BaseUrl.parse("https://sync.koreader.rocks") as BaseUrlParseResult.Valid).url
        assertEquals(ServerEndpoint("sync.koreader.rocks", 443), publicHttps.endpoint)
        assertFalse(TailnetAddress.isTailnet(publicHttps))

        val ipv6Loopback = (BaseUrl.parse("http://[::1]:8080/sync") as BaseUrlParseResult.Valid).url
        assertEquals(ServerEndpoint("::1", 8080), ipv6Loopback.endpoint)
        assertEquals("[::1]:8080", ipv6Loopback.endpoint.toString())
        assertFalse(TailnetAddress.isTailnet(ipv6Loopback))

        // Strict port & authority rejection (no silent default fallback to 80/443)
        assertTrue(BaseUrl.parse("https://books.tailnet.ts.net:0") is BaseUrlParseResult.Invalid)
        assertTrue(BaseUrl.parse("https://books.tailnet.ts.net:65536") is BaseUrlParseResult.Invalid)
        assertTrue(BaseUrl.parse("https://books.tailnet.ts.net:abc") is BaseUrlParseResult.Invalid)
        assertTrue(BaseUrl.parse("https://books.tailnet.ts.net:") is BaseUrlParseResult.Invalid)
        assertTrue(BaseUrl.parse("https://books.tailnet.ts.net:080") is BaseUrlParseResult.Invalid)
        assertTrue(BaseUrl.parse("https://user@books.tailnet.ts.net") is BaseUrlParseResult.Invalid)
        assertTrue(BaseUrl.parse("http://[::1") is BaseUrlParseResult.Invalid)
    }
}
