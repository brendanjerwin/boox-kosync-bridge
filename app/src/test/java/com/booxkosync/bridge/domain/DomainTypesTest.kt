package com.booxkosync.bridge.domain

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test

class DomainTypesTest {

    @Test
    fun bookHashAndWireBookHashValidateSegmentsAndNormalizeCase() {
        assertEquals("59d481d1", BookHash.parse(" 59D481D1 ")!!.value)
        assertEquals("59d481d1…", BookHash.parse("59D481D1AABBCC")!!.shortLabel())
        assertNull(BookHash.parse(null))
        assertNull(BookHash.parse(""))
        assertNull(BookHash.parse("   "))
        assertNull(BookHash.parse("."))
        assertNull(BookHash.parse(".."))
        assertNull(BookHash.parse("a/b"))
        assertNull(BookHash.parse("a%2fb"))
        assertNull(BookHash.parse("has space"))

        val wire = WireBookHash.parse("59D481D1")!!
        assertEquals("59D481D1", wire.raw)
        assertEquals("59d481d1", wire.normalized.value)
        assertNull(WireBookHash.parse(".."))
        assertNull(WireBookHash.parse("a/b"))
    }

    @Test
    fun progressFractionAndWholePercentEnforceBoundsAndTruncation() {
        assertNull(ProgressFraction.of(-0.0001))
        assertNull(ProgressFraction.of(1.0001))
        assertNull(ProgressFraction.of(Double.NaN))
        assertNull(ProgressFraction.of(Double.POSITIVE_INFINITY))
        assertNull(ProgressFraction.of(Double.NEGATIVE_INFINITY))

        val zero = ProgressFraction.of(0.0)!!
        assertEquals(ProgressFraction.ZERO, zero)
        assertFalse(zero.isPositive)
        assertEquals(0, zero.toTruncatedPercent().value)
        assertEquals("0%", zero.toPercentLabel())

        val p895 = ProgressFraction.of(0.895)!!
        assertTrue(p895.isPositive)
        assertFalse(p895.isFinished())
        assertEquals(89, p895.toTruncatedPercent().value)
        assertEquals("89/100", p895.toTruncatedPercent().toOnyxReadingProgressText())
        assertEquals("89%", p895.toPercentLabel())

        assertTrue(ProgressFraction.of(0.995)!!.isFinished())
        assertTrue(ProgressFraction.FULL.isFinished())
        assertTrue(p895 < ProgressFraction.FULL)

        assertNull(WholePercent.of(-1))
        assertNull(WholePercent.of(101))
        assertEquals("1/100", WholePercent.of(0)!!.toOnyxReadingProgressText())
        assertEquals("99/100", WholePercent.of(100)!!.toOnyxReadingProgressText())
        assertEquals("50%", WholePercent.of(50)!!.toLabel())
        assertTrue(WholePercent.of(40)!! < WholePercent.of(50)!!)
    }

    @Test
    fun onyxReadingStatusReturnsNullForUnknownCodes() {
        assertEquals(OnyxReadingStatus.UNOPENED, OnyxReadingStatus.fromCode(0))
        assertEquals(OnyxReadingStatus.READING, OnyxReadingStatus.fromCode(1))
        assertEquals(OnyxReadingStatus.FINISHED, OnyxReadingStatus.fromCode(2))
        assertNull("unknown Onyx code must be null, never silently defaulted", OnyxReadingStatus.fromCode(-1))
        assertNull(OnyxReadingStatus.fromCode(3))
    }

    @Test
    fun epochSecondsAndMillisConvertAndCompareSafely() {
        assertNull(EpochSeconds.ofPositive(0L))
        assertNull(EpochSeconds.ofPositive(-5L))
        val sec = EpochSeconds.ofPositive(1700000000L)!!
        assertEquals(EpochMillis(1700000000_000L), sec.toMillis())
        assertEquals(sec, sec.toMillis().toSeconds())
        assertTrue(EpochMillis(1000L).isWithin(EpochMillis(2000L), 1000L))
        assertFalse(EpochMillis(1000L).isWithin(EpochMillis(2001L), 1000L))
        assertTrue(EpochMillis(1000L) < EpochMillis(2000L))
        assertTrue(EpochSeconds.ofPositive(1L)!! < EpochSeconds.ofPositive(2L)!!)
    }

    @Test
    fun kosyncAuthKeyValidatesHexNormalizesCaseAndRedactsToString() {
        assertNull(KosyncAuthKey.parseHex(null))
        assertNull(KosyncAuthKey.parseHex(""))
        assertNull(KosyncAuthKey.parseHex("plaintext-password"))
        assertNull(KosyncAuthKey.parseHex("0123456789abcdef")) // too short
        assertNull(KosyncAuthKey.parseHex("zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz"))

        val parsed = KosyncAuthKey.parseHex("5EBE2294ECD0E0F08EAB7690D2A6EE69")!!
        assertEquals("5ebe2294ecd0e0f08eab7690d2a6ee69", parsed.hex)
        assertEquals(parsed, KosyncAuthKey.fromPlaintextPassword("secret"))
        assertFalse("toString must NEVER reveal hex key", parsed.toString().contains("5ebe"))
        assertEquals("KosyncAuthKey(***)", parsed.toString())
    }

    @Test
    fun listenPortAndDeviceIdEnforceValidity() {
        assertNull(ListenPort.parseUserPort(0))
        assertNull(ListenPort.parseUserPort(1023))
        assertNull(ListenPort.parseUserPort(65536))
        assertNull(ListenPort.parseUserPort("abc"))
        assertEquals(1024, ListenPort.parseUserPort(1024)!!.value)
        assertEquals(65535, ListenPort.parseUserPort("65535")!!.value)
        assertEquals(0, ListenPort.ephemeral().value)

        assertNull(DeviceId.ofOrNull(null))
        assertNull(DeviceId.ofOrNull("   "))
        assertEquals("BOOX-1", DeviceId.ofOrNull("  BOOX-1  ")!!.value)
    }

    @Test
    fun baseUrlParseValidatesSchemesStripsProtocolSuffixesOnlyAndRejectsMalformed() {
        assertEquals(BaseUrlParseResult.Empty, BaseUrl.parse("   "))
        assertTrue(BaseUrl.parse("ftp://example.com") is BaseUrlParseResult.Invalid)
        assertTrue(BaseUrl.parse("https://bad host/sync") is BaseUrlParseResult.Invalid)
        assertTrue(BaseUrl.parse("https://") is BaseUrlParseResult.Invalid)
        assertTrue(BaseUrl.parse("https://:8080/sync") is BaseUrlParseResult.Invalid)

        val plain = BaseUrl.parse("https://sync.koreader.rocks/") as BaseUrlParseResult.Valid
        assertEquals("https://sync.koreader.rocks", plain.url.value)
        assertFalse(plain.wasNormalized)
        assertFalse(plain.url.isCleartextHttp)
        assertEquals("https://sync.koreader.rocks/users/auth", plain.url.resolve("users/auth"))

        val http = BaseUrl.parse("http://192.168.1.5:8080/custom/users/auth") as BaseUrlParseResult.Valid
        assertEquals("http://192.168.1.5:8080/custom", http.url.value)
        assertTrue(http.wasNormalized)
        assertTrue(http.url.isCleartextHttp)

        val getPasted = BaseUrl.parse("https://host.example/sync/syncs/progress/abcdef12?q=1#frag") as BaseUrlParseResult.Valid
        assertEquals("https://host.example/sync", getPasted.url.value)
        assertTrue(getPasted.wasNormalized)

        assertNotNull(BaseUrl.parseOrNull("https://host.example"))
        assertNull(BaseUrl.parseOrNull("not-a-url"))
    }

    @Test
    fun httpStatusCoversStandardCodesAndUnknownFallback() {
        assertEquals("OK", HttpStatus.reasonPhrase(200))
        assertEquals("Created", HttpStatus.reasonPhrase(201))
        assertEquals("Bad Request", HttpStatus.reasonPhrase(400))
        assertEquals("Unauthorized", HttpStatus.reasonPhrase(401))
        assertEquals("Payload Too Large", HttpStatus.reasonPhrase(413))
        assertEquals("Unprocessable Entity", HttpStatus.reasonPhrase(422))
        assertEquals("Service Unavailable", HttpStatus.reasonPhrase(503))
        assertEquals("Status", HttpStatus.reasonPhrase(418))
    }
}
