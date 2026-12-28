package com.booxkosync.bridge.domain

/**
 * Pure domain classification of an upstream server host with respect to
 * Tailscale tailnet routing.
 *
 * Only `*.ts.net` MagicDNS hostnames and RFC 6598 `100.64.0.0/10` CGNAT IPv4
 * addresses are classified as tailnet addresses; LAN, loopback, and public
 * servers are [NonTailnet] and bypass all Tailscale handling.
 */
sealed class AddressClassification {
    data class TailnetMagicDns(val normalizedHost: String) : AddressClassification()
    data class TailnetCgnatIpv4(val address: String) : AddressClassification()
    data object NonTailnet : AddressClassification()

    val isTailnet: Boolean
        get() = this !is NonTailnet
}

/**
 * Pure, side-effect-free tailnet address detector.
 *
 * Generic by design: recognizes only the standard Tailscale MagicDNS suffix
 * (`*.ts.net`) and the RFC 6598 CGNAT range (`100.64.0.0/10`, i.e.
 * `100.64.0.0`–`100.127.255.255`) without any hardcoded tailnet names or
 * server addresses.
 */
object TailnetAddress {

    private const val MAX_DNS_HOSTNAME_LENGTH = 253
    private const val MAX_DNS_LABEL_LENGTH = 63
    private const val CGNAT_FIRST_OCTET = 100
    private const val CGNAT_SECOND_OCTET_MASK = 0xC0 // top 2 bits of second octet (/10)
    private const val CGNAT_SECOND_OCTET_MATCH = 64  // 0b0100_0000 => 64..127

    fun classify(baseUrl: BaseUrl): AddressClassification =
        classifyHost(baseUrl.endpoint.host)

    fun isTailnet(baseUrl: BaseUrl): Boolean =
        classify(baseUrl).isTailnet

    fun isTailnetHost(rawHost: String): Boolean =
        classifyHost(rawHost).isTailnet

    fun classifyHost(rawHost: String): AddressClassification {
        val trimmed = rawHost.trim()
        if (trimmed.isEmpty()) return AddressClassification.NonTailnet

        parseCgnatIpv4(trimmed)?.let { return AddressClassification.TailnetCgnatIpv4(it) }
        parseMagicDnsHost(trimmed)?.let { return AddressClassification.TailnetMagicDns(it) }

        return AddressClassification.NonTailnet
    }

    /**
     * Strict dotted-quad IPv4 parser for `100.64.0.0/10` (`100.64.0.0`..`100.127.255.255`).
     * Rejects leading zeros (`100.064.0.1`), non-4-part shorthand, signs, and out-of-range octets.
     */
    private fun parseCgnatIpv4(candidate: String): String? {
        val parts = candidate.split('.')
        if (parts.size != 4) return null

        val octets = IntArray(4)
        for (i in 0 until 4) {
            val octet = parseStrictIpv4Octet(parts[i]) ?: return null
            octets[i] = octet
        }

        if (octets[0] != CGNAT_FIRST_OCTET) return null
        if ((octets[1] and CGNAT_SECOND_OCTET_MASK) != CGNAT_SECOND_OCTET_MATCH) return null

        return "${octets[0]}.${octets[1]}.${octets[2]}.${octets[3]}"
    }

    private fun parseStrictIpv4Octet(part: String): Int? {
        if (part.isEmpty() || part.length > 3) return null
        if (part.length > 1 && part[0] == '0') return null
        for (ch in part) {
            if (ch !in '0'..'9') return null
        }
        val value = part.toIntOrNull() ?: return null
        return if (value in 0..255) value else null
    }

    /**
     * Strict `*.ts.net` MagicDNS matcher (case-insensitive, optional single
     * trailing FQDN root dot). Requires at least one valid RFC 1123 DNS label
     * before `.ts.net` (rejects bare `ts.net`, `.ts.net`, `a..ts.net`, `notts.net`,
     * and `a.ts.net.example.com`).
     */
    private fun parseMagicDnsHost(candidate: String): String? {
        val withoutSingleRootDot = if (candidate.endsWith(".")) {
            candidate.dropLast(1)
        } else {
            candidate
        }
        if (withoutSingleRootDot.isEmpty() || withoutSingleRootDot.length > MAX_DNS_HOSTNAME_LENGTH) {
            return null
        }

        val lower = withoutSingleRootDot.lowercase()
        val labels = lower.split('.')
        if (labels.size < 3) return null
        if (labels[labels.size - 2] != "ts" || labels[labels.size - 1] != "net") return null

        for (label in labels) {
            if (!isValidDnsLabel(label)) return null
        }
        return lower
    }

    private fun isValidDnsLabel(label: String): Boolean {
        if (label.isEmpty() || label.length > MAX_DNS_LABEL_LENGTH) return false
        if (label.first() == '-' || label.last() == '-') return false
        for (ch in label) {
            val ok = (ch in 'a'..'z') || (ch in '0'..'9') || ch == '-'
            if (!ok) return false
        }
        return true
    }
}
