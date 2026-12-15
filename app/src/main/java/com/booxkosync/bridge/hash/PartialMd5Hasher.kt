package com.booxkosync.bridge.hash

import com.booxkosync.bridge.domain.BookHash
import java.io.File
import java.io.RandomAccessFile
import java.security.MessageDigest
import kotlin.math.min

/**
 * Clean-room implementation of KOReader's partial-MD5 document fingerprint
 * and helper MD5 digests for KOSync credentials and filename mode.
 *
 * Samples up to 12 fixed 1024-byte windows (at most 12 KiB total I/O).
 * First offset is 0 (matching LuaJIT's bit.lshift(1024, -2) == 0).
 */
object PartialMd5Hasher {

    const val SAMPLE_SIZE = 1024
    private const val HEX_CHARS = "0123456789abcdef"

    val SAMPLE_OFFSETS = longArrayOf(
        0L,              // sample 0 (i = -1)
        1_024L,          // sample 1 (i =  0)
        4_096L,          // sample 2 (i =  1)
        16_384L,         // sample 3 (i =  2)
        65_536L,         // sample 4 (i =  3)
        262_144L,        // sample 5 (i =  4)
        1_048_576L,      // sample 6 (i =  5)
        4_194_304L,      // sample 7 (i =  6)
        16_777_216L,     // sample 8 (i =  7)
        67_108_864L,     // sample 9 (i =  8)
        268_435_456L,    // sample 10 (i = 9)
        1_073_741_824L   // sample 11 (i = 10)
    )

    /**
     * Computes KOReader's binary partial MD5 for [file] as a typed [BookHash].
     */
    fun computePartialMd5(file: File): BookHash {
        val digest = MessageDigest.getInstance("MD5")
        val buffer = ByteArray(SAMPLE_SIZE)

        RandomAccessFile(file, "r").use { raf ->
            val fileLength = raf.length()
            for (offset in SAMPLE_OFFSETS) {
                if (offset >= fileLength) {
                    break
                }
                raf.seek(offset)
                val target = min(SAMPLE_SIZE.toLong(), fileLength - offset).toInt()
                var totalRead = 0
                while (totalRead < target) {
                    val n = raf.read(buffer, totalRead, target - totalRead)
                    if (n <= 0) {
                        break
                    }
                    totalRead += n
                }
                if (totalRead > 0) {
                    digest.update(buffer, 0, totalRead)
                }
            }
        }

        val hex = digest.digest().toLowerHex()
        return requireNotNull(BookHash.parse(hex)) { "MD5 hex digest must be a valid BookHash" }
    }

    /**
     * Computes KOSync filename-mode document hash: lowercase MD5 of UTF-8 basename.
     */
    fun computeFilenameMd5(pathOrName: String): BookHash {
        val basename = File(pathOrName).name
        val hex = md5Hex(basename)
        return requireNotNull(BookHash.parse(hex)) { "Filename MD5 hex digest must be a valid BookHash" }
    }

    /**
     * Computes lowercase 32-char hex MD5 of a UTF-8 string (e.g. KOReader-sync password -> x-auth-key).
     */
    fun md5Hex(text: String): String = md5Hex(text.toByteArray(Charsets.UTF_8))

    fun md5Hex(bytes: ByteArray): String {
        val digest = MessageDigest.getInstance("MD5")
        return digest.digest(bytes).toLowerHex()
    }

    private fun ByteArray.toLowerHex(): String {
        val out = CharArray(size * 2)
        for (i in indices) {
            val v = this[i].toInt() and 0xFF
            out[i * 2] = HEX_CHARS[v ushr 4]
            out[i * 2 + 1] = HEX_CHARS[v and 0x0F]
        }
        return String(out)
    }
}
