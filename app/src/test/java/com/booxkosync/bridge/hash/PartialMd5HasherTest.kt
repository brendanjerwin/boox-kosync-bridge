package com.booxkosync.bridge.hash

import org.junit.Assert.assertEquals
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.io.File
import java.io.FileNotFoundException

class PartialMd5HasherTest {

    @get:Rule
    val tempFolder = TemporaryFolder()

    /**
     * Generates deterministic CC0 pattern P(n)[i] = (i * 31 + (i >> 8)) mod 256
     * from pid1/kosync-conformance vectors/vectors.json.
     */
    private fun writePatternFile(name: String, size: Int): File {
        val file = tempFolder.newFile(name)
        val bytes = ByteArray(size) { i ->
            ((i * 31 + (i ushr 8)) and 0xFF).toByte()
        }
        file.writeBytes(bytes)
        return file
    }

    @Test
    fun goldenVectorsMatchKoreaderPartialMd5() {
        val vectors = listOf(
            500 to "21f0df72cce9bc7da8dae2512ee5feed",
            1_024 to "f4cd1641040a17288bb6104d9e66bdb5",
            1_025 to "170a888db01c00d8fc3e5d8d84de5838",
            2_048 to "d0e59a0c7b893c3b8d6a9bddbd64e631",
            3_000 to "d0e59a0c7b893c3b8d6a9bddbd64e631",
            200_000 to "1784b150454ef4cf6780ceb94af0386f",
            1_050_000 to "0fca5c751677ecbc2dcfe80ea75ace32"
        )

        for ((size, expected) in vectors) {
            val file = writePatternFile("vec_$size.bin", size)
            val actual = PartialMd5Hasher.computePartialMd5(file)
            assertEquals("Mismatch for P($size)", expected, actual.value)
        }
    }

    @Test
    fun emptyFileReturnsMd5OfEmptyBytes() {
        val file = tempFolder.newFile("empty.bin")
        assertEquals("d41d8cd98f00b204e9800998ecf8427e", PartialMd5Hasher.computePartialMd5(file).value)
    }

    @Test(expected = FileNotFoundException::class)
    fun missingFileThrowsFileNotFoundException() {
        PartialMd5Hasher.computePartialMd5(File(tempFolder.root, "does-not-exist.epub"))
    }

    @Test
    fun md5HexUsesLowercaseUtf8ForPasswordKey() {
        assertEquals("5ebe2294ecd0e0f08eab7690d2a6ee69", PartialMd5Hasher.md5Hex("secret"))
        assertEquals("d41d8cd98f00b204e9800998ecf8427e", PartialMd5Hasher.md5Hex(""))
        assertEquals("d41d8cd98f00b204e9800998ecf8427e", PartialMd5Hasher.md5Hex(ByteArray(0)))
    }

    @Test
    fun filenameMd5HashesBasenameOnly() {
        val expected = PartialMd5Hasher.md5Hex("Dune.epub")
        assertEquals(expected, PartialMd5Hasher.computeFilenameMd5("/storage/emulated/0/Books/Dune.epub").value)
        assertEquals(expected, PartialMd5Hasher.computeFilenameMd5("Dune.epub").value)
    }
}
