package io.tessera.contracts

import org.apache.avro.Schema
import org.apache.avro.SchemaCompatibility
import org.apache.avro.SchemaCompatibility.SchemaCompatibilityType.COMPATIBLE
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.DynamicTest
import org.junit.jupiter.api.TestFactory
import java.io.File

/**
 * Contract gate (P01 step 9): every schema under contracts/avro must
 *  1. parse, and
 *  2. be BACKWARD compatible with its version on the base ref (origin/main in CI): a consumer
 *     using the NEW schema must be able to read data written with the OLD one.
 * No Schema Registry needed: Avro's own checker does the same test the registry does.
 */
class SchemaCompatibilityTest {
    private val root = File(System.getProperty("repoRoot"))
    private val baseRef = System.getProperty("contractBaseRef")

    private val schemas =
        File(root, "contracts/avro")
            .walkTopDown()
            .filter { it.isFile && it.extension == "avsc" }
            .sortedBy { it.path }
            .toList()

    @TestFactory
    fun `every schema parses`() =
        schemas.map { file ->
            DynamicTest.dynamicTest(file.relativeTo(root).path) {
                val schema = Schema.Parser().parse(file)
                assertThat(schema.type).isEqualTo(Schema.Type.RECORD)
            }
        }

    @TestFactory
    fun `every schema is backward compatible with the base ref`() =
        schemas.map { file ->
            val path = file.relativeTo(root).path
            DynamicTest.dynamicTest("$path vs $baseRef") {
                val old = gitShow(path) ?: return@dynamicTest // new schema: nothing to be compatible with
                val result =
                    SchemaCompatibility.checkReaderWriterCompatibility(
                        Schema.Parser().parse(file.readText()), // reader = new schema
                        Schema.Parser().parse(old), // writer = schema already on the base ref
                    )
                assertThat(result.type)
                    .withFailMessage { "$path is not BACKWARD compatible with $baseRef: ${result.result.incompatibilities}" }
                    .isEqualTo(COMPATIBLE)
            }
        }

    /** The file's content on the base ref, or null if it does not exist there. */
    private fun gitShow(path: String): String? {
        val proc =
            ProcessBuilder("git", "show", "$baseRef:$path")
                .directory(root)
                .redirectErrorStream(false)
                .start()
        val text = proc.inputStream.bufferedReader().readText()
        return if (proc.waitFor() == 0) text else null
    }
}
