package io.tessera.securitymaster.golden

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.post
import org.springframework.test.web.servlet.setup.MockMvcBuilders
import org.springframework.web.context.WebApplicationContext
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import org.testcontainers.postgresql.PostgreSQLContainer
import java.time.LocalDate
import java.util.UUID

/** Spec for golden-source evaluation and steward create (P01 deep dive §3, step 7). */
@SpringBootTest(properties = ["tessera.relay.enabled=false"]) // no Kafka here: OutboxRelayIT covers it
@Testcontainers
class GoldenSourceIT(
    @Autowired private val context: WebApplicationContext,
    @Autowired private val jdbc: JdbcClient,
    @Autowired private val golden: GoldenSourceService,
) {
    private val mvc: MockMvc by lazy { MockMvcBuilders.webAppContextSetup(context).build() }

    @BeforeEach
    fun reset() {
        jdbc.sql("TRUNCATE security, security_version, security_xref, attribute_observation, outbox, data_ops_task").update()
    }

    @Test
    fun `steward create makes an ACTIVE security, version 1 and an outbox row`() {
        val id = createApple()
        assertThat(status(id)).isEqualTo("ACTIVE")
        assertThat(currentName(id)).isEqualTo("APPLE INC")
        assertThat(count("SELECT count(*) FROM outbox WHERE aggregate_version = 1")).isEqualTo(1)
    }

    @Test
    fun `an identifier already mapped is a 409`() {
        createApple()
        mvc.post("/securities") { json(APPLE_JSON) }.andExpect { status { isConflict() } }
    }

    @Test
    fun `an invalid identifier is a 400`() {
        mvc.post("/securities") { json(APPLE_JSON.replace("US0378331005", "US0378331006")) }.andExpect {
            status { isBadRequest() }
        }
    }

    @Test
    fun `higher-ranked source wins, losers are kept, a new version opens on the observation date`() {
        val id = createApple() // OPENFIGI "APPLE INC" on 2026-03-16

        golden.observe(id, "name", "SEC", "Apple Inc.", D2)

        assertThat(currentName(id)).isEqualTo("Apple Inc.")
        assertThat(version(id)).isEqualTo(2)
        assertThat(nameOn(id, D1)).isEqualTo("APPLE INC") // history kept: v1 still answers for D1
        val winners =
            jdbc
                .sql("SELECT source || '=' || is_winner FROM attribute_observation WHERE attribute = 'name' ORDER BY source")
                .query(String::class.java)
                .list()
        assertThat(winners).containsExactly("OPENFIGI=false", "SEC=true")
        assertThat(count("SELECT count(*) FROM outbox WHERE aggregate_version = 2")).isEqualTo(1)
    }

    @Test
    fun `a lower-ranked source does not change anything`() {
        val id = createApple()
        golden.observe(id, "name", "SEC", "Apple Inc.", D2)

        golden.observe(id, "name", "NPORT", "APPLE INC COM", D3)

        assertThat(currentName(id)).isEqualTo("Apple Inc.")
        assertThat(version(id)).isEqualTo(2)
        assertThat(count("SELECT count(*) FROM attribute_observation WHERE source = 'NPORT' AND NOT is_winner")).isEqualTo(1)
    }

    @Test
    fun `a MANUAL override beats every vendor and creates version + 1`() {
        val id = createApple()
        golden.observe(id, "name", "SEC", "Apple Inc.", D2)

        golden.observe(id, "name", "MANUAL", "Apple Inc. (steward)", D3)

        assertThat(currentName(id)).isEqualTo("Apple Inc. (steward)")
        assertThat(version(id)).isEqualTo(3)
    }

    @Test
    fun `a same-day correction replaces the open version and bumps its number`() {
        val id = createApple() // v1 opened on D1

        golden.observe(id, "name", "SEC", "Apple Inc.", D1)

        assertThat(currentName(id)).isEqualTo("Apple Inc.")
        assertThat(version(id)).isEqualTo(2)
        assertThat(count("SELECT count(*) FROM security_version")).isEqualTo(1) // replaced, not added
        assertThat(count("SELECT count(*) FROM attribute_observation WHERE value = 'APPLE INC'")).isEqualTo(1) // audit
    }

    @Test
    fun `a backdated change raises a steward task instead of rewriting history`() {
        val id = createApple()
        golden.observe(id, "name", "SEC", "Apple Inc.", D2) // v2 opens on D2

        golden.observe(id, "name", "MANUAL", "Earlier name", D1) // effective before v2 started

        assertThat(currentName(id)).isEqualTo("Apple Inc.")
        assertThat(count("SELECT count(*) FROM data_ops_task WHERE kind = 'BACKDATED_CHANGE'")).isEqualTo(1)
    }

    // ---- helpers ---------------------------------------------------------------------------------

    private fun createApple(): UUID {
        val body =
            mvc
                .post("/securities") { json(APPLE_JSON) }
                .andExpect { status { isCreated() } }
                .andReturn()
                .response.contentAsString
        return UUID.fromString(Regex("\"security_id\":\"([^\"]+)\"").find(body)!!.groupValues[1])
    }

    private fun count(sql: String): Long = jdbc.sql(sql).query(Long::class.java).single()

    private fun status(id: UUID) =
        jdbc
            .sql("SELECT status FROM security WHERE security_id = :id")
            .param("id", id)
            .query(String::class.java)
            .single()

    private fun version(id: UUID) =
        jdbc
            .sql("SELECT current_version FROM security WHERE security_id = :id")
            .param("id", id)
            .query(Int::class.java)
            .single()

    private fun currentName(id: UUID) =
        jdbc
            .sql("SELECT name FROM security_version WHERE security_id = :id AND valid_to IS NULL")
            .param("id", id)
            .query(String::class.java)
            .single()

    private fun nameOn(
        id: UUID,
        d: LocalDate,
    ) = jdbc
        .sql(
            """SELECT name FROM security_version WHERE security_id = :id
               AND valid_from <= :d AND (valid_to IS NULL OR :d < valid_to)""",
        ).param("id", id)
        .param("d", d)
        .query(String::class.java)
        .single()

    private fun org.springframework.test.web.servlet.MockHttpServletRequestDsl.json(body: String) {
        contentType = org.springframework.http.MediaType.APPLICATION_JSON
        content = body
    }

    companion object {
        private val D1 = LocalDate.of(2026, 3, 16)
        private val D2 = LocalDate.of(2026, 3, 17)
        private val D3 = LocalDate.of(2026, 3, 18)

        private const val APPLE_JSON = """
            {"name": "APPLE INC", "source": "OPENFIGI", "security_type": "Common Stock", "asset_class": "Equity",
             "currency": "USD", "primary_mic": "XNAS", "valid_from": "2026-03-16",
             "identifiers": [{"id_type": "ISIN", "id_value": "US0378331005"},
                             {"id_type": "TICKER", "id_value": "AAPL", "mic": "XNAS"}]}
        """

        @Container
        @JvmStatic
        val postgres: PostgreSQLContainer = PostgreSQLContainer("postgres:16.16")

        @JvmStatic
        @DynamicPropertySource
        fun properties(registry: DynamicPropertyRegistry) {
            registry.add("spring.datasource.url", postgres::getJdbcUrl)
            registry.add("spring.datasource.username", postgres::getUsername)
            registry.add("spring.datasource.password", postgres::getPassword)
        }
    }
}
