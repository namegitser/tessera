package io.tessera.securitymaster.golden

import io.tessera.securitymaster.domain.IdType
import io.tessera.securitymaster.persistence.NewSecurity
import io.tessera.securitymaster.persistence.SecurityRepository
import io.tessera.securitymaster.resolve.IdentifierRef
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.get
import org.springframework.test.web.servlet.post
import org.springframework.test.web.servlet.setup.MockMvcBuilders
import org.springframework.web.context.WebApplicationContext
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import org.testcontainers.postgresql.PostgreSQLContainer
import java.time.LocalDate
import java.util.UUID

/**
 * Spec for steward activation (P01 "Activation"; P01 S3A step 13 prerequisite): a steward completes
 * a PENDING security's attributes and makes it ACTIVE. One activation = one new SCD2 version and
 * one outbox event, so "highest version wins" consumers always see the status change.
 */
@SpringBootTest(properties = ["tessera.relay.enabled=false"]) // no Kafka here: OutboxRelayIT covers it
@Testcontainers
class ActivationIT(
    @Autowired private val context: WebApplicationContext,
    @Autowired private val jdbc: JdbcClient,
    @Autowired private val repo: SecurityRepository,
) {
    private val mvc: MockMvc by lazy { MockMvcBuilders.webAppContextSetup(context).build() }

    @BeforeEach
    fun reset() {
        jdbc.sql("TRUNCATE security, security_version, security_xref, attribute_observation, outbox, data_ops_task").update()
    }

    @Test
    fun `activation completes attributes, makes the security ACTIVE and publishes one versioned event`() {
        val id = pending(D1)

        activate(id, D1).andExpect {
            status { isOk() }
            jsonPath("$.status") { value("ACTIVE") }
        }

        assertThat(one("SELECT status FROM security WHERE security_id = '$id'")).isEqualTo("ACTIVE")
        assertThat(one("SELECT current_version::text FROM security WHERE security_id = '$id'")).isEqualTo("2")
        assertThat(one("SELECT currency || '/' || primary_mic FROM security_version WHERE valid_to IS NULL")).isEqualTo("USD/XNAS")
        assertThat(count("SELECT count(*) FROM security_version")).isEqualTo(1) // same day: replaced in place
        assertThat(count("SELECT count(*) FROM security_xref WHERE id_type = 'TICKER' AND id_value = 'AAPL' AND mic = 'XNAS'"))
            .isEqualTo(1)
        // Exactly one event for the activation, carrying the new version and the new status.
        assertThat(count("SELECT count(*) FROM outbox WHERE event_type = 'SecurityActivated'")).isEqualTo(1)
        assertThat(one("SELECT (payload->>'version') || ' ' || (payload->>'status') FROM outbox WHERE event_type = 'SecurityActivated'"))
            .isEqualTo("2 ACTIVE")
        // The steward's values are observations like any other source's: MANUAL, and winning.
        assertThat(count("SELECT count(*) FROM attribute_observation WHERE source = 'MANUAL' AND is_winner")).isEqualTo(2)
        // The API shows the trading units the generator rounds to (exact decimals, not floats).
        mvc.get("/securities/$id").andExpect {
            jsonPath("$.version.lot_size") { value(1) }
            jsonPath("$.version.tick_size") { value(0.01) }
        }
    }

    @Test
    fun `repeating the same activation changes nothing`() {
        val id = pending(D1)
        activate(id, D1).andExpect { status { isOk() } }

        activate(id, D1).andExpect {
            status { isOk() }
            jsonPath("$.status") { value("ACTIVE") }
        }

        assertThat(one("SELECT current_version::text FROM security WHERE security_id = '$id'")).isEqualTo("2")
        assertThat(count("SELECT count(*) FROM outbox WHERE event_type = 'SecurityActivated'")).isEqualTo(1)
    }

    @Test
    fun `invalid or missing attributes are a 400`() {
        val id = pending(D1)
        activate(id, D1, currency = "usd1").andExpect { status { isBadRequest() } }
        activate(id, D1, mic = null).andExpect { status { isBadRequest() } }
        assertThat(one("SELECT status FROM security WHERE security_id = '$id'")).isEqualTo("PENDING")
    }

    @Test
    fun `an unknown security is a 404`() {
        val unknown = UUID.randomUUID()
        activate(unknown, D1).andExpect {
            status { isNotFound() }
            jsonPath("$.detail") { value(org.hamcrest.Matchers.containsString(unknown.toString())) } // not just "no such URL"
        }
    }

    @Test
    fun `a backdated activation is a 409 and history is not rewritten`() {
        val id = pending(D2)
        activate(id, D1).andExpect { status { isConflict() } }
        assertThat(one("SELECT status FROM security WHERE security_id = '$id'")).isEqualTo("PENDING")
    }

    @Test
    fun `an ACTIVE security cannot be re-activated with different values`() {
        val id = pending(D1)
        activate(id, D1).andExpect { status { isOk() } }
        activate(id, D1, mic = "XNYS").andExpect { status { isConflict() } }
    }

    @Test
    fun `activation on a later date closes the old version and opens a new one`() {
        val id = pending(D1)

        activate(id, D2).andExpect { status { isOk() } }

        assertThat(count("SELECT count(*) FROM security_version")).isEqualTo(2)
        assertThat(one("SELECT valid_to::text FROM security_version WHERE version = 1")).isEqualTo("2026-03-17")
        assertThat(one("SELECT valid_from::text FROM security_version WHERE valid_to IS NULL")).isEqualTo("2026-03-17")
    }

    // ---- helpers ---------------------------------------------------------------------------------

    /** A PENDING security as resolution creates it: name and ISIN known, currency and MIC not. */
    private fun pending(validFrom: LocalDate): UUID {
        val id = UUID.fromString("00000000-0000-5000-8000-0000000000aa")
        repo.create(
            NewSecurity(
                securityId = id,
                status = "PENDING",
                validFrom = validFrom,
                name = "APPLE INC",
                assetClass = "Equity",
                securityType = "Common Stock",
                xrefs = listOf(IdentifierRef(IdType.ISIN, "US0378331005")),
                observations = mapOf("name" to "APPLE INC"),
                observationSource = "OPENFIGI",
                taskKinds = listOf("NEW_PENDING"),
                taskPayload = "{}",
            ),
        )
        return id
    }

    private fun activate(
        id: UUID,
        validFrom: LocalDate,
        currency: String = "USD",
        mic: String? = "XNAS",
    ) = mvc.post("/securities/$id/activate") {
        contentType = org.springframework.http.MediaType.APPLICATION_JSON
        content =
            """{"currency": "$currency", ${mic?.let { "\"primary_mic\": \"$it\", " } ?: ""}"ticker": "AAPL", "valid_from": "$validFrom"}"""
    }

    private fun one(sql: String): String? = jdbc.sql(sql).query(String::class.java).single()

    private fun count(sql: String): Int = jdbc.sql(sql).query(Int::class.java).single()

    companion object {
        private val D1 = LocalDate.of(2026, 3, 16)
        private val D2 = LocalDate.of(2026, 3, 17)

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
