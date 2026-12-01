package io.tessera.securitymaster.resolve

import com.github.tomakehurst.wiremock.WireMockServer
import com.github.tomakehurst.wiremock.client.WireMock.aResponse
import com.github.tomakehurst.wiremock.client.WireMock.post
import com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor
import com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo
import com.github.tomakehurst.wiremock.core.WireMockConfiguration.options
import io.tessera.securitymaster.domain.IdType
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.AfterAll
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
import java.util.concurrent.Callable
import java.util.concurrent.Executors

/**
 * Spec for POST /securities/resolve (P01 deep dive §2): real Postgres (Testcontainers),
 * fake OpenFIGI (WireMock). Written before the implementation.
 */
@SpringBootTest(properties = ["tessera.relay.enabled=false"]) // no Kafka here: OutboxRelayIT covers it
@Testcontainers
class ResolutionServiceIT(
    @Autowired private val context: WebApplicationContext,
    @Autowired private val jdbc: JdbcClient,
    @Autowired private val resolution: ResolutionService,
) {
    private val mvc: MockMvc by lazy { MockMvcBuilders.webAppContextSetup(context).build() }

    @BeforeEach
    fun reset() {
        jdbc.sql("TRUNCATE security, security_version, security_xref, attribute_observation, outbox, data_ops_task").update()
        openFigi.resetAll()
    }

    @Test
    fun `unknown ISIN creates a PENDING security, FIGI xrefs and a steward task`() {
        openFigiReturns(APPLE_MAPPING)

        mvc.post("/securities/resolve") { json("""{"isin": "US0378331005"}""") }.andExpect {
            status { isCreated() }
            jsonPath("$.status") { value("PENDING") }
            jsonPath("$.security_id") { isNotEmpty() }
        }

        assertThat(count("SELECT count(*) FROM security")).isEqualTo(1)
        assertThat(count("SELECT count(*) FROM security_xref WHERE id_type = 'FIGI' AND id_value = 'BBG000B9XRY4'"))
            .isEqualTo(1)
        assertThat(count("SELECT count(*) FROM data_ops_task WHERE kind = 'NEW_PENDING'")).isEqualTo(1)
        assertThat(count("SELECT count(*) FROM outbox")).isEqualTo(1)
    }

    @Test
    fun `known ISIN returns 200 with the same id`() {
        openFigiReturns(APPLE_MAPPING)
        val first = resolution.resolve(IdentifierRef(IdType.ISIN, "US0378331005"), TODAY)

        mvc.post("/securities/resolve") { json("""{"isin": "US0378331005"}""") }.andExpect {
            status { isOk() }
            jsonPath("$.security_id") { value(first.securityId.toString()) }
        }
        openFigi.verify(1, postRequestedFor(urlEqualTo("/v3/mapping"))) // second call never left the service
    }

    @Test
    fun `invalid check digit is rejected with 400 before calling OpenFIGI`() {
        mvc.post("/securities/resolve") { json("""{"isin": "US0378331006"}""") }.andExpect {
            status { isBadRequest() }
        }
        openFigi.verify(0, postRequestedFor(urlEqualTo("/v3/mapping")))
    }

    @Test
    fun `OpenFIGI no-match is 422 and creates nothing`() {
        openFigiReturns("""[{"warning": "No identifier found."}]""")

        mvc.post("/securities/resolve") { json("""{"isin": "US0000000002"}""") }.andExpect {
            status { isUnprocessableContent() }
        }
        assertThat(count("SELECT count(*) FROM security")).isEqualTo(0)
    }

    @Test
    fun `OpenFIGI down still creates PENDING plus an ENRICHMENT_FAILED task`() {
        openFigi.stubFor(post(urlEqualTo("/v3/mapping")).willReturn(aResponse().withStatus(503)))

        val result = resolution.resolve(IdentifierRef(IdType.ISIN, "US0378331005"), TODAY)

        assertThat(result.created).isTrue()
        assertThat(result.status).isEqualTo("PENDING")
        assertThat(count("SELECT count(*) FROM data_ops_task WHERE kind = 'ENRICHMENT_FAILED'")).isEqualTo(1)
        openFigi.verify(3, postRequestedFor(urlEqualTo("/v3/mapping"))) // 1 try + 2 retries
    }

    @Test
    fun `concurrent resolves of the same unknown ISIN create exactly one security`() {
        openFigiReturns(APPLE_MAPPING)
        val pool = Executors.newFixedThreadPool(8)
        val results =
            pool
                .invokeAll(List(8) { Callable { resolution.resolve(IdentifierRef(IdType.ISIN, "US0378331005"), TODAY) } })
                .map { it.get() }
        pool.shutdown()

        assertThat(results.map { it.securityId }.toSet()).hasSize(1)
        assertThat(count("SELECT count(*) FROM security")).isEqualTo(1)
        assertThat(count("SELECT count(*) FROM security_xref WHERE id_type = 'ISIN'")).isEqualTo(1)
    }

    // ---- helpers ---------------------------------------------------------------------------------

    private fun count(sql: String): Long = jdbc.sql(sql).query(Long::class.java).single()

    private fun openFigiReturns(body: String) {
        openFigi.stubFor(
            post(urlEqualTo("/v3/mapping"))
                .willReturn(aResponse().withHeader("Content-Type", "application/json").withBody(body)),
        )
    }

    private fun org.springframework.test.web.servlet.MockHttpServletRequestDsl.json(body: String) {
        contentType = org.springframework.http.MediaType.APPLICATION_JSON
        content = body
    }

    companion object {
        private val TODAY: LocalDate = LocalDate.of(2026, 3, 16)

        // Shape of an OpenFIGI v3 mapping response for one job (values for Apple's composite listing).
        private const val APPLE_MAPPING = """
            [{"data": [{"figi": "BBG000B9XRY4", "name": "APPLE INC", "ticker": "AAPL", "exchCode": "US",
              "compositeFIGI": "BBG000B9XRY4", "shareClassFIGI": "BBG001S5N8V8",
              "securityType": "Common Stock", "marketSector": "Equity"}]}]
        """

        @Container
        @JvmStatic
        val postgres: PostgreSQLContainer = PostgreSQLContainer("postgres:16.16")

        @JvmStatic
        val openFigi: WireMockServer = WireMockServer(options().dynamicPort()).apply { start() }

        @JvmStatic
        @AfterAll
        fun stopWireMock() = openFigi.stop()

        @JvmStatic
        @DynamicPropertySource
        fun properties(registry: DynamicPropertyRegistry) {
            registry.add("spring.datasource.url", postgres::getJdbcUrl)
            registry.add("spring.datasource.username", postgres::getUsername)
            registry.add("spring.datasource.password", postgres::getPassword)
            registry.add("tessera.openfigi.base-url") { openFigi.baseUrl() }
            registry.add("tessera.openfigi.backoff-millis") { "10" }
        }
    }
}
