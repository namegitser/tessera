package io.tessera.securitymaster.outbox

import io.confluent.kafka.schemaregistry.avro.AvroSchema
import io.confluent.kafka.schemaregistry.testutil.MockSchemaRegistry
import io.confluent.kafka.serializers.KafkaAvroDeserializer
import io.tessera.securitymaster.domain.IdType
import io.tessera.securitymaster.golden.GoldenSourceService
import io.tessera.securitymaster.golden.StewardCreate
import io.tessera.securitymaster.golden.StewardService
import io.tessera.securitymaster.resolve.IdentifierRef
import org.apache.avro.Schema
import org.apache.avro.generic.GenericRecord
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.Producer
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.StringDeserializer
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.transaction.support.TransactionTemplate
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.postgresql.PostgreSQLContainer
import java.math.BigDecimal
import java.math.BigInteger
import java.nio.ByteBuffer
import java.time.Clock
import java.time.Duration
import java.time.LocalDate
import java.util.UUID
import java.util.concurrent.Executors

/**
 * Spec for the outbox relay (P01 step 10): real Postgres + real Kafka; the Schema Registry is
 * Confluent's in-memory mock (`mock://`), which behaves like the real one for one subject.
 * The Spring-managed relay is disabled; each test builds its own relays so it controls timing.
 */
@SpringBootTest(properties = ["tessera.relay.enabled=false"])
@Testcontainers
class OutboxRelayIT(
    @Autowired private val jdbc: JdbcClient,
    @Autowired private val tx: TransactionTemplate,
    @Autowired private val steward: StewardService,
    @Autowired private val golden: GoldenSourceService,
) {
    private val topic = "it.securities.${UUID.randomUUID()}" // fresh topic per test: no leftovers
    private lateinit var producer: Producer<String, GenericRecord>

    @BeforeEach
    fun setUp() {
        jdbc.sql("TRUNCATE security, security_version, security_xref, attribute_observation, outbox, data_ops_task").update()
        // Like `make schemas`: the subject is registered first, the producer never registers.
        val schema = javaClass.getResourceAsStream("/reference/security_state.v1.avsc").use { Schema.Parser().parse(it) }
        MockSchemaRegistry.getClientForScope(SCOPE).register("$topic-value", AvroSchema(schema))
        producer = RelayConfig.avroProducer(kafka.bootstrapServers, "mock://$SCOPE")
    }

    @AfterEach
    fun tearDown() = producer.close()

    @Test
    fun `three changes to one security arrive as versions 1, 2, 3 in order`() {
        val id = createApple()
        golden.observe(id, "name", "MANUAL", "Apple Inc. v2", D1.plusDays(1))
        golden.observe(id, "name", "MANUAL", "Apple Inc. v3", D1.plusDays(2))

        assertThat(relay().publishBatch()).isEqualTo(3)

        val records = consume(3)
        assertThat(records.map { it.key() }).containsOnly(id.toString()) // key = security_id
        assertThat(records.map { it.value()["version"] }).containsExactly(1, 2, 3)
        assertThat(records.last().value()["name"].toString()).isEqualTo("Apple Inc. v3")
        // Money-grade decimal survives the trip exactly: unscaled bytes at scale 10.
        val lot = records.last().value()["lot_size"] as ByteBuffer
        assertThat(BigDecimal(BigInteger(ByteArray(lot.remaining()).also { lot.get(it) }), 10))
            .isEqualByComparingTo(BigDecimal.ONE)
        assertThat(unpublished()).isZero()
    }

    @Test
    fun `a crash between send and mark gives a duplicate, never a gap`() {
        val id = createApple()
        val crashing = relay().apply { afterSend = { throw IllegalStateException("killed after send") } }

        assertThatThrownBy { crashing.publishBatch() }.hasMessageContaining("killed")
        assertThat(unpublished()).isEqualTo(1) // the mark rolled back with the crash

        assertThat(relay().publishBatch()).isEqualTo(1) // "restarted" relay sends it again
        val records = consume(2)
        assertThat(records.map { it.value()["version"] }).containsExactly(1, 1) // duplicate of v1
        assertThat(records.map { it.key() }).containsOnly(id.toString())
        assertThat(unpublished()).isZero()
    }

    @Test
    fun `with two relays only the lock holder publishes`() {
        createApple()
        val other = relay()
        var otherResult = -1
        val first =
            relay().apply {
                // While `first` holds the lock (sent, not yet committed), `other` runs on another
                // thread, so on another connection, and must back off.
                afterSend = {
                    Executors.newSingleThreadExecutor().use { otherResult = it.submit<Int> { other.publishBatch() }.get() }
                }
            }

        assertThat(first.publishBatch()).isEqualTo(1)
        assertThat(otherResult).isZero()
        assertThat(other.publishBatch()).isZero() // lock free now, but nothing left to send
        assertThat(consume(1)).hasSize(1)
    }

    private fun relay() = OutboxRelay(jdbc, tx, producer, topic, 100, Clock.systemUTC())

    private fun createApple(): UUID =
        steward.create(
            StewardCreate(
                name = "APPLE INC",
                currency = "USD",
                primaryMic = "XNAS",
                validFrom = D1,
                identifiers = listOf(IdentifierRef(IdType.ISIN, "US0378331005")),
            ),
        )

    private fun unpublished(): Int = jdbc.sql("SELECT count(*) FROM outbox WHERE published_at IS NULL").query(Int::class.java).single()

    /** Reads the topic from the beginning until [expected] records arrive (10 s max), then 1 s more for extras. */
    private fun consume(expected: Int): List<ConsumerRecord<String, GenericRecord>> {
        val props =
            mapOf(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG to kafka.bootstrapServers,
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG to StringDeserializer::class.java,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG to KafkaAvroDeserializer::class.java,
                "schema.registry.url" to "mock://$SCOPE",
            )
        KafkaConsumer<String, GenericRecord>(props).use { consumer ->
            val partitions = consumer.partitionsFor(topic).map { TopicPartition(topic, it.partition()) }
            consumer.assign(partitions)
            consumer.seekToBeginning(partitions)
            val out = mutableListOf<ConsumerRecord<String, GenericRecord>>()
            val deadline = System.currentTimeMillis() + 10_000
            while (out.size < expected && System.currentTimeMillis() < deadline) {
                out += consumer.poll(Duration.ofMillis(200))
            }
            out += consumer.poll(Duration.ofSeconds(1)) // anything beyond `expected` would show up here
            return out
        }
    }

    companion object {
        private const val SCOPE = "relay-it"
        private val D1 = LocalDate.of(2026, 3, 16)

        @Container
        @JvmStatic
        val postgres: PostgreSQLContainer = PostgreSQLContainer("postgres:16.16")

        @Container
        @JvmStatic
        val kafka: KafkaContainer = KafkaContainer("apache/kafka:4.3.2")

        @JvmStatic
        @DynamicPropertySource
        fun properties(registry: DynamicPropertyRegistry) {
            registry.add("spring.datasource.url", postgres::getJdbcUrl)
            registry.add("spring.datasource.username", postgres::getUsername)
            registry.add("spring.datasource.password", postgres::getPassword)
        }
    }
}
