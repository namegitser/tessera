package io.tessera.securitymaster.outbox

import io.confluent.kafka.serializers.KafkaAvroSerializer
import org.apache.avro.generic.GenericRecord
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.Producer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.common.serialization.StringSerializer
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.scheduling.annotation.EnableScheduling
import org.springframework.transaction.support.TransactionTemplate
import java.time.Clock

@ConfigurationProperties("tessera.relay")
data class RelayProperties(
    val enabled: Boolean = true,
    val bootstrapServers: String,
    val schemaRegistryUrl: String,
    val topic: String = "reference.securities.v1",
    val batchSize: Int = 100,
)

/** The relay and its Kafka producer exist only when `tessera.relay.enabled=true` (the default). */
@Configuration
@EnableScheduling
@ConditionalOnProperty("tessera.relay.enabled", havingValue = "true", matchIfMissing = true)
class RelayConfig {
    @Bean(destroyMethod = "close")
    fun outboxProducer(props: RelayProperties): Producer<String, GenericRecord> =
        avroProducer(props.bootstrapServers, props.schemaRegistryUrl)

    @Bean
    fun outboxRelay(
        jdbc: JdbcClient,
        tx: TransactionTemplate,
        producer: Producer<String, GenericRecord>,
        props: RelayProperties,
        clock: Clock,
    ) = OutboxRelay(jdbc, tx, producer, props.topic, props.batchSize, clock)

    companion object {
        /** Producer settings per blueprint §4.2 (same as the P01 trade-generator sketch). */
        fun avroProducer(
            bootstrapServers: String,
            schemaRegistryUrl: String,
        ): Producer<String, GenericRecord> =
            KafkaProducer(
                mapOf(
                    ProducerConfig.BOOTSTRAP_SERVERS_CONFIG to bootstrapServers,
                    ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG to StringSerializer::class.java,
                    ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG to KafkaAvroSerializer::class.java,
                    ProducerConfig.ACKS_CONFIG to "all",
                    ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG to true,
                    ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION to 5,
                    "schema.registry.url" to schemaRegistryUrl,
                    // Schemas are registered by `make schemas` (the contract step), never by a producer.
                    "auto.register.schemas" to false,
                    "use.latest.version" to true,
                ),
            )
    }
}
