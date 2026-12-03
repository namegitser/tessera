package io.tessera.tradegen.emit;

import static org.assertj.core.api.Assertions.assertThat;

import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.testutil.MockSchemaRegistry;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.tessera.tradegen.core.TradeEvent;
import io.tessera.tradegen.core.TradeEvent.EventType;
import io.tessera.tradegen.core.TradeEvent.Side;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

/** Spec from the P01 test table (`EmitterIT`): real Kafka, mock Schema Registry. Written first. */
@Testcontainers
class EmitterIT {
    @Container
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.3.2");

    private static final String SCOPE = "emitter-it";
    private static final LocalDate DAY = LocalDate.of(2026, 3, 16);

    @Test
    void booksStayOnOnePartitionDecimalsRoundTripAndDuplicatesShareAnEventId() throws Exception {
        String topic = "it.trades." + UUID.randomUUID();
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(topic, 6, (short) 1))).all().get(); // 6 partitions, like the real topic
        }
        MockSchemaRegistry.getClientForScope(SCOPE).register(topic + "-value", new AvroSchema(TradeEventAvro.SCHEMA));

        TradeEvent dup = event("TSR-USLS", 2, "112", "250.12", "09:31:00");
        List<TradeEvent> events = List.of(
                event("TSR-USLS", 1, "200", "112.00", "09:30:05"),
                dup, dup, // the duplicate fault: the identical event twice
                event("TSR-USLS", 3, "7", "0.0100000001", "15:59:59"),
                event("TSR-INEQ", 1, "496430", "1254.80", "04:00:00"),
                event("TSR-INEQ", 2, "32", "2150.60", "05:43:46"));

        try (var producer = KafkaEmitter.producer(KAFKA.getBootstrapServers(), "mock://" + SCOPE)) {
            assertThat(new KafkaEmitter(producer, topic).send(events)).isEqualTo(events.size());
        }
        List<ConsumerRecord<String, GenericRecord>> records = consume(topic, events.size());

        assertThat(records).hasSize(events.size()); // generated events + duplicates
        Map<String, Set<Integer>> partitions = records.stream()
                .collect(Collectors.groupingBy(ConsumerRecord::key, Collectors.mapping(ConsumerRecord::partition, Collectors.toSet())));
        assertThat(partitions).allSatisfy((book, p) -> assertThat(p).as(book).hasSize(1)); // key = book_id
        for (String book : partitions.keySet()) {
            List<Instant> times = records.stream().filter(r -> r.key().equals(book))
                    .map(r -> (Instant) r.value().get("event_time")).toList();
            assertThat(times).isSorted(); // non-decreasing event_time within a book
        }
        // Decimals come back as BigDecimal with scale 10 and the same value, never via a double.
        for (int i = 0; i < events.size(); i++) {
            int index = i;
            GenericRecord r = records.stream().filter(x -> x.value().get("event_id").toString().equals(events.get(index).eventId().toString()))
                    .findFirst().orElseThrow().value();
            assertThat(r.get("price")).isInstanceOf(BigDecimal.class);
            assertThat(((BigDecimal) r.get("price")).scale()).isEqualTo(10);
            assertThat((BigDecimal) r.get("price")).isEqualByComparingTo(events.get(i).price());
            assertThat((BigDecimal) r.get("quantity")).isEqualByComparingTo(events.get(i).quantity());
        }
        // The duplicate arrives twice with one event_id: consumers dedupe on it.
        long dupCopies = records.stream().filter(r -> r.value().get("event_id").toString().equals(dup.eventId().toString())).count();
        assertThat(dupCopies).isEqualTo(2);
        assertThat(records.stream().map(r -> r.value().get("event_id").toString()).distinct().count()).isEqualTo(events.size() - 1);
    }

    private static TradeEvent event(String book, int n, String quantity, String price, String utcTime) {
        String tradeId = book + "-20260316-" + String.format("%06d", n);
        boolean india = book.equals("TSR-INEQ");
        return new TradeEvent(UUID.nameUUIDFromBytes(tradeId.getBytes(java.nio.charset.StandardCharsets.UTF_8)), tradeId, EventType.NEW, 1,
                "TSR-MASTER", book, UUID.nameUUIDFromBytes(("sec" + n).getBytes(java.nio.charset.StandardCharsets.UTF_8)), Side.BUY,
                new BigDecimal(quantity), new BigDecimal(price), india ? "INR" : "USD", india ? "INR" : "USD", DAY, DAY.plusDays(1),
                new BigDecimal("20.00"), new BigDecimal("1.25"), "BRK-GS", Instant.parse("2026-03-16T" + utcTime + "Z"), book + "-O1");
    }

    private static List<ConsumerRecord<String, GenericRecord>> consume(String topic, int expected) {
        Map<String, Object> props = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class,
                "schema.registry.url", "mock://" + SCOPE,
                "avro.use.logical.type.converters", true); // decimals as BigDecimal, dates as LocalDate
        try (KafkaConsumer<String, GenericRecord> consumer = new KafkaConsumer<>(props)) {
            List<TopicPartition> partitions = consumer.partitionsFor(topic).stream().map(p -> new TopicPartition(topic, p.partition())).toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            List<ConsumerRecord<String, GenericRecord>> out = new ArrayList<>();
            long deadline = System.currentTimeMillis() + 15_000;
            while (out.size() < expected && System.currentTimeMillis() < deadline) {
                consumer.poll(Duration.ofMillis(200)).forEach(out::add);
            }
            consumer.poll(Duration.ofSeconds(1)).forEach(out::add); // anything extra would show up here
            out.sort(java.util.Comparator.comparing((ConsumerRecord<String, GenericRecord> r) -> r.partition()).thenComparing(ConsumerRecord::offset));
            return out;
        }
    }
}
