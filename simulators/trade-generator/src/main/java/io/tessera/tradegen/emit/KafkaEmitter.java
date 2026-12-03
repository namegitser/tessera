package io.tessera.tradegen.emit;

import io.confluent.kafka.serializers.KafkaAvroSerializer;
import io.tessera.tradegen.core.TradeEvent;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;

/**
 * Sends trade events to trading.trade_events.v1, keyed by book_id: all of a book's events land in
 * one partition, in order (blueprint §3.2). Replay and live modes send identical content; only the
 * timing differs.
 */
public final class KafkaEmitter {
    private final Producer<String, GenericRecord> producer;
    private final String topic;

    public KafkaEmitter(Producer<String, GenericRecord> producer, String topic) {
        this.producer = producer;
        this.topic = topic;
    }

    /** Producer settings per blueprint §4.2: acks=all, idempotent, max 5 in flight; never registers schemas. */
    public static Producer<String, GenericRecord> producer(String bootstrapServers, String schemaRegistryUrl) {
        return new KafkaProducer<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class,
                ProducerConfig.ACKS_CONFIG, "all",
                ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true,
                ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5,
                "schema.registry.url", schemaRegistryUrl,
                "auto.register.schemas", false, // registered by `make schemas` (the contract step)
                "use.latest.version", true));
    }

    /** Replay mode: sends every event in order and waits until Kafka acknowledged all of them. */
    public int send(List<TradeEvent> events) {
        List<Future<RecordMetadata>> acks = new ArrayList<>(events.size());
        for (TradeEvent e : events) {
            acks.add(producer.send(new ProducerRecord<>(topic, e.bookId(), TradeEventAvro.toRecord(e))));
        }
        await(acks);
        return acks.size();
    }

    /**
     * Live mode: each event is sent when the simulated clock reaches its event time; the clock runs
     * {@code speed} times faster than real time (speed 60: one simulated minute per second).
     */
    public int live(List<TradeEvent> events, double speed) throws InterruptedException {
        if (events.isEmpty()) {
            return 0;
        }
        Instant simulatedStart = events.get(0).eventTime();
        long wallStart = System.nanoTime();
        List<Future<RecordMetadata>> acks = new ArrayList<>(events.size());
        for (TradeEvent e : events) {
            long dueNanos = (long) (Duration.between(simulatedStart, e.eventTime()).toNanos() / speed);
            long waitNanos = dueNanos - (System.nanoTime() - wallStart);
            if (waitNanos > 0) {
                Thread.sleep(Duration.ofNanos(waitNanos));
            }
            acks.add(producer.send(new ProducerRecord<>(topic, e.bookId(), TradeEventAvro.toRecord(e))));
        }
        await(acks);
        return acks.size();
    }

    private static void await(List<Future<RecordMetadata>> acks) {
        try {
            for (Future<RecordMetadata> ack : acks) {
                ack.get(); // throws if Kafka did not take the record: the caller re-runs the window
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while waiting for Kafka", e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("Kafka did not acknowledge a record", e.getCause());
        }
    }
}
