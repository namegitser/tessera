package io.tessera.positions;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.formats.avro.registry.confluent.ConfluentRegistryAvroDeserializationSchema;
import org.apache.flink.formats.avro.typeutils.GenericRecordAvroTypeInfo;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Live positions job (P04; blueprint §3.3). Session 1 wires the three sources and the first two
 * stages: trades -> dedup (by event_id) -> enrich (security master broadcast). Later sessions add
 * lifecycle, positions, mark to market, Redis and Iceberg sinks.
 *
 * <p>Configuration by environment: TESSERA_KAFKA_BOOTSTRAP, TESSERA_SCHEMA_REGISTRY_URL.
 */
public final class PositionsJob {
    static final String TRADES = "trading.trade_events.v1";
    static final String TICKS = "market.ticks.v1";
    static final String SECURITIES = "reference.securities.v1";

    private PositionsJob() {}

    public static void main(String[] args) throws Exception {
        String bootstrap = env("TESSERA_KAFKA_BOOTSTRAP", "kafka:29092");
        String registry = env("TESSERA_SCHEMA_REGISTRY_URL", "http://schema-registry:8081");
        StreamExecutionEnvironment flink = StreamExecutionEnvironment.getExecutionEnvironment();

        DataStream<TradeEvent> trades = source(flink, bootstrap, registry, TRADES, "trading/trade_event.v1.avsc",
                        OffsetsInitializer.earliest())
                .map(AvroDecoders::trade).returns(TradeEvent.class).name("decode-trades").uid("decode-trades");
        DataStream<Tick> ticks = source(flink, bootstrap, registry, TICKS, "market/tick.v1.avsc",
                        OffsetsInitializer.latest())
                .map(AvroDecoders::tick).returns(Tick.class).name("decode-ticks").uid("decode-ticks");
        BroadcastStream<SecurityRef> securities = source(flink, bootstrap, registry, SECURITIES,
                        "reference/security_state.v1.avsc", OffsetsInitializer.earliest()) // compacted: full state
                .map(AvroDecoders::security).returns(SecurityRef.class).name("decode-securities")
                .uid("decode-securities")
                .broadcast(EnrichFunction.SECURITIES);

        SingleOutputStreamOperator<TradeEvent> unique = trades
                .keyBy(TradeEvent::eventId).process(new DedupFunction()).name("dedup").uid("dedup");
        SingleOutputStreamOperator<EnrichedTrade> enriched = unique
                .keyBy(TradeEvent::securityId).connect(securities).process(new EnrichFunction())
                .name("enrich").uid("enrich");

        enriched.print("enriched").name("log-enriched");
        unique.getSideOutput(DedupFunction.DUPLICATES).print("duplicate").name("log-duplicates");
        enriched.getSideOutput(EnrichFunction.UNENRICHED).print("unenriched").name("log-unenriched");
        ticks.filter(Tick::isClose).print("close-tick").name("log-close-ticks");

        flink.execute("tessera-positions");
    }

    private static DataStream<GenericRecord> source(StreamExecutionEnvironment flink, String bootstrap,
            String registry, String topic, String schemaResource, OffsetsInitializer start) throws IOException {
        Schema reader = schema(schemaResource);
        KafkaSource<GenericRecord> source = KafkaSource.<GenericRecord>builder()
                .setBootstrapServers(bootstrap)
                .setTopics(topic)
                .setGroupId("tessera-positions")
                .setStartingOffsets(start)
                .setValueOnlyDeserializer(ConfluentRegistryAvroDeserializationSchema.forGeneric(reader, registry))
                .build();
        // Avro's own type information: with a plain GenericRecord class Flink falls back to Kryo,
        // which cannot copy Avro records between chained operators (UnsupportedOperationException).
        return flink.fromSource(source, WatermarkStrategy.noWatermarks(), "kafka:" + topic)
                .returns(new GenericRecordAvroTypeInfo(reader));
    }

    static Schema schema(String resource) throws IOException {
        try (InputStream in = PositionsJob.class.getClassLoader().getResourceAsStream(resource)) {
            if (in == null) {
                throw new IOException("schema not on the classpath: " + resource);
            }
            return new Schema.Parser().parse(new String(in.readAllBytes(), StandardCharsets.UTF_8));
        }
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }
}
