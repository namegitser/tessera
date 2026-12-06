package io.tessera.positions;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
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
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.table.data.RowData;
import org.apache.flink.util.Collector;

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
    static final String SOD = "ibor.sod_positions.v1";
    static final org.apache.flink.util.OutputTag<Tick> LATE_TICKS = new org.apache.flink.util.OutputTag<>("late-ticks") {};

    private PositionsJob() {}

    public static void main(String[] args) throws Exception {
        String bootstrap = env("TESSERA_KAFKA_BOOTSTRAP", "kafka:29092");
        String registry = env("TESSERA_SCHEMA_REGISTRY_URL", "http://schema-registry:8081");
        String jobVersion = args.length >= 2 && args[0].equals("--job-version") ? args[1] : "dev";
        StreamExecutionEnvironment flink = StreamExecutionEnvironment.getExecutionEnvironment();
        flink.enableCheckpointing(30_000); // the Redis sink flushes on every checkpoint (session 3: 2PC sinks)

        DataStream<TradeEvent> trades = source(flink, bootstrap, registry, TRADES, "trading/trade_event.v1.avsc",
                        OffsetsInitializer.earliest())
                .map(AvroDecoders::trade).returns(TradeEvent.class).name("decode-trades").uid("decode-trades");
        // Event time for the 1-minute bars, generated INSIDE the Kafka source: one watermark per
        // partition, the operator sees their minimum. Assigned after the source, one fast partition
        // pushed the single watermark ahead and 292,791 ticks of the others were dropped as late.
        // Up to 5 s out of order; an idle partition (a closed market) must not hold it back.
        WatermarkStrategy<GenericRecord> tickTime = WatermarkStrategy
                .<GenericRecord>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                .withTimestampAssigner((record, ignored) -> (Long) record.get("ts"))
                .withIdleness(Duration.ofMinutes(1));
        DataStream<Tick> ticks = source(flink, bootstrap, registry, TICKS, "market/tick.v1.avsc",
                        OffsetsInitializer.latest(), tickTime)
                .map(AvroDecoders::tick).returns(Tick.class).name("decode-ticks").uid("decode-ticks")
                .map(new TickScoring()).returns(Tick.class).name("tick-scoring").uid("tick-scoring");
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

        DataStream<SodPosition> sod = source(flink, bootstrap, registry, SOD, "ibor/sod_position.v1.avsc",
                        OffsetsInitializer.earliest()) // compacted: the latest baseline per position
                .map(AvroDecoders::sod).returns(SodPosition.class).name("decode-sod").uid("decode-sod");

        SingleOutputStreamOperator<PositionDelta> deltas = enriched
                .keyBy(e -> e.trade().tradeId()).process(new LifecycleFunction()).name("lifecycle").uid("lifecycle");
        SingleOutputStreamOperator<PositionSnapshot> positions = deltas
                .keyBy(PositionDelta::key).connect(sod.keyBy(SodPosition::key)).process(new PositionFunction())
                .name("positions").uid("positions");
        SingleOutputStreamOperator<MtmRow> marked = positions
                .keyBy(PositionSnapshot::securityId).connect(ticks.keyBy(Tick::securityId))
                .process(new MarkToMarketFunction()).name("mark-to-market").uid("mark-to-market");
        SingleOutputStreamOperator<Mtm.BookTotals> totals = marked
                .keyBy(MtmRow::bookId).process(new BookAggregateFunction()).name("book-totals").uid("book-totals");

        marked.map(RedisWrites::position).returns(RedisWrite.class)
                .union(totals.map(RedisWrites::book).returns(RedisWrite.class),
                        ticks.map(RedisWrites::tick).returns(RedisWrite.class))
                .sinkTo(new RedisSink(env("TESSERA_REDIS_HOST", "redis"), 6379, jobVersion)).name("redis").uid("redis");

        // Iceberg history (exactly-once: committed on checkpoint). Minute snapshots of every position
        // and 1-minute OHLC bars of every security.
        var catalog = IcebergSinks.catalog(System.getenv());
        DataStream<RowData> snapshots = marked
                .keyBy(r -> r.bookId() + "|" + r.securityId()).process(new MinuteSnapshotFunction())
                .name("minute-snapshots").uid("minute-snapshots")
                .map(s -> IcebergRows.position(s, jobVersion)).returns(RowData.class).name("position-rows");
        IcebergSinks.append(snapshots, catalog, "trading", "positions_intraday", "iceberg-positions");
        SingleOutputStreamOperator<TickBar> barStream = ticks
                .keyBy(Tick::securityId)
                .window(TumblingEventTimeWindows.of(Duration.ofMinutes(1)))
                .sideOutputLateData(LATE_TICKS) // behind the watermark: counted, never silently lost
                .aggregate(new Ohlc(), new ProcessWindowFunction<Ohlc.Acc, TickBar, String, TimeWindow>() {
                    @Override
                    public void process(String security, Context ctx, Iterable<Ohlc.Acc> accs, Collector<TickBar> out) {
                        out.collect(Ohlc.bar(security, ctx.window().getStart(), accs.iterator().next()));
                    }
                })
                .name("ticks-1min").uid("ticks-1min");
        barStream.getSideOutput(LATE_TICKS).map(new CountLateTicks()).name("late-ticks").uid("late-ticks");
        DataStream<RowData> bars = barStream.map(IcebergRows::bar).returns(RowData.class).name("bar-rows");
        IcebergSinks.append(bars, catalog, "market", "ticks_1min", "iceberg-ticks-1min");

        // P09 §15: anomaly scoring branch, only when a model server is configured. Ticks are
        // batched per lane (100 ticks or 5 ms), scored with async I/O (100 ms timeout, 100 in
        // flight); unscored ticks go to Iceberg for later rescoring. The mark-to-market path above
        // never waits on it: timeouts and the breaker complete batches as UNSCORED.
        String modelServer = System.getenv("TESSERA_MODEL_SERVER_URL");
        if (modelServer != null && !modelServer.isBlank()) {
            var batches = ticks.keyBy(t -> Math.floorMod(t.securityId().hashCode(), 16))
                    .process(new io.tessera.positions.scoring.TickMicroBatcher(100, 5))
                    .name("tick-batches").uid("tick-batches");
            var scored = org.apache.flink.streaming.api.datastream.AsyncDataStream.unorderedWait(
                            batches, new io.tessera.positions.scoring.ModelServerAsyncFunction(modelServer),
                            100, java.util.concurrent.TimeUnit.MILLISECONDS, 100)
                    .name("score-ticks").uid("score-ticks")
                    .process(new io.tessera.positions.scoring.SplitUnscored())
                    .name("split-unscored").uid("split-unscored");
            scored.sinkTo(new io.tessera.positions.scoring.AnomalyScoreRedisSink(env("TESSERA_REDIS_HOST", "redis"), 6379))
                    .name("redis-anomaly").uid("redis-anomaly");
            IcebergSinks.append(scored.getSideOutput(io.tessera.positions.scoring.SplitUnscored.UNSCORED)
                            .map(IcebergRows::unscored).returns(org.apache.flink.table.data.RowData.class),
                    catalog, "market", "ticks_unscored", "iceberg-ticks-unscored");
        }

        unique.getSideOutput(DedupFunction.DUPLICATES).print("duplicate").name("log-duplicates");
        enriched.getSideOutput(EnrichFunction.UNENRICHED).print("unenriched").name("log-unenriched");
        deltas.getSideOutput(LifecycleFunction.STALE).print("stale").name("log-stale");
        positions.getSideOutput(PositionFunction.PRE_SOD).print("pre-sod").name("log-pre-sod");

        flink.execute("tessera-positions");
    }

    private static DataStream<GenericRecord> source(StreamExecutionEnvironment flink, String bootstrap,
            String registry, String topic, String schemaResource, OffsetsInitializer start) throws IOException {
        return source(flink, bootstrap, registry, topic, schemaResource, start, WatermarkStrategy.noWatermarks());
    }

    private static DataStream<GenericRecord> source(StreamExecutionEnvironment flink, String bootstrap,
            String registry, String topic, String schemaResource, OffsetsInitializer start,
            WatermarkStrategy<GenericRecord> watermarks) throws IOException {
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
        return flink.fromSource(source, watermarks, "kafka:" + topic)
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
