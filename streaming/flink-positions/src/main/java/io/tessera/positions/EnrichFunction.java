package io.tessera.positions;

import java.time.Duration;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * Adds security attributes to trades (P04 step 6). The security master's state is broadcast to
 * every parallel instance; trades are keyed by security_id. A trade for a security not yet known is
 * PARKED and released when its reference arrives; after 10 minutes it goes to the UNENRICHED side
 * output (a dead-letter queue) and tessera_unenriched_total is incremented. A reference with a lower
 * version than the one held is ignored (the topic is compacted, but replays can reorder).
 */
public class EnrichFunction extends KeyedBroadcastProcessFunction<String, TradeEvent, SecurityRef, EnrichedTrade> {
    public static final MapStateDescriptor<String, SecurityRef> SECURITIES =
            new MapStateDescriptor<>("securities", Types.STRING, TypeInformation.of(SecurityRef.class));
    public static final OutputTag<TradeEvent> UNENRICHED = new OutputTag<>("unenriched") {};
    static final long PARK_MILLIS = Duration.ofMinutes(10).toMillis();
    static final ListStateDescriptor<TradeEvent> PARKED =
            new ListStateDescriptor<>("parked", TypeInformation.of(TradeEvent.class));

    private transient ListState<TradeEvent> parked;
    private transient ValueState<Long> deadline;
    private transient Counter unenriched;

    @Override
    public void open(OpenContext context) {
        parked = getRuntimeContext().getListState(PARKED);
        deadline = getRuntimeContext().getState(new ValueStateDescriptor<>("deadline", Types.LONG));
        unenriched = getRuntimeContext().getMetricGroup().counter("tessera_unenriched_total");
    }

    static EnrichedTrade enrich(TradeEvent trade, SecurityRef ref) {
        return new EnrichedTrade(trade, ref.currency(), ref.primaryMic(), ref.assetClass(), ref.version());
    }

    @Override
    public void processElement(TradeEvent trade, ReadOnlyContext ctx, Collector<EnrichedTrade> out) throws Exception {
        SecurityRef ref = ctx.getBroadcastState(SECURITIES).get(trade.securityId());
        if (ref != null) {
            out.collect(enrich(trade, ref));
            return;
        }
        parked.add(trade);
        if (deadline.value() == null) { // one timer per security, from the first parked trade
            long at = ctx.timerService().currentProcessingTime() + PARK_MILLIS;
            ctx.timerService().registerProcessingTimeTimer(at);
            deadline.update(at);
        }
    }

    @Override
    public void processBroadcastElement(SecurityRef ref, Context ctx, Collector<EnrichedTrade> out) throws Exception {
        SecurityRef held = ctx.getBroadcastState(SECURITIES).get(ref.securityId());
        if (held != null && held.version() > ref.version()) {
            return; // stale version
        }
        ctx.getBroadcastState(SECURITIES).put(ref.securityId(), ref);
        ctx.applyToKeyedState(PARKED, (key, state) -> {
            if (key.equals(ref.securityId())) {
                for (TradeEvent trade : state.get()) {
                    out.collect(enrich(trade, ref));
                }
                state.clear();
            }
        });
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<EnrichedTrade> out) throws Exception {
        for (TradeEvent trade : parked.get()) { // still unknown after 10 minutes: dead-letter it
            ctx.output(UNENRICHED, trade);
            unenriched.inc();
        }
        parked.clear();
        deadline.clear();
    }
}
