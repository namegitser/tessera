package io.tessera.positions;

import java.time.Duration;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * Drops repeated trade events (P04 step 5). Keyed by event_id: the first arrival passes, any later
 * one goes to the DUPLICATES side output. The remembered ids expire after 24 hours of processing
 * time (state TTL), so state stays bounded: the simulator's duplicates arrive within the same day.
 */
public class DedupFunction extends KeyedProcessFunction<String, TradeEvent, TradeEvent> {
    public static final OutputTag<TradeEvent> DUPLICATES = new OutputTag<>("duplicates") {};
    static final Duration TTL = Duration.ofHours(24);

    private transient ValueState<Boolean> seen;

    @Override
    public void open(OpenContext context) {
        StateTtlConfig ttl = StateTtlConfig.newBuilder(TTL)
                .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                .build();
        ValueStateDescriptor<Boolean> descriptor = new ValueStateDescriptor<>("seen", Types.BOOLEAN);
        descriptor.enableTimeToLive(ttl);
        seen = getRuntimeContext().getState(descriptor);
    }

    @Override
    public void processElement(TradeEvent event, Context ctx, Collector<TradeEvent> out) throws Exception {
        if (seen.value() != null) {
            ctx.output(DUPLICATES, event);
            return;
        }
        seen.update(Boolean.TRUE);
        out.collect(event);
    }
}
