package io.tessera.positions;

import java.time.Duration;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * Trade lifecycle, keyed by trade_id (P04 step 8; deep dive §6). After keyBy(event_id) for dedup the
 * arrival order of one trade's events is no longer guaranteed, so this operator relies on versions:
 * last writer wins by version. NEW/AMEND with a higher version reverses the applied version and
 * applies the new one; an older or equal version goes to STALE; CANCEL reverses and is terminal
 * (#25). ALLOCATE/SETTLE change no trade-date quantity. Net effect is the same in any order.
 */
public class LifecycleFunction extends KeyedProcessFunction<String, EnrichedTrade, PositionDelta> {
    public static final OutputTag<EnrichedTrade> STALE = new OutputTag<>("stale") {};
    static final Duration TTL = Duration.ofDays(3); // older amendments reach the ABOR by restatement

    /** The version applied to positions (delta null once cancelled). */
    public record Applied(int version, boolean cancelled, PositionDelta delta) {}

    private transient ValueState<Applied> applied;

    @Override
    public void open(OpenContext context) {
        ValueStateDescriptor<Applied> descriptor =
                new ValueStateDescriptor<>("applied", TypeInformation.of(Applied.class));
        descriptor.enableTimeToLive(StateTtlConfig.newBuilder(TTL).build());
        applied = getRuntimeContext().getState(descriptor);
    }

    @Override
    public void processElement(EnrichedTrade t, Context ctx, Collector<PositionDelta> out) throws Exception {
        Applied current = applied.value();
        switch (t.trade().eventType()) {
            case "ALLOCATE", "SETTLE" -> {
                return;
            }
            case "CANCEL" -> {
                if (current != null && current.cancelled()) {
                    return; // already cancelled: idempotent
                }
                if (current != null) {
                    out.collect(current.delta().reversed());
                }
                applied.update(new Applied(t.trade().version(), true, null)); // a later NEW is ignored
            }
            default -> { // NEW, AMEND
                if (current != null && (current.cancelled() || t.trade().version() <= current.version())) {
                    ctx.output(STALE, t);
                    return;
                }
                if (current != null) {
                    out.collect(current.delta().reversed());
                }
                PositionDelta delta = PositionDelta.of(t);
                out.collect(delta);
                applied.update(new Applied(t.trade().version(), false, delta));
            }
        }
    }
}
