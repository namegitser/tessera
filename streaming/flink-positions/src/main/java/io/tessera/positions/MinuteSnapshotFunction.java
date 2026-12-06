package io.tessera.positions;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/**
 * One row per (book, security) per minute for trading.positions_intraday (P04 step 13). Keeps the
 * latest marked row; a processing-time timer at each minute boundary emits it with that boundary as
 * snapshot_ts, then re-arms for the next minute. Rows become visible at the next checkpoint commit.
 */
public class MinuteSnapshotFunction extends KeyedProcessFunction<String, MtmRow, MinuteSnapshotFunction.Snapshot> {
    static final long MINUTE = 60_000L;

    /** A marked row stamped with the minute boundary it represents. */
    public record Snapshot(long snapshotMillis, MtmRow row) {}

    private transient ValueState<MtmRow> latest;
    private transient ValueState<Long> armed;

    @Override
    public void open(OpenContext context) {
        latest = getRuntimeContext().getState(new ValueStateDescriptor<>("latest", TypeInformation.of(MtmRow.class)));
        armed = getRuntimeContext().getState(new ValueStateDescriptor<>("armed", Types.LONG));
    }

    static long nextBoundary(long now) {
        return (now / MINUTE + 1) * MINUTE;
    }

    @Override
    public void processElement(MtmRow row, Context ctx, Collector<Snapshot> out) throws Exception {
        latest.update(row);
        if (armed.value() == null) {
            long at = nextBoundary(ctx.timerService().currentProcessingTime());
            ctx.timerService().registerProcessingTimeTimer(at);
            armed.update(at);
        }
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<Snapshot> out) throws Exception {
        MtmRow row = latest.value();
        if (row != null) {
            out.collect(new Snapshot(timestamp, row));
        }
        long next = timestamp + MINUTE;
        ctx.timerService().registerProcessingTimeTimer(next);
        armed.update(next);
    }
}
