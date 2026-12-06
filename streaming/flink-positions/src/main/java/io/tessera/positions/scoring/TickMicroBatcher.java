package io.tessera.positions.scoring;

import io.tessera.positions.Tick;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/**
 * Micro-batching for async I/O (P09 §15): flush a lane at {@code maxTicks} or {@code maxWaitMs}
 * after its first buffered tick, whichever comes first. The buffer is keyed list state, so it is
 * checkpointed: a failure loses no tick.
 */
public class TickMicroBatcher extends KeyedProcessFunction<Integer, Tick, TickBatch> {
    private final int maxTicks;
    private final long maxWaitMs;
    private transient ListState<Tick> buffer;
    private transient ValueState<Long> timer;

    public TickMicroBatcher(int maxTicks, long maxWaitMs) {
        this.maxTicks = maxTicks;
        this.maxWaitMs = maxWaitMs;
    }

    @Override
    public void open(OpenContext ctx) {
        buffer = getRuntimeContext().getListState(new ListStateDescriptor<>("tick-buffer", Tick.class));
        timer = getRuntimeContext().getState(new ValueStateDescriptor<>("flush-timer", Long.class));
    }

    @Override
    public void processElement(Tick tick, Context ctx, Collector<TickBatch> out) throws Exception {
        buffer.add(tick);
        List<Tick> held = new ArrayList<>();
        buffer.get().forEach(held::add);
        if (held.size() >= maxTicks) {
            flush(ctx.getCurrentKey(), held, out, ctx);
        } else if (timer.value() == null) {
            long at = ctx.timerService().currentProcessingTime() + maxWaitMs;
            ctx.timerService().registerProcessingTimeTimer(at);
            timer.update(at);
        }
    }

    @Override
    public void onTimer(long ts, OnTimerContext ctx, Collector<TickBatch> out) throws Exception {
        List<Tick> held = new ArrayList<>();
        buffer.get().forEach(held::add);
        timer.clear();
        if (!held.isEmpty()) {
            out.collect(new TickBatch(ctx.getCurrentKey(), held));
            buffer.clear();
        }
    }

    private void flush(int lane, List<Tick> held, Collector<TickBatch> out, Context ctx) throws Exception {
        out.collect(new TickBatch(lane, held));
        buffer.clear();
        Long pending = timer.value();
        if (pending != null) {
            ctx.timerService().deleteProcessingTimeTimer(pending);
            timer.clear();
        }
    }
}
