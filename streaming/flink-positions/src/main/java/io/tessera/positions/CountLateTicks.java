package io.tessera.positions;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.metrics.Counter;

/** Counts ticks that arrived behind the watermark (tessera_late_ticks_total, P04 metrics table). */
public class CountLateTicks extends RichMapFunction<Tick, Tick> {
    private transient Counter late;

    @Override
    public void open(OpenContext context) {
        late = getRuntimeContext().getMetricGroup().counter("tessera_late_ticks_total");
    }

    @Override
    public Tick map(Tick tick) {
        late.inc();
        return tick;
    }
}
