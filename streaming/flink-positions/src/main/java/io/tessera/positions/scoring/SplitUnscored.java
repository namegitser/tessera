package io.tessera.positions.scoring;

import java.util.List;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * An AsyncFunction has only its ResultFuture, so it cannot emit side outputs: this follows it and
 * routes UNSCORED ticks to {@link #UNSCORED} (rescored in batch later), scored ones downstream.
 */
public class SplitUnscored extends ProcessFunction<List<ScoredTick>, ScoredTick> {
    public static final OutputTag<ScoredTick> UNSCORED = new OutputTag<>("unscored") {};

    @Override
    public void processElement(List<ScoredTick> batch, Context ctx, Collector<ScoredTick> out) {
        for (ScoredTick s : batch) {
            if (s.scored()) {
                out.collect(s);
            } else {
                ctx.output(UNSCORED, s);
            }
        }
    }
}
