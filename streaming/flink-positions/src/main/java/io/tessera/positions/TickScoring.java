package io.tessera.positions;

import org.apache.flink.api.common.functions.MapFunction;

/**
 * The Phase 09 seam on the tick branch (P04 §17): today a stateless pass-through with its own uid
 * ("tick-scoring"), so the later async-I/O scoring operator restores from a savepoint cleanly.
 */
public class TickScoring implements MapFunction<Tick, Tick> {
    @Override
    public Tick map(Tick tick) {
        return tick;
    }
}
