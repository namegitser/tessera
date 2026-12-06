package io.tessera.positions;

import org.apache.flink.api.common.functions.AggregateFunction;

/**
 * Open/high/low/close over a window of one security's ticks. Open and close are by event time
 * (tsMillis, then seq), not arrival order, so an out-of-order tick inside the window lands right.
 */
public class Ohlc implements AggregateFunction<Tick, Ohlc.Acc, Ohlc.Acc> {

    /** Accumulator: first and last tick by (ts, seq), extremes and count. */
    public record Acc(Tick first, Tick last, java.math.BigDecimal high, java.math.BigDecimal low, long count) {}

    private static boolean before(Tick a, Tick b) {
        return a.tsMillis() < b.tsMillis() || (a.tsMillis() == b.tsMillis() && a.seq() < b.seq());
    }

    @Override
    public Acc createAccumulator() {
        return new Acc(null, null, null, null, 0);
    }

    @Override
    public Acc add(Tick t, Acc a) {
        if (a.count() == 0) {
            return new Acc(t, t, t.price(), t.price(), 1);
        }
        return new Acc(before(t, a.first()) ? t : a.first(), before(a.last(), t) ? t : a.last(),
                t.price().max(a.high()), t.price().min(a.low()), a.count() + 1);
    }

    @Override
    public Acc getResult(Acc a) {
        return a;
    }

    @Override
    public Acc merge(Acc a, Acc b) {
        if (a.count() == 0) {
            return b;
        }
        if (b.count() == 0) {
            return a;
        }
        return new Acc(before(b.first(), a.first()) ? b.first() : a.first(),
                before(a.last(), b.last()) ? b.last() : a.last(), a.high().max(b.high()), a.low().min(b.low()),
                a.count() + b.count());
    }

    static TickBar bar(String securityId, long windowStart, Acc a) {
        return new TickBar(securityId, windowStart, a.first().price(), a.high(), a.low(), a.last().price(), a.count());
    }
}
