package io.tessera.positions;

import java.math.BigDecimal;
import java.util.Map;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;

/**
 * Marks positions to the latest tick, keyed by security_id (P04 step 11; deep dive §9). Positions
 * arrive per (book, security), ticks per security: this operator joins them. A tick older than the
 * one held is ignored; a new tick re-marks every book holding the security. Before the first tick
 * of the day a position is marked at its adjusted previous close.
 */
public class MarkToMarketFunction extends KeyedCoProcessFunction<String, PositionSnapshot, Tick, MtmRow> {
    private transient ValueState<Tick> latest;
    private transient MapState<String, PositionSnapshot> books;

    @Override
    public void open(OpenContext context) {
        latest = getRuntimeContext().getState(new ValueStateDescriptor<>("latest-tick", TypeInformation.of(Tick.class)));
        books = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("positions", Types.STRING, TypeInformation.of(PositionSnapshot.class)));
    }

    @Override
    public void processElement1(PositionSnapshot p, Context ctx, Collector<MtmRow> out) throws Exception {
        books.put(p.bookId(), p);
        Tick tick = latest.value();
        BigDecimal price = tick != null ? tick.price() : p.prevCloseAdj();
        if (price != null) {
            out.collect(Mtm.mark(p, price, tick != null ? tick.tsMillis() : 0L));
        }
    }

    @Override
    public void processElement2(Tick tick, Context ctx, Collector<MtmRow> out) throws Exception {
        Tick held = latest.value();
        if (held != null && tick.tsMillis() < held.tsMillis()) {
            return; // late tick: never move a price backwards
        }
        latest.update(tick);
        for (Map.Entry<String, PositionSnapshot> e : books.entries()) {
            out.collect(Mtm.mark(e.getValue(), tick.price(), tick.tsMillis()));
        }
    }
}
