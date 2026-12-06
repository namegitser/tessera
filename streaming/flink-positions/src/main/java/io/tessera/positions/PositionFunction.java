package io.tessera.positions;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * Positions keyed by book|security (P04 step 10; deep dive §7-§8): SOD baseline + today's deltas,
 * re-folded on every change, so it does not matter whether the SOD row arrives before or after the
 * day's first trades. A newer (or corrected same-date) SOD replaces the baseline and drops deltas dated before it (the ABOR
 * already has them); a delta dated before the current SOD goes to PRE_SOD (restatement territory).
 */
public class PositionFunction extends KeyedCoProcessFunction<String, PositionDelta, SodPosition, PositionSnapshot> {
    public static final OutputTag<PositionDelta> PRE_SOD = new OutputTag<>("pre-sod") {};

    private transient ValueState<SodPosition> sod;
    private transient ListState<PositionDelta> deltas;

    @Override
    public void open(OpenContext context) {
        sod = getRuntimeContext().getState(new ValueStateDescriptor<>("sod", TypeInformation.of(SodPosition.class)));
        deltas = getRuntimeContext().getListState(
                new ListStateDescriptor<>("deltas", TypeInformation.of(PositionDelta.class)));
    }

    @Override
    public void processElement1(PositionDelta delta, Context ctx, Collector<PositionSnapshot> out) throws Exception {
        SodPosition baseline = sod.value();
        if (baseline != null && delta.tradeDate().isBefore(baseline.businessDate())) {
            ctx.output(PRE_SOD, delta);
            return;
        }
        deltas.add(delta);
        out.collect(fold(baseline, delta.bookId(), delta.securityId(), delta.currency()));
    }

    @Override
    public void processElement2(SodPosition row, Context ctx, Collector<PositionSnapshot> out) throws Exception {
        SodPosition baseline = sod.value();
        if (baseline != null && row.businessDate().isBefore(baseline.businessDate())) {
            return; // an older start of day: nothing to rebase. The SAME date is a correction (a
        }           // re-run of build_sod_positions) and replaces the baseline.
        sod.update(row);
        List<PositionDelta> kept = new ArrayList<>();
        for (PositionDelta d : deltas.get()) {
            if (!d.tradeDate().isBefore(row.businessDate())) {
                kept.add(d);
            }
        }
        deltas.update(kept);
        out.collect(fold(row, row.bookId(), row.securityId(), row.currency()));
    }

    /** SOD + today's deltas, in arrival order, through the average-cost fold. */
    PositionSnapshot fold(SodPosition baseline, String book, String security, String currency) throws Exception {
        BigDecimal sodQty = baseline == null ? BigDecimal.ZERO : baseline.sodQuantity();
        BigDecimal sodCost = baseline == null ? BigDecimal.ZERO : sodQty.multiply(baseline.sodAvgCost(), AvgCost.MC);
        AvgCost.Pos pos = new AvgCost.Pos(sodQty, sodCost, BigDecimal.ZERO);
        List<TradeLeg> trades = new ArrayList<>();
        long asOf = 0;
        long count = 0;
        for (PositionDelta d : deltas.get()) {
            pos = AvgCost.apply(pos, d.quantity(), d.price());
            trades.add(new TradeLeg(d.quantity(), d.price()));
            asOf = Math.max(asOf, d.eventTimeMillis());
            count++;
        }
        return new PositionSnapshot(book, security, baseline == null ? null : baseline.businessDate(),
                baseline == null ? currency : baseline.currency(), pos.qty(), pos.cost(), pos.realised(), sodQty,
                baseline == null ? null : baseline.prevCloseAdj(),
                baseline == null ? BigDecimal.ONE : baseline.fxRatePrev(), trades, asOf, count);
    }
}
