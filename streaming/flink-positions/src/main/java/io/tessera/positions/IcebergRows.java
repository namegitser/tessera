package io.tessera.positions;

import java.math.BigDecimal;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;

/** Rows for the Iceberg sinks, in the contracts' column order (decimal(38,10), UTC timestamps). */
public final class IcebergRows {
    private IcebergRows() {}

    static DecimalData dec(BigDecimal v) {
        return v == null ? null : DecimalData.fromBigDecimal(v.setScale(10, java.math.RoundingMode.HALF_UP), 38, 10);
    }

    static TimestampData ts(long millis) {
        return millis <= 0 ? null : TimestampData.fromEpochMillis(millis);
    }

    /** contracts/tables/trading.positions_intraday.yaml */
    public static RowData position(MinuteSnapshotFunction.Snapshot s, String jobVersion) {
        MtmRow r = s.row();
        return GenericRowData.of(
                r.businessDate() == null ? null : (int) r.businessDate().toEpochDay(),
                TimestampData.fromEpochMillis(s.snapshotMillis()), ts(r.asOfEventMillis()),
                StringData.fromString(r.bookId()), StringData.fromString(r.securityId()),
                dec(r.qty()), dec(r.avgCost()), dec(r.lastPrice()), ts(r.lastTickMillis()),
                StringData.fromString(r.currency()), dec(r.mvLocal()), dec(r.unrealisedLocal()),
                dec(r.dayPnlLocal()), dec(r.realisedLocal()), dec(r.fxRateUsed()), dec(r.mvBase()),
                r.eventsApplied(), StringData.fromString(jobVersion));
    }

    /** contracts/tables/market.ticks_1min.yaml */
    /** market.ticks_unscored: a tick the model server did not score, and why (P09). */
    public static RowData unscored(io.tessera.positions.scoring.ScoredTick s) {
        return GenericRowData.of(StringData.fromString(s.tick().securityId()), ts(s.tick().tsMillis()),
                dec(s.tick().price()), s.tick().seq(), StringData.fromString(s.status()));
    }

    public static RowData bar(TickBar b) {
        return GenericRowData.of(StringData.fromString(b.securityId()), TimestampData.fromEpochMillis(b.minuteStartMillis()),
                dec(b.open()), dec(b.high()), dec(b.low()), dec(b.close()), b.tickCount());
    }
}
