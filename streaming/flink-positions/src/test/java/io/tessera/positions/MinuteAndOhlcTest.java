package io.tessera.positions;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.List;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.table.data.RowData;
import org.junit.jupiter.api.Test;

/** Specs for the minute snapshots, the OHLC aggregate and the Iceberg rows (P04 step 13). */
class MinuteAndOhlcTest {
    private static BigDecimal d(String v) {
        return new BigDecimal(v);
    }

    private static MtmRow row() {
        PositionSnapshot a = new PositionSnapshot("TSR-USLS", "A", LocalDate.of(2026, 3, 16), "USD", d("1200"),
                d("122400"), BigDecimal.ZERO, d("1000"), d("110.00"), BigDecimal.ONE,
                List.of(new TradeLeg(d("200"), d("112.00"))), 5L, 1L);
        return Mtm.mark(a, d("113.40"), 9L);
    }

    @Test
    void aSnapshotIsEmittedAtEachMinuteBoundary() throws Exception {
        var harness = new KeyedOneInputStreamOperatorTestHarness<>(
                new KeyedProcessOperator<>(new MinuteSnapshotFunction()), (MtmRow r) -> r.bookId() + "|" + r.securityId(),
                Types.STRING);
        harness.open();
        harness.setProcessingTime(30_000L);
        harness.processElement(row(), 1L);

        harness.setProcessingTime(60_000L); // first boundary
        harness.setProcessingTime(120_000L); // second boundary, no new row: the position is repeated

        assertThat(harness.extractOutputValues()).extracting(MinuteSnapshotFunction.Snapshot::snapshotMillis)
                .containsExactly(60_000L, 120_000L);
    }

    @Test
    void ohlcUsesEventTimeNotArrivalOrder() {
        Ohlc ohlc = new Ohlc();
        Ohlc.Acc acc = ohlc.createAccumulator();
        acc = ohlc.add(new Tick("A", 2_000L, d("101"), "USD", 2, false), acc);
        acc = ohlc.add(new Tick("A", 1_000L, d("100"), "USD", 1, false), acc); // late inside the window
        acc = ohlc.add(new Tick("A", 3_000L, d("99"), "USD", 3, false), acc);

        TickBar bar = Ohlc.bar("A", 0L, acc);

        assertThat(bar.open()).isEqualByComparingTo("100");
        assertThat(bar.close()).isEqualByComparingTo("99");
        assertThat(bar.high()).isEqualByComparingTo("101");
        assertThat(bar.low()).isEqualByComparingTo("99");
        assertThat(bar.tickCount()).isEqualTo(3);
    }

    @Test
    void positionRowFollowsTheContractColumnOrder() {
        RowData r = IcebergRows.position(new MinuteSnapshotFunction.Snapshot(60_000L, row()), "abc123");

        assertThat(r.getArity()).isEqualTo(18);
        assertThat(r.getString(3).toString()).isEqualTo("TSR-USLS");
        assertThat(r.getDecimal(5, 38, 10).toBigDecimal()).isEqualByComparingTo("1200");
        assertThat(r.getDecimal(12, 38, 10).toBigDecimal()).isEqualByComparingTo("3680.00"); // day P&L
        assertThat(r.getString(17).toString()).isEqualTo("abc123");
    }
}
