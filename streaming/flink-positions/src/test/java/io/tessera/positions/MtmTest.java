package io.tessera.positions;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Spec for Mtm (P04 step 11) with the golden Day 1 numbers of the P04 worked example. */
class MtmTest {
    private static final LocalDate DAY1 = LocalDate.of(2026, 3, 16);

    private static BigDecimal d(String v) {
        return new BigDecimal(v);
    }

    /** Stock A: SOD 1,000 @ 100.00, prev close 110.00; bought 200 @ 112.00 -> 1,200 @ 102.00. */
    private static PositionSnapshot stockA() {
        return new PositionSnapshot("TSR-USLS", "A", DAY1, "USD", d("1200"), d("122400"), BigDecimal.ZERO,
                d("1000"), d("110.00"), BigDecimal.ONE, List.of(new TradeLeg(d("200"), d("112.00"))),
                0L, 1L);
    }

    private static PositionSnapshot stockB() { // after the 2-for-1 split: -1,000 @ 25, prev close 24.00
        return new PositionSnapshot("TSR-USLS", "B", DAY1, "USD", d("-1000"), d("-25000"), BigDecimal.ZERO,
                d("-1000"), d("24.00"), BigDecimal.ONE, List.of(), 0L, 0L);
    }

    @Test
    void stockAAt11340() {
        MtmRow row = Mtm.mark(stockA(), d("113.40"), 0L);

        assertThat(row.mvLocal()).isEqualByComparingTo("136080.00");
        assertThat(row.unrealisedLocal()).isEqualByComparingTo("13680.00");
        assertThat(row.dayPnlLocal()).isEqualByComparingTo("3680.00"); // 3,400 + 280
        assertThat(row.avgCost()).isEqualByComparingTo("102.00");
    }

    @Test
    void usBookAtTheClose() {
        MtmRow a = Mtm.mark(stockA(), d("115.00"), 0L);
        MtmRow b = Mtm.mark(stockB(), d("23.50"), 0L);

        Mtm.BookTotals totals = Mtm.totals("TSR-USLS", List.of(a, b));

        assertThat(a.dayPnlLocal()).isEqualByComparingTo("5600.00");
        assertThat(b.dayPnlLocal()).isEqualByComparingTo("500.00"); // split-adjusted: no fake +12,250
        assertThat(totals.dayPnlBase()).isEqualByComparingTo("6100.00");
        assertThat(totals.longMvBase()).isEqualByComparingTo("138000.00");
        assertThat(totals.shortMvBase()).isEqualByComparingTo("-23500.00");
        assertThat(totals.grossBase()).isEqualByComparingTo("161500.00");
        assertThat(totals.netBase()).isEqualByComparingTo("114500.00");
    }

    @Test
    void stockCInUsdAtThePreviousFixing() {
        PositionSnapshot c = new PositionSnapshot("TSR-INEQ", "C", DAY1, "INR", d("2000"), d("1900000"),
                BigDecimal.ZERO, d("2000"), d("1000"), d("84.00"), List.of(), 0L, 0L);

        MtmRow row = Mtm.mark(c, d("1010"), 0L);

        assertThat(Mtm.display(row.dayPnlBase())).isEqualTo("238.10"); // INR 20,000 / 84.00
        assertThat(Mtm.display(row.mvBase())).isEqualTo("24047.62"); // ABOR (84.50) says 23,905.33
    }

    @Test
    void displayRoundsOnceHalfUpAsPlainText() {
        assertThat(Mtm.display(d("0.125"))).isEqualTo("0.13");
        assertThat(Mtm.display(d("1E+3"))).isEqualTo("1000.00");
    }
}
