package io.tessera.positions;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Spec for the Redis key design (P04): pos:{book}, pnl:{book}, tick:<security>; display rounding once. */
class RedisWritesTest {
    private static BigDecimal d(String v) {
        return new BigDecimal(v);
    }

    private static MtmRow stockAAtTheClose() {
        PositionSnapshot a = new PositionSnapshot("TSR-USLS", "A", LocalDate.of(2026, 3, 16), "USD", d("1200"),
                d("122400"), BigDecimal.ZERO, d("1000"), d("110.00"), BigDecimal.ONE,
                List.of(new TradeLeg(d("200"), d("112.00"))), 5L, 1L);
        return Mtm.mark(a, d("115.00"), 9L);
    }

    @Test
    void positionGoesToTheBookHashKeyedBySecurity() {
        RedisWrite w = RedisWrites.position(stockAAtTheClose());

        assertThat(w.key()).isEqualTo("pos:{TSR-USLS}");
        assertThat(w.fields().get("A"))
                .contains("\"day_pnl_local\":\"5600.00\"")
                .contains("\"mv_local\":\"138000.00\"")
                .contains("\"cost_basis\":\"AVG_COST\"");
    }

    @Test
    void bookTotalsGoToThePnlHash() {
        RedisWrite w = RedisWrites.book(Mtm.totals("TSR-USLS", List.of(stockAAtTheClose())));

        assertThat(w.key()).isEqualTo("pnl:{TSR-USLS}");
        assertThat(w.fields()).containsEntry("day_pnl_base", "5600.00").containsEntry("gross_base", "138000.00");
    }

    @Test
    void tickGoesToItsOwnHash() {
        RedisWrite w = RedisWrites.tick(new Tick("A", 1L, d("115.0000000000"), "USD", 4680L, true));

        assertThat(w.key()).isEqualTo("tick:A");
        assertThat(w.fields()).containsEntry("price", "115").containsEntry("seq", "4680");
    }
}
