package io.tessera.tradegen.core;

import static org.assertj.core.api.Assertions.assertThat;

import io.tessera.tradegen.core.Sides.Leg;
import io.tessera.tradegen.core.TradeEvent.Side;
import java.math.BigDecimal;
import org.junit.jupiter.api.Test;

/** Spec from the P01 test table (`SideLogicTest`). */
class SideLogicTest {
    private static BigDecimal q(int n) {
        return BigDecimal.valueOf(n);
    }

    @Test
    void sellingMoreThanTheLongSplitsIntoSellAndShortSell() {
        assertThat(Sides.legs(false, q(300), q(100), true))
                .containsExactly(new Leg(Side.SELL, q(100)), new Leg(Side.SHORT_SELL, q(200)));
    }

    @Test
    void aLongOnlyBookIsCappedAtThePosition() {
        assertThat(Sides.legs(false, q(300), q(100), false)).containsExactly(new Leg(Side.SELL, q(100)));
    }

    @Test
    void buyingAgainstAShortCoversFirst() {
        assertThat(Sides.legs(true, q(300), q(-100), true))
                .containsExactly(new Leg(Side.BUY_TO_COVER, q(100)), new Leg(Side.BUY, q(200)));
    }

    @Test
    void plainBuysAndShortSales() {
        assertThat(Sides.legs(true, q(50), q(0), true)).containsExactly(new Leg(Side.BUY, q(50)));
        assertThat(Sides.legs(false, q(50), q(-10), true)).containsExactly(new Leg(Side.SHORT_SELL, q(50)));
        assertThat(Sides.legs(false, q(50), q(0), false)).isEmpty(); // nothing to sell, may not short
    }
}
