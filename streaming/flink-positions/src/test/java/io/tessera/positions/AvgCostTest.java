package io.tessera.positions;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.util.List;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;
import net.jqwik.api.constraints.Size;
import org.junit.jupiter.api.Test;

/** Spec for AvgCost (P04 step 7): Domain Doc 7.2, 7.3, a sign flip, and a jqwik property. */
class AvgCostTest {
    private static BigDecimal d(String v) {
        return new BigDecimal(v);
    }

    @Test
    void domain72AverageElevenRealisedSixHundred() {
        AvgCost.Pos p = AvgCost.apply(AvgCost.Pos.flat(), d("100"), d("10"));
        p = AvgCost.apply(p, d("100"), d("12"));
        assertThat(p.average()).isEqualByComparingTo("11");

        p = AvgCost.apply(p, d("-150"), d("15"));

        assertThat(p.realised()).isEqualByComparingTo("600");
        assertThat(p.qty()).isEqualByComparingTo("50");
        assertThat(p.average()).isEqualByComparingTo("11");
    }

    @Test
    void domain73ShortCoverRealisesEightHundred() {
        AvgCost.Pos shortPos = new AvgCost.Pos(d("-500"), d("-25000"), BigDecimal.ZERO);

        AvgCost.Pos p = AvgCost.apply(shortPos, d("200"), d("46"));

        assertThat(p.realised()).isEqualByComparingTo("800");
        assertThat(p.qty()).isEqualByComparingTo("-300");
        assertThat(p.average()).isEqualByComparingTo("50");
    }

    @Test
    void signFlipOpensTheRestAtTheTradePrice() {
        AvgCost.Pos longPos = AvgCost.apply(AvgCost.Pos.flat(), d("100"), d("10"));

        AvgCost.Pos p = AvgCost.apply(longPos, d("-150"), d("12"));

        assertThat(p.qty()).isEqualByComparingTo("-50");
        assertThat(p.average()).isEqualByComparingTo("12");
        assertThat(p.realised()).isEqualByComparingTo("200"); // 100 x (12 - 10)
    }

    @Property
    void quantityIsTheSumOfSignedQuantities(
            @ForAll @Size(min = 1, max = 20) List<@IntRange(min = -500, max = 500) Integer> quantities,
            @ForAll @IntRange(min = 1, max = 1000) int price) {
        AvgCost.Pos p = AvgCost.Pos.flat();
        long sum = 0;
        for (int q : quantities) {
            p = AvgCost.apply(p, BigDecimal.valueOf(q), BigDecimal.valueOf(price));
            sum += q;
        }
        assertThat(p.qty()).isEqualByComparingTo(BigDecimal.valueOf(sum));
    }
}
