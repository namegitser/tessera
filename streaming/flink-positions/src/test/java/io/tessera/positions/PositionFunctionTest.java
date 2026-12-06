package io.tessera.positions;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.List;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.operators.co.KeyedCoProcessOperator;
import org.apache.flink.streaming.util.KeyedTwoInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;

/** Spec for PositionFunction (P04 step 10): SOD and deltas in any order; pre-SOD deltas set aside. */
class PositionFunctionTest {
    private static final LocalDate DAY0 = LocalDate.of(2026, 3, 13);
    private static final LocalDate DAY1 = LocalDate.of(2026, 3, 16);

    private static PositionDelta buy200(LocalDate tradeDate) {
        return new PositionDelta("TSR-USLS", "A", new BigDecimal("200"), new BigDecimal("112.00"), tradeDate,
                10L, "TR-0100", 1, "USD");
    }

    private static SodPosition sod() { // Stock A: 1,000 @ 100.00, prev close 110.00
        return new SodPosition(DAY1, "TSR-USLS", "A", new BigDecimal("1000"), new BigDecimal("100.00"),
                new BigDecimal("110.00"), BigDecimal.ONE, "USD");
    }

    private static KeyedTwoInputStreamOperatorTestHarness<String, PositionDelta, SodPosition, PositionSnapshot>
            harness() throws Exception {
        var harness = new KeyedTwoInputStreamOperatorTestHarness<>(
                new KeyedCoProcessOperator<>(new PositionFunction()), PositionDelta::key, SodPosition::key,
                Types.STRING);
        harness.open();
        return harness;
    }

    private static PositionSnapshot last(List<PositionSnapshot> out) {
        return out.get(out.size() - 1);
    }

    @Test
    void deltaBeforeOrAfterTheSodRowGivesTheSamePosition() throws Exception {
        var before = harness();
        before.processElement1(buy200(DAY1), 1L);
        before.processElement2(sod(), 2L);
        var after = harness();
        after.processElement2(sod(), 1L);
        after.processElement1(buy200(DAY1), 2L);

        for (PositionSnapshot p : List.of(last(before.extractOutputValues()), last(after.extractOutputValues()))) {
            assertThat(p.qty()).isEqualByComparingTo("1200");
            assertThat(p.cost().divide(p.qty(), AvgCost.MC)).isEqualByComparingTo("102.00");
        }
    }

    @Test
    void aDeltaDatedBeforeTheSodGoesToThePreSodOutput() throws Exception {
        var harness = harness();
        harness.processElement2(sod(), 1L);

        harness.processElement1(buy200(DAY0), 2L); // a late trade for yesterday: the ABOR's business

        assertThat(harness.getSideOutput(PositionFunction.PRE_SOD)).hasSize(1);
        assertThat(last(harness.extractOutputValues()).qty()).isEqualByComparingTo("1000");
    }

    @Test
    void aNewerSodDropsDeltasTheAborAlreadyHas() throws Exception {
        var harness = harness();
        harness.processElement1(buy200(DAY0), 1L); // cold start: no SOD yet, yesterday's trade folded

        harness.processElement2(sod(), 2L); // today's SOD already includes it

        assertThat(last(harness.extractOutputValues()).qty()).isEqualByComparingTo("1000");
    }

    @Test
    void aCorrectedSodForTheSameDateReplacesTheBaseline() throws Exception {
        var harness = harness();
        harness.processElement2(new SodPosition(DAY1, "TSR-USLS", "A", new BigDecimal("1000"),
                new BigDecimal("100.00"), new BigDecimal("110.00"), BigDecimal.ONE, "USD"), 1L);

        harness.processElement2(new SodPosition(DAY1, "TSR-USLS", "A", new BigDecimal("1000"),
                new BigDecimal("100.00"), new BigDecimal("110.00"), new BigDecimal("84.00"), "USD"), 2L);

        assertThat(last(harness.extractOutputValues()).fxRatePrev()).isEqualByComparingTo("84.00");
    }
}
