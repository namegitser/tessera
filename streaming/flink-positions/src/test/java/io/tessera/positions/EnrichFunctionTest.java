package io.tessera.positions;

import static org.assertj.core.api.Assertions.assertThat;

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.util.KeyedBroadcastOperatorTestHarness;
import org.apache.flink.streaming.util.ProcessFunctionTestHarnesses;
import org.junit.jupiter.api.Test;

/** Spec for EnrichFunction (P04 step 6). */
class EnrichFunctionTest {
    private static final String UNKNOWN = "00000000-0000-5000-8000-0000000000ff";

    private KeyedBroadcastOperatorTestHarness<String, TradeEvent, SecurityRef, EnrichedTrade> harness()
            throws Exception {
        return ProcessFunctionTestHarnesses.forKeyedBroadcastProcessFunction(
                new EnrichFunction(), TradeEvent::securityId, Types.STRING, EnrichFunction.SECURITIES);
    }

    @Test
    void aKnownSecurityEnrichesAtOnce() throws Exception {
        var harness = harness();
        harness.processBroadcastElement(Events.security(Events.STOCK_A, 1), 1L);

        harness.processElement(Events.trade("e-1", Events.STOCK_A), 2L);

        assertThat(harness.extractOutputValues()).singleElement()
                .satisfies(e -> assertThat(e.currency()).isEqualTo("USD"))
                .satisfies(e -> assertThat(e.primaryMic()).isEqualTo("XNAS"));
    }

    @Test
    void anUnknownSecurityIsParkedThenReleasedWhenItsReferenceArrives() throws Exception {
        var harness = harness();
        harness.processElement(Events.trade("e-1", UNKNOWN), 1L);
        assertThat(harness.extractOutputValues()).isEmpty();

        harness.processBroadcastElement(Events.security(UNKNOWN, 1), 2L);

        assertThat(harness.extractOutputValues()).singleElement()
                .satisfies(e -> assertThat(e.trade().eventId()).isEqualTo("e-1"));
    }

    @Test
    void afterTenMinutesAnUnknownTradeGoesToTheDeadLetterOutput() throws Exception {
        var harness = harness();
        harness.setProcessingTime(0L);
        harness.processElement(Events.trade("e-1", UNKNOWN), 1L);

        harness.setProcessingTime(EnrichFunction.PARK_MILLIS);

        assertThat(harness.extractOutputValues()).isEmpty();
        assertThat(harness.getSideOutput(EnrichFunction.UNENRICHED)).hasSize(1);
    }

    @Test
    void aLowerSecurityVersionNeverOverwritesAHigherOne() throws Exception {
        var harness = harness();
        harness.processBroadcastElement(new SecurityRef(Events.STOCK_A, 2, "ACTIVE", "USD", "XNYS",
                "Equity", null, null), 1L);
        harness.processBroadcastElement(Events.security(Events.STOCK_A, 1), 2L); // stale replay

        harness.processElement(Events.trade("e-1", Events.STOCK_A), 3L);

        assertThat(harness.extractOutputValues()).singleElement()
                .satisfies(e -> assertThat(e.primaryMic()).isEqualTo("XNYS"));
    }
}
