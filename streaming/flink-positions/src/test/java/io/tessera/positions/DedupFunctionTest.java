package io.tessera.positions;

import static org.assertj.core.api.Assertions.assertThat;

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;

/** Spec for DedupFunction (P04 step 5). */
class DedupFunctionTest {

    private KeyedOneInputStreamOperatorTestHarness<String, TradeEvent, TradeEvent> harness() throws Exception {
        var harness = new KeyedOneInputStreamOperatorTestHarness<>(
                new KeyedProcessOperator<>(new DedupFunction()), TradeEvent::eventId, Types.STRING);
        harness.open();
        return harness;
    }

    @Test
    void sameEventTwiceEmitsOnceAndTheSecondGoesToTheSideOutput() throws Exception {
        var harness = harness();
        TradeEvent event = Events.trade("e-1", Events.STOCK_A);

        harness.processElement(event, 1L);
        harness.processElement(event, 2L);

        assertThat(harness.extractOutputValues()).containsExactly(event);
        assertThat(harness.getSideOutput(DedupFunction.DUPLICATES)).hasSize(1);
    }

    @Test
    void differentEventsBothPass() throws Exception {
        var harness = harness();

        harness.processElement(Events.trade("e-1", Events.STOCK_A), 1L);
        harness.processElement(Events.trade("e-2", Events.STOCK_A), 2L);

        assertThat(harness.extractOutputValues()).hasSize(2);
    }

    @Test
    void afterTheTtlTheSameIdIsEmittedAgain() throws Exception {
        var harness = harness();
        TradeEvent event = Events.trade("e-1", Events.STOCK_A);
        harness.setStateTtlProcessingTime(0L);
        harness.processElement(event, 1L);

        harness.setStateTtlProcessingTime(DedupFunction.TTL.toMillis() + 1); // 24 h + 1 ms later
        harness.processElement(event, 2L);

        assertThat(harness.extractOutputValues()).hasSize(2);
        assertThat(harness.getSideOutput(DedupFunction.DUPLICATES)).isNull();
    }
}
