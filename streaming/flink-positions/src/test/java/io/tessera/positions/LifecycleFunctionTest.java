package io.tessera.positions;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;

/** Spec for LifecycleFunction (P04 step 8): the T-77 table in every arrival order. */
class LifecycleFunctionTest {

    static EnrichedTrade event(String eventId, String type, int version, String qty, String book) {
        TradeEvent t = new TradeEvent(eventId, "T-77", type, version, "TSR", book, Events.STOCK_A, "BUY",
                new BigDecimal(qty), new BigDecimal("112.00"), BigDecimal.ZERO, BigDecimal.ZERO, "USD",
                LocalDate.of(2026, 3, 16), 0L, null);
        return new EnrichedTrade(t, "USD", "XNAS", "Equity", 1);
    }

    private static List<PositionDelta> run(List<EnrichedTrade> events) throws Exception {
        var harness = new KeyedOneInputStreamOperatorTestHarness<>(
                new KeyedProcessOperator<>(new LifecycleFunction()), (EnrichedTrade e) -> e.trade().tradeId(),
                Types.STRING);
        harness.open();
        long ts = 0;
        for (EnrichedTrade e : events) {
            harness.processElement(e, ts++);
        }
        return harness.extractOutputValues();
    }

    private static BigDecimal net(List<PositionDelta> deltas, String book) {
        return deltas.stream().filter(d -> d.bookId().equals(book)).map(PositionDelta::quantity)
                .reduce(BigDecimal.ZERO, BigDecimal::add);
    }

    @Test
    void theT77TableNetsToZeroInEveryArrivalOrder() throws Exception {
        List<EnrichedTrade> t77 = List.of(
                event("e-amend", "AMEND", 2, "150", "TSR-USLS"),
                event("e-new", "NEW", 1, "200", "TSR-USLS"),
                event("e-amend-dup", "AMEND", 2, "150", "TSR-USLS"), // same version, new event_id
                event("e-cancel", "CANCEL", 3, "150", "TSR-USLS"));
        int orders = 0;
        for (List<EnrichedTrade> order : permutations(t77)) {
            assertThat(net(run(order), "TSR-USLS")).as("order %s", order).isEqualByComparingTo("0");
            orders++;
        }
        assertThat(orders).isEqualTo(24);
    }

    @Test
    void newThenAmendWithABookChangeMovesTheQuantity() throws Exception {
        List<PositionDelta> deltas = run(List.of(
                event("e-new", "NEW", 1, "200", "TSR-USLS"),
                event("e-amend", "AMEND", 2, "200", "TSR-INEQ")));

        assertThat(net(deltas, "TSR-USLS")).isEqualByComparingTo("0"); // reversed on the old key
        assertThat(net(deltas, "TSR-INEQ")).isEqualByComparingTo("200"); // applied on the new key
    }

    @Test
    void allocateAndSettleChangeNothing() throws Exception {
        List<PositionDelta> deltas = run(List.of(
                event("e-new", "NEW", 1, "200", "TSR-USLS"),
                event("e-alloc", "ALLOCATE", 1, "200", "TSR-USLS"),
                event("e-settle", "SETTLE", 1, "200", "TSR-USLS")));

        assertThat(deltas).hasSize(1);
    }

    static <T> List<List<T>> permutations(List<T> items) {
        if (items.isEmpty()) {
            return List.of(List.of());
        }
        List<List<T>> out = new ArrayList<>();
        for (int i = 0; i < items.size(); i++) {
            List<T> rest = new ArrayList<>(items);
            T head = rest.remove(i);
            for (List<T> tail : permutations(rest)) {
                List<T> order = new ArrayList<>();
                order.add(head);
                order.addAll(tail);
                out.add(order);
            }
        }
        return out;
    }
}
