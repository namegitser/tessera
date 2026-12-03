package io.tessera.tradegen.core;

import static io.tessera.tradegen.core.Fixture.PRICES;
import static io.tessera.tradegen.core.Fixture.config;
import static io.tessera.tradegen.core.TradeEvent.EventType.NEW;
import static io.tessera.tradegen.core.TradeEvent.EventType.SETTLE;
import static org.assertj.core.api.Assertions.assertThat;

import io.tessera.tradegen.core.TradeEvent.Side;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.LocalDate;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/** Spec for the generator core (P01 step 12, deep dive §7). Written before the code. */
class DayGeneratorTest {
    private static final long SEED = 20260316L;
    private static final LocalDate GOLDEN_DAY = LocalDate.of(2026, 3, 16);

    private final DayGenerator generator = new DayGenerator(config(SEED), PRICES);

    @Test
    void sameSeedSameEvents() {
        List<TradeEvent> first = new DayGenerator(config(SEED), PRICES).generate(GOLDEN_DAY);
        List<TradeEvent> second = new DayGenerator(config(SEED), PRICES).generate(GOLDEN_DAY);

        assertThat(first).isNotEmpty();
        assertThat(sha256(second)).isEqualTo(sha256(first));
        // ...and the seed matters: another master seed gives other trades.
        assertThat(sha256(new DayGenerator(config(1L), PRICES).generate(GOLDEN_DAY))).isNotEqualTo(sha256(first));
    }

    @Test
    void eventsAreSortedByEventTimeWithinEachBook() {
        for (String book : List.of("TSR-USLS", "TSR-INEQ")) {
            List<TradeEvent> events = generator.generate(GOLDEN_DAY).stream().filter(e -> e.bookId().equals(book)).toList();
            assertThat(events).isNotEmpty();
            assertThat(events).isSortedAccordingTo((a, b) -> a.eventTime().compareTo(b.eventTime()));
        }
    }

    @Test
    void settleDateRespectsCalendar() {
        // Friday 2026-03-20: both markets settle on Monday 2026-03-23 (weekend skipped).
        assertThat(settleDates(LocalDate.of(2026, 3, 20), "TSR-USLS")).containsExactly(LocalDate.of(2026, 3, 23));
        assertThat(settleDates(LocalDate.of(2026, 3, 20), "TSR-INEQ")).containsExactly(LocalDate.of(2026, 3, 23));
        // Thursday 2026-04-02: Good Friday is a NYSE holiday; the fixture's made-up XNSE calendar has none.
        assertThat(settleDates(LocalDate.of(2026, 4, 2), "TSR-USLS")).containsExactly(LocalDate.of(2026, 4, 6));
        assertThat(settleDates(LocalDate.of(2026, 4, 2), "TSR-INEQ")).containsExactly(LocalDate.of(2026, 4, 3));
        // No US trading on a US holiday.
        assertThat(generator.generate(Fixture.GOOD_FRIDAY))
                .noneMatch(e -> e.bookId().equals("TSR-USLS") && e.eventType() == NEW);
    }

    @Test
    void inrTradesSettleInInr() {
        assertThat(generator.generate(GOLDEN_DAY).stream().filter(e -> e.bookId().equals("TSR-INEQ")))
                .isNotEmpty()
                .allMatch(e -> e.tradeCurrency().equals("INR") && e.settleCurrency().equals("INR"));
    }

    @Test
    void tradesSettleOnTheirSettleDate() {
        LocalDate friday = LocalDate.of(2026, 3, 20);
        Set<String> boughtOrSold = generator.generate(friday).stream()
                .filter(e -> e.eventType() == NEW).map(TradeEvent::tradeId).collect(Collectors.toSet());
        Set<String> settledMonday = generator.generate(LocalDate.of(2026, 3, 23)).stream()
                .filter(e -> e.eventType() == SETTLE).map(TradeEvent::tradeId).collect(Collectors.toSet());
        Set<String> cancelled = generator.generate(friday).stream()
                .filter(e -> e.eventType() == TradeEvent.EventType.CANCEL).map(TradeEvent::tradeId).collect(Collectors.toSet());

        assertThat(boughtOrSold).isNotEmpty();
        assertThat(settledMonday).containsAll(boughtOrSold.stream().filter(t -> !cancelled.contains(t)).toList());
        assertThat(settledMonday).doesNotContainAnyElementsOf(cancelled); // a cancelled trade never settles
    }

    @Test
    void longOnlyBookNeverShorts() {
        for (LocalDate d = GOLDEN_DAY; d.isBefore(LocalDate.of(2026, 3, 28)); d = d.plusDays(1)) {
            assertThat(generator.generate(d))
                    .filteredOn(e -> e.bookId().equals("TSR-INEQ"))
                    .noneMatch(e -> e.side() == Side.SHORT_SELL || e.side() == Side.BUY_TO_COVER);
        }
    }

    @Test
    void faultStreamIndependent() {
        // Raising the late-trade rate must not change any event of a trade that is not late in
        // either run: faults draw from their own stream, a fixed number of draws per trade.
        GeneratorConfig.Faults low = new GeneratorConfig.Faults(new java.math.BigDecimal("0.10"), java.math.BigDecimal.ZERO, java.math.BigDecimal.ZERO);
        GeneratorConfig.Faults high = new GeneratorConfig.Faults(new java.math.BigDecimal("0.30"), java.math.BigDecimal.ZERO, java.math.BigDecimal.ZERO);
        DayGenerator a = new DayGenerator(config(SEED, low), PRICES);
        DayGenerator b = new DayGenerator(config(SEED, high), PRICES);
        int lateInA = 0;
        for (LocalDate d = GOLDEN_DAY; d.isBefore(LocalDate.of(2026, 3, 21)); d = d.plusDays(1)) {
            Set<String> lateA = lateTrades(a, d);
            Set<String> lateB = lateTrades(b, d);
            assertThat(lateB).containsAll(lateA); // same draw u: u < 0.10 implies u < 0.30
            lateInA += lateA.size();
            List<String> eventsA = a.generate(d).stream().filter(e -> !lateB.contains(e.tradeId())).map(TradeEvent::canonical).toList();
            List<String> eventsB = b.generate(d).stream().filter(e -> !lateB.contains(e.tradeId())).map(TradeEvent::canonical).toList();
            assertThat(eventsB).isEqualTo(eventsA);
        }
        assertThat(lateInA).as("the test must actually see late trades").isPositive();
    }

    private static Set<String> lateTrades(DayGenerator generator, LocalDate day) {
        return generator.faults(day).stream()
                .filter(f -> f.faultType() == FaultRecord.FaultType.LATE_TRADE)
                .map(FaultRecord::tradeId).collect(Collectors.toSet());
    }

    private List<LocalDate> settleDates(LocalDate tradeDate, String book) {
        return generator.generate(tradeDate).stream()
                .filter(e -> e.bookId().equals(book) && e.eventType() == NEW)
                .map(TradeEvent::settleDate).distinct().toList();
    }

    private static String sha256(List<TradeEvent> events) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            for (TradeEvent e : events) {
                digest.update((e.canonical() + "\n").getBytes(StandardCharsets.UTF_8));
            }
            return HexFormat.of().formatHex(digest.digest());
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException(ex);
        }
    }
}
