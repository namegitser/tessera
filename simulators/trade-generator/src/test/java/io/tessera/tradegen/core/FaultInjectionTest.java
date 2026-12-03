package io.tessera.tradegen.core;

import static io.tessera.tradegen.core.Fixture.PRICES;
import static io.tessera.tradegen.core.Fixture.config;
import static io.tessera.tradegen.core.TradeEvent.EventType.ALLOCATE;
import static io.tessera.tradegen.core.TradeEvent.EventType.AMEND;
import static io.tessera.tradegen.core.TradeEvent.EventType.CANCEL;
import static io.tessera.tradegen.core.TradeEvent.EventType.NEW;
import static io.tessera.tradegen.core.TradeEvent.EventType.SETTLE;
import static org.assertj.core.api.Assertions.assertThat;

import io.tessera.tradegen.core.FaultRecord.FaultType;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/** Spec for fault injection (P01 step 16; deep dive §7 "Fault injection"). Written first. */
class FaultInjectionTest {
    private static final LocalDate FRIDAY = LocalDate.of(2026, 3, 20);
    private static final BigDecimal ALL = BigDecimal.ONE;
    private static final BigDecimal NONE = BigDecimal.ZERO;

    @Test
    void aLateTradeArrivesNextBusinessMorningWithItsTradeDateUnchanged() {
        DayGenerator generator = new DayGenerator(config(7L, new GeneratorConfig.Faults(ALL, NONE, NONE)), PRICES);
        List<TradeEvent> events = generator.generate(FRIDAY);
        Set<String> cancelled = tradeIds(events, CANCEL);
        List<TradeEvent> news = events.stream().filter(e -> e.eventType() == NEW && !cancelled.contains(e.tradeId())).toList();

        assertThat(news).isNotEmpty().allSatisfy(e -> {
            ZoneId zone = e.bookId().equals("TSR-USLS") ? ZoneId.of("America/New_York") : ZoneId.of("Asia/Kolkata");
            var local = e.eventTime().atZone(zone);
            assertThat(e.tradeDate()).isEqualTo(FRIDAY); // valid time unchanged
            assertThat(local.toLocalDate()).isEqualTo(LocalDate.of(2026, 3, 23)); // next business day (Monday)
            assertThat(local.toLocalTime()).isBetween(LocalTime.of(8, 30), LocalTime.of(9, 0));
        });
        // The allocation cannot come before the trade it allocates.
        Map<String, TradeEvent> newById = news.stream().collect(Collectors.toMap(TradeEvent::tradeId, Function.identity()));
        assertThat(events).filteredOn(e -> e.eventType() == ALLOCATE && newById.containsKey(e.tradeId()))
                .allSatisfy(a -> assertThat(a.eventTime()).isAfter(newById.get(a.tradeId()).eventTime()));
        assertThat(generator.faults(FRIDAY)).hasSize(news.size()).allMatch(f -> f.faultType() == FaultType.LATE_TRADE);
    }

    @Test
    void anAmendmentIsANewVersionAndLaterEventsCarryIt() {
        DayGenerator generator = new DayGenerator(config(7L, new GeneratorConfig.Faults(NONE, ALL, NONE)), PRICES);
        List<TradeEvent> friday = generator.generate(FRIDAY);
        List<TradeEvent> amends = friday.stream().filter(e -> e.eventType() == AMEND).toList();

        assertThat(amends).isNotEmpty().allSatisfy(a -> {
            TradeEvent original = friday.stream().filter(e -> e.eventType() == NEW && e.tradeId().equals(a.tradeId())).findFirst().orElseThrow();
            assertThat(a.version()).isEqualTo(2);
            assertThat(a.eventTime()).isAfter(original.eventTime());
            boolean quantityChanged = a.quantity().compareTo(original.quantity()) != 0;
            boolean priceChanged = a.price().compareTo(original.price()) != 0;
            assertThat(quantityChanged ^ priceChanged).as("exactly one field changes").isTrue();
            assertThat(a.quantity().signum()).isPositive();
        });
        // ALLOCATE (same day) and SETTLE (next business day) carry the amended version and values.
        Map<String, TradeEvent> amended = amends.stream().collect(Collectors.toMap(TradeEvent::tradeId, Function.identity()));
        List<TradeEvent> later = new java.util.ArrayList<>(friday);
        later.addAll(generator.generate(LocalDate.of(2026, 3, 23)));
        assertThat(later).filteredOn(e -> (e.eventType() == ALLOCATE || e.eventType() == SETTLE) && amended.containsKey(e.tradeId()))
                .isNotEmpty()
                .allSatisfy(e -> {
                    assertThat(e.version()).isEqualTo(2);
                    assertThat(e.quantity()).isEqualByComparingTo(amended.get(e.tradeId()).quantity());
                    assertThat(e.price()).isEqualByComparingTo(amended.get(e.tradeId()).price());
                });
        assertThat(generator.faults(FRIDAY)).hasSize(amends.size()).allMatch(f -> f.faultType() == FaultType.AMENDED_TRADE);
    }

    @Test
    void aDuplicateIsTheIdenticalEventTwice() {
        DayGenerator generator = new DayGenerator(config(7L, new GeneratorConfig.Faults(NONE, NONE, ALL)), PRICES);
        List<TradeEvent> events = generator.generate(FRIDAY);
        Set<String> cancelled = tradeIds(events, CANCEL); // a cancelled trade gets no faults
        List<TradeEvent> news = events.stream().filter(e -> e.eventType() == NEW && !cancelled.contains(e.tradeId())).toList();

        Map<java.util.UUID, Long> copies = news.stream().collect(Collectors.groupingBy(TradeEvent::eventId, Collectors.counting()));
        assertThat(copies.values()).isNotEmpty().allMatch(n -> n == 2);
        assertThat(generator.faults(FRIDAY)).hasSize(copies.size()).allMatch(f -> f.faultType() == FaultType.DUPLICATE_EVENT);
    }

    @Test
    void faultIdsAreDeterministic() {
        GeneratorConfig.Faults defaults = new GeneratorConfig.Faults(new BigDecimal("0.3"), new BigDecimal("0.3"), new BigDecimal("0.3"));
        List<FaultRecord> first = new DayGenerator(config(7L, defaults), PRICES).faults(FRIDAY);
        List<FaultRecord> second = new DayGenerator(config(7L, defaults), PRICES).faults(FRIDAY);
        assertThat(first).isNotEmpty();
        assertThat(second).isEqualTo(first);
        assertThat(first).extracting(FaultRecord::faultId).doesNotHaveDuplicates();
    }

    private static Set<String> tradeIds(List<TradeEvent> events, TradeEvent.EventType type) {
        return events.stream().filter(e -> e.eventType() == type).map(TradeEvent::tradeId).collect(Collectors.toSet());
    }
}
