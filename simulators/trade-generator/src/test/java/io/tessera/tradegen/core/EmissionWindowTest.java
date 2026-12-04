package io.tessera.tradegen.core;

import static io.tessera.tradegen.core.Fixture.PRICES;
import static io.tessera.tradegen.core.Fixture.config;
import static io.tessera.tradegen.core.TradeEvent.EventType.NEW;
import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/** Spec for emission windows (P01 step 17; deep dive §7 "Emission"). Written first. */
class EmissionWindowTest {
    private static final LocalDate FRIDAY = LocalDate.of(2026, 3, 20);
    private static final LocalDate MONDAY = LocalDate.of(2026, 3, 23);

    @Test
    void aLateTradeIsEmittedWithTheNextBusinessDay() {
        GeneratorConfig cfg = config(7L, new GeneratorConfig.Faults(BigDecimal.ONE, BigDecimal.ZERO, BigDecimal.ZERO));
        DayGenerator generator = new DayGenerator(cfg, PRICES);
        Set<String> late = generator.faults(FRIDAY).stream().map(FaultRecord::tradeId).collect(Collectors.toSet());
        assertThat(late).isNotEmpty();

        assertThat(EmissionWindow.select(cfg, generator, FRIDAY))
                .noneMatch(e -> e.eventType() == NEW && late.contains(e.tradeId()));
        assertThat(EmissionWindow.select(cfg, generator, MONDAY).stream()
                        .filter(e -> e.eventType() == NEW).map(TradeEvent::tradeId).collect(Collectors.toSet()))
                .containsAll(late);
    }

    @Test
    void everyEventIsEmittedInExactlyOneWindow() {
        GeneratorConfig.Faults some = new GeneratorConfig.Faults(new BigDecimal("0.2"), new BigDecimal("0.2"), new BigDecimal("0.2"));
        GeneratorConfig cfg = config(7L, some);
        DayGenerator generator = new DayGenerator(cfg, PRICES);
        List<String> generated = new ArrayList<>();
        List<String> emitted = new ArrayList<>();
        // Generate Mon 16 .. Fri 20; emit Mon 16 .. Mon 23, so every event generated that week has
        // had its window (Friday's late trades and allocations go out on Monday).
        for (LocalDate d = LocalDate.of(2026, 3, 16); !d.isAfter(FRIDAY); d = d.plusDays(1)) {
            generator.generate(d).forEach(e -> generated.add(e.canonical()));
        }
        for (LocalDate d = LocalDate.of(2026, 3, 16); !d.isAfter(MONDAY); d = d.plusDays(1)) {
            EmissionWindow.select(cfg, generator, d).stream()
                    .filter(e -> !e.tradeDate().isAfter(FRIDAY) && !(e.eventType() == TradeEvent.EventType.SETTLE))
                    .forEach(e -> emitted.add(e.canonical()));
        }
        List<String> generatedNoSettle = generated.stream().filter(c -> !c.contains("|SETTLE|")).toList();
        // Same multiset: nothing lost, nothing sent twice (a duplicate fault is two copies in both).
        assertThat(emitted).containsExactlyInAnyOrderElementsOf(generatedNoSettle);
    }
}
