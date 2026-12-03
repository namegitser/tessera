package io.tessera.tradegen.core;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneId;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * A small, made-up fund for the generator specs: 3 US and 2 Indian securities whose closes drift
 * linearly (+2 %, -2 %, 0 % of the base per calendar day), so weights move past the 50 bp
 * rebalance band and orders really happen. Prices are exact decimals; no floats anywhere.
 */
final class Fixture {
    static final LocalDate SEED_DATE = LocalDate.of(2026, 3, 13); // Friday
    static final LocalDate GOOD_FRIDAY = LocalDate.of(2026, 4, 3); // NYSE closed (and, in reality, NSE too)

    static final UUID US_UP = UUID.fromString("00000000-0000-5000-8000-0000000000a1");
    static final UUID US_DOWN = UUID.fromString("00000000-0000-5000-8000-0000000000a2");
    static final UUID US_FLAT = UUID.fromString("00000000-0000-5000-8000-0000000000a3");
    static final UUID IN_UP = UUID.fromString("00000000-0000-5000-8000-0000000000b1");
    static final UUID IN_DOWN = UUID.fromString("00000000-0000-5000-8000-0000000000b2");

    private static final Map<UUID, BigDecimal> BASE = Map.of(
            US_UP, new BigDecimal("100.00"),
            US_DOWN, new BigDecimal("50.00"),
            US_FLAT, new BigDecimal("200.00"),
            IN_UP, new BigDecimal("2450.35"),
            IN_DOWN, new BigDecimal("1200.40"));
    private static final Map<UUID, BigDecimal> DRIFT_PER_DAY = Map.of(
            US_UP, new BigDecimal("0.02"),
            US_DOWN, new BigDecimal("-0.02"),
            US_FLAT, BigDecimal.ZERO,
            IN_UP, new BigDecimal("0.02"),
            IN_DOWN, new BigDecimal("-0.02"));
    private static final BigDecimal US_TICK = new BigDecimal("0.01");
    private static final BigDecimal IN_TICK = new BigDecimal("0.05");

    static final TradingCalendar XNYS = new TradingCalendar("XNYS", Set.of(GOOD_FRIDAY));
    /** Made up for the specs: no holidays, so a US-only holiday is visible. Real lists: data/reference. */
    static final TradingCalendar XNSE = new TradingCalendar("XNSE", Set.of());

    /** close(d) = base * (1 + drift * days since the seed date), on the tick grid; flat intraday. */
    static final Prices PRICES = new Prices() {
        @Override
        public BigDecimal close(UUID id, LocalDate date) {
            BigDecimal days = BigDecimal.valueOf(ChronoUnit.DAYS.between(SEED_DATE, date));
            BigDecimal raw = BASE.get(id).multiply(BigDecimal.ONE.add(DRIFT_PER_DAY.get(id).multiply(days)));
            BigDecimal tick = id.equals(IN_UP) || id.equals(IN_DOWN) ? IN_TICK : US_TICK;
            return raw.divide(tick, 0, RoundingMode.HALF_EVEN).multiply(tick);
        }

        @Override
        public BigDecimal at(UUID id, LocalDate date, LocalTime time) {
            return close(id, date);
        }
    };

    static GeneratorConfig config(long masterSeed) {
        return config(masterSeed, GeneratorConfig.Faults.NONE);
    }

    static GeneratorConfig config(long masterSeed, GeneratorConfig.Faults faults) {
        Book usls = new Book("TSR-USLS", "USD", XNYS, ZoneId.of("America/New_York"),
                LocalTime.of(9, 30), LocalTime.of(16, 0), LocalTime.of(16, 30), new BigDecimal("3000000"), true,
                List.of("BRK-GS", "BRK-MS"),
                List.of(new Holding(US_UP, new BigDecimal("10000"), BigDecimal.ONE, US_TICK),
                        new Holding(US_DOWN, new BigDecimal("-20000"), BigDecimal.ONE, US_TICK),
                        new Holding(US_FLAT, new BigDecimal("5000"), BigDecimal.ONE, US_TICK)));
        Book ineq = new Book("TSR-INEQ", "INR", XNSE, ZoneId.of("Asia/Kolkata"),
                LocalTime.of(9, 15), LocalTime.of(15, 30), LocalTime.of(16, 0), new BigDecimal("2000000"), false,
                List.of("BRK-KOTAK"),
                List.of(new Holding(IN_UP, new BigDecimal("400"), BigDecimal.ONE, IN_TICK),
                        new Holding(IN_DOWN, new BigDecimal("800"), BigDecimal.ONE, IN_TICK)));
        return new GeneratorConfig(masterSeed, "TSR-MASTER", SEED_DATE, List.of(usls, ineq),
                new GeneratorConfig.Strategy(50, 20, new BigDecimal("0.02")),
                new GeneratorConfig.Execution(1, 5, 3),
                Map.of("USD", new BigDecimal("20.00"), "INR", new BigDecimal("20.00")),
                Map.of("USD", BigDecimal.ZERO, "INR", new BigDecimal("0.001")),
                new BigDecimal("0.005"),
                faults);
    }

    private Fixture() {}
}
