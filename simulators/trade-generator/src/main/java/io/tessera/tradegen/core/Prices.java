package io.tessera.tradegen.core;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.Optional;
import java.util.UUID;

/**
 * Where the generator reads prices: the tick path (intraday) and the real daily close.
 * In production it is backed by the path files the Python bridge writes; tests use a fixture.
 */
public interface Prices {
    /** Tick-path price at a session time (market-local), on the tick grid. */
    BigDecimal at(UUID securityId, LocalDate date, LocalTime time);

    /** Official close of the day (the last point of that day's path). */
    BigDecimal close(UUID securityId, LocalDate date);

    /**
     * The close if the security traded that day, empty otherwise, e.g. before a new listing's
     * first trading day. Only for optional signals (momentum); a missing close on a day the
     * generator trades is an error and goes through {@link #close}.
     */
    default Optional<BigDecimal> closeIfPresent(UUID securityId, LocalDate date) {
        return Optional.of(close(securityId, date));
    }
}
