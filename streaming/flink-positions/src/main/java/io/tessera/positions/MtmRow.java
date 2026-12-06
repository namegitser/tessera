package io.tessera.positions;

import java.math.BigDecimal;

/** A marked position (P04 step 11). Local amounts in the security's currency; base = USD. */
public record MtmRow(
        java.time.LocalDate businessDate,
        String bookId,
        String securityId,
        String currency,
        BigDecimal qty,
        BigDecimal avgCost,
        BigDecimal lastPrice,
        long lastTickMillis,
        BigDecimal mvLocal,
        BigDecimal unrealisedLocal,
        BigDecimal dayPnlLocal,
        BigDecimal realisedLocal,
        BigDecimal fxRateUsed,
        BigDecimal mvBase,
        BigDecimal unrealisedBase,
        BigDecimal dayPnlBase,
        long asOfEventMillis,
        long eventsApplied) {}
