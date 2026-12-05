package io.tessera.positions;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.List;

/**
 * One (book, security) after folding the SOD baseline and today's deltas (P04 step 10): what the
 * mark-to-market needs. todayTrades feed the trading effect.
 */
public record PositionSnapshot(
        String bookId,
        String securityId,
        LocalDate businessDate,
        String currency,
        BigDecimal qty,
        BigDecimal cost,
        BigDecimal realised,
        BigDecimal sodQty,
        BigDecimal prevCloseAdj,
        BigDecimal fxRatePrev,
        List<TradeLeg> todayTrades,
        long asOfEventMillis,
        long eventsApplied) {}
