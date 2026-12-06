package io.tessera.positions;

import java.math.BigDecimal;
import java.time.LocalDate;

/** The start-of-day baseline of one (book, security), rebased from the ABOR (P04 deep dive §8). */
public record SodPosition(
        LocalDate businessDate,
        String bookId,
        String securityId,
        BigDecimal sodQuantity,
        BigDecimal sodAvgCost,
        BigDecimal prevCloseAdj,
        BigDecimal fxRatePrev,
        String currency) {

    public String key() {
        return bookId + "|" + securityId;
    }
}
