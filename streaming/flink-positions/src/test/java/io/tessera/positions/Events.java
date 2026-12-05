package io.tessera.positions;

import java.math.BigDecimal;
import java.time.LocalDate;

/** Test events: a NEW BUY of Stock A in TSR-USLS on 2026-03-16 unless overridden. */
final class Events {
    static final String STOCK_A = "00000000-0000-5000-8000-00000000000a";

    private Events() {}

    static TradeEvent trade(String eventId, String securityId) {
        return new TradeEvent(eventId, "TR-" + eventId, "NEW", 1, "TSR", "TSR-USLS", securityId, "BUY",
                new BigDecimal("200"), new BigDecimal("112.00"), new BigDecimal("20.00"), BigDecimal.ZERO,
                "USD", LocalDate.of(2026, 3, 16), 0L, null);
    }

    static SecurityRef security(String securityId, int version) {
        return new SecurityRef(securityId, version, "ACTIVE", "USD", "XNAS", "Equity",
                BigDecimal.ONE, new BigDecimal("0.01"));
    }
}
