package io.tessera.positions;

import java.math.BigDecimal;
import java.time.LocalDate;

/**
 * A signed change to one (book, security) caused by one trade version (P04 step 8). A reversal
 * undoes a previously applied version: same price, opposite quantity. Each delta carries its own
 * key, so an AMEND that moves a trade to another book reverses the old key and adds to the new one.
 */
public record PositionDelta(
        String bookId,
        String securityId,
        BigDecimal quantity,
        BigDecimal price,
        LocalDate tradeDate,
        long eventTimeMillis,
        String tradeId,
        int version,
        String currency) {

    public String key() {
        return bookId + "|" + securityId;
    }

    static PositionDelta of(EnrichedTrade t) {
        TradeEvent e = t.trade();
        BigDecimal signed = switch (e.side()) {
            case "BUY", "BUY_TO_COVER" -> e.quantity();
            default -> e.quantity().negate(); // SELL, SHORT_SELL
        };
        return new PositionDelta(e.bookId(), e.securityId(), signed, e.price(), e.tradeDate(),
                e.eventTimeMillis(), e.tradeId(), e.version(), t.currency());
    }

    PositionDelta reversed() {
        return new PositionDelta(bookId, securityId, quantity.negate(), price, tradeDate, eventTimeMillis,
                tradeId, version, currency);
    }
}
