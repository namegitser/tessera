package io.tessera.tradegen.core;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.UUID;

/**
 * One OMS trade lifecycle event, field for field as contracts/avro/trading/trade_event.v1.avsc.
 * Money and quantities are BigDecimal, never double. {@code orderId} groups the executions of
 * one order (open question #18; optional in the contract).
 */
public record TradeEvent(
        UUID eventId,
        String tradeId,
        EventType eventType,
        int version,
        String fundId,
        String bookId,
        UUID securityId,
        Side side,
        BigDecimal quantity,
        BigDecimal price,
        String tradeCurrency,
        String settleCurrency,
        LocalDate tradeDate,
        LocalDate settleDate,
        BigDecimal commission,
        BigDecimal fees,
        String counterpartyId,
        Instant eventTime,
        String orderId) {

    public enum EventType { NEW, AMEND, CANCEL, ALLOCATE, SETTLE }

    public enum Side { BUY, SELL, SHORT_SELL, BUY_TO_COVER }

    /** +1 for sides that add shares (BUY, BUY_TO_COVER), -1 for sides that remove them. */
    public BigDecimal signedQuantity() {
        return side == Side.BUY || side == Side.BUY_TO_COVER ? quantity : quantity.negate();
    }

    /**
     * One line, fixed field order, plain decimal strings. The determinism test hashes these lines:
     * two runs are "the same" only if every field of every event is identical.
     */
    public String canonical() {
        return String.join("|",
                eventId.toString(), tradeId, eventType.name(), Integer.toString(version), fundId, bookId,
                securityId.toString(), side.name(), quantity.toPlainString(), price.toPlainString(),
                tradeCurrency, settleCurrency, tradeDate.toString(), settleDate.toString(),
                commission.toPlainString(), fees.toPlainString(), counterpartyId, eventTime.toString(),
                String.valueOf(orderId));
    }
}
