package io.tessera.positions;

import java.math.BigDecimal;
import java.time.LocalDate;

/** One OMS trade lifecycle event (contracts/avro/trading/trade_event.v1.avsc). Money is BigDecimal. */
public record TradeEvent(
        String eventId,
        String tradeId,
        String eventType,
        int version,
        String fundId,
        String bookId,
        String securityId,
        String side,
        BigDecimal quantity,
        BigDecimal price,
        BigDecimal commission,
        BigDecimal fees,
        String tradeCurrency,
        LocalDate tradeDate,
        long eventTimeMillis,
        String orderId) {}
