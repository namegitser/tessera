package io.tessera.positions;

import java.math.BigDecimal;

/** One-minute OHLC bar of a security's ticks (market.ticks_1min). */
public record TickBar(String securityId, long minuteStartMillis, BigDecimal open, BigDecimal high, BigDecimal low,
        BigDecimal close, long tickCount) {}
