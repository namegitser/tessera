package io.tessera.positions;

import java.math.BigDecimal;

/** One intraday price (contracts/avro/market/tick.v1.avsc). */
public record Tick(String securityId, long tsMillis, BigDecimal price, String currency, long seq, boolean isClose) {}
