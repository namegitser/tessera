package io.tessera.positions;

import java.math.BigDecimal;

/** One of today's trades as the trading effect needs it: signed quantity and price. */
public record TradeLeg(BigDecimal quantity, BigDecimal price) {}
