package io.tessera.tradegen.core;

import java.math.BigDecimal;
import java.util.UUID;

/** One seed position: quantity is signed (negative = short), lot and tick come from reference data. */
public record Holding(UUID securityId, BigDecimal quantity, BigDecimal lotSize, BigDecimal tickSize) {}
