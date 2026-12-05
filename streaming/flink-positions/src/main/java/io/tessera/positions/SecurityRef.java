package io.tessera.positions;

import java.math.BigDecimal;

/** The fields of a security master state record the job needs (reference/security_state.v1.avsc). */
public record SecurityRef(
        String securityId,
        int version,
        String status,
        String currency,
        String primaryMic,
        String assetClass,
        BigDecimal lotSize,
        BigDecimal tickSize) {}
