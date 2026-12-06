package io.tessera.positions.scoring;

import io.tessera.positions.Tick;

/** A tick with its anomaly score, or UNSCORED with the reason (TIMEOUT, ERROR, BREAKER_OPEN). */
public record ScoredTick(Tick tick, Double score, String status, Integer modelVersion) {
    public static final String SCORED = "SCORED";

    public boolean scored() {
        return SCORED.equals(status);
    }

    public static ScoredTick unscored(Tick tick, String reason) {
        return new ScoredTick(tick, null, reason, null);
    }
}
