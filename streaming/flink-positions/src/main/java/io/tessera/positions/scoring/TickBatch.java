package io.tessera.positions.scoring;

import io.tessera.positions.Tick;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;

/** Up to 100 ticks of one batching lane, sent to the model server as one predict:batch call. */
public record TickBatch(int lane, List<Tick> ticks) {

    /**
     * Derived from the ticks themselves (security, sequence), so a batch re-sent after a Flink
     * recovery carries the same request_id and the inference log de-duplicates it (P09 §15).
     */
    public String requestId() {
        StringBuilder key = new StringBuilder();
        for (Tick t : ticks) {
            key.append(t.securityId()).append(':').append(t.seq()).append(';');
        }
        return UUID.nameUUIDFromBytes(key.toString().getBytes(StandardCharsets.UTF_8)).toString();
    }
}
