package io.tessera.tradegen.core;

import java.time.LocalDate;
import java.util.Map;
import java.util.UUID;

/**
 * One injected fault, as it is written to sim.fault_log (P01 "Fault log"). The platform never
 * reads it; tests and evaluations compare what the platform caught against it.
 *
 * @param faultId   deterministic: name-based on (master seed, business date, fault type, trade id),
 *                  so re-running a date inserts nothing new (ON CONFLICT DO NOTHING)
 * @param details   e.g. {delay_minutes: 870} or {field: quantity, old: 500, new: 450}
 */
public record FaultRecord(
        UUID faultId,
        LocalDate businessDate,
        FaultType faultType,
        String tradeId,
        UUID eventId,
        Map<String, String> details) {

    public enum FaultType { LATE_TRADE, AMENDED_TRADE, DUPLICATE_EVENT }
}
