package io.tessera.tradegen.faults;

import io.tessera.tradegen.core.FaultRecord;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.List;
import java.util.TreeMap;
import javax.sql.DataSource;
import org.flywaydb.core.Flyway;
import tools.jackson.databind.json.JsonMapper;

/**
 * Writes injected faults to sim.fault_log in the separate `sim` database (P01 "Fault log"). The
 * log row is written BEFORE the event is emitted: if emission fails the date is re-run and the
 * deterministic fault ids make the re-run insert nothing new.
 */
public final class FaultLogWriter {
    private static final String INSERT = """
            INSERT INTO sim.fault_log (fault_id, run_id, business_date, fault_type, source, trade_id, event_id,
                                       details, simulator, target_key)
            VALUES (?, ?, ?, ?, 'trade-generator', ?, ?, ?::jsonb, 'trade-generator', ?)
            ON CONFLICT (fault_id) DO NOTHING
            """;

    private final DataSource sim;
    private final JsonMapper json = JsonMapper.builder().build();

    public FaultLogWriter(DataSource sim) {
        this.sim = sim;
    }

    /** Creates or upgrades the schema `sim` (Flyway migrations in classpath:db/sim). */
    public void migrate() {
        Flyway.configure().dataSource(sim).locations("classpath:db/sim").schemas("sim").load().migrate();
    }

    /** Inserts the records in one transaction; returns how many were new (0 on a re-run). */
    public int write(String runId, List<FaultRecord> faults) {
        try (Connection c = sim.getConnection(); PreparedStatement insert = c.prepareStatement(INSERT)) {
            c.setAutoCommit(false);
            for (FaultRecord f : faults) {
                insert.setObject(1, f.faultId());
                insert.setString(2, runId);
                insert.setObject(3, f.businessDate());
                insert.setString(4, f.faultType().name());
                insert.setString(5, f.tradeId());
                insert.setObject(6, f.eventId());
                insert.setString(7, json.writeValueAsString(new TreeMap<>(f.details()))); // sorted keys
                insert.setString(8, f.tradeId()); // target_key (V2): a trade fault targets its trade
                insert.addBatch();
            }
            int inserted = 0;
            for (int count : insert.executeBatch()) {
                inserted += count; // 1 = new row, 0 = already there (ON CONFLICT DO NOTHING)
            }
            c.commit();
            return inserted;
        } catch (SQLException e) {
            throw new IllegalStateException("cannot write sim.fault_log", e);
        }
    }
}
