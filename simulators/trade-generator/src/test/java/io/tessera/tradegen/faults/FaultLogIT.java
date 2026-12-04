package io.tessera.tradegen.faults;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tessera.tradegen.core.FaultRecord;
import io.tessera.tradegen.core.FaultRecord.FaultType;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** Spec from the P01 test table (`FaultLogIT`): real Postgres in a container. Written first. */
@Testcontainers
class FaultLogIT {
    @Container
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:16.16");

    private static final LocalDate DAY = LocalDate.of(2026, 3, 16);
    private static final List<FaultRecord> FAULTS = List.of(
            new FaultRecord(UUID.fromString("00000000-0000-5000-8000-0000000000f1"), DAY, FaultType.LATE_TRADE,
                    "TSR-USLS-20260316-000001", UUID.fromString("00000000-0000-5000-8000-0000000000e1"),
                    Map.of("delay_minutes", "990")),
            new FaultRecord(UUID.fromString("00000000-0000-5000-8000-0000000000f2"), DAY, FaultType.AMENDED_TRADE,
                    "TSR-USLS-20260316-000002", UUID.fromString("00000000-0000-5000-8000-0000000000e2"),
                    Map.of("field", "quantity", "old", "500", "new", "450")));

    private static FaultLogWriter writer;

    @BeforeAll
    static void migrate() throws SQLException {
        PGSimpleDataSource ds = new PGSimpleDataSource();
        ds.setUrl(POSTGRES.getJdbcUrl());
        ds.setUser(POSTGRES.getUsername());
        ds.setPassword(POSTGRES.getPassword());
        writer = new FaultLogWriter(ds);
        writer.migrate();
        try (Connection c = owner()) {
            c.createStatement().execute("CREATE ROLE platform LOGIN PASSWORD 'platform'"); // pragma: allowlist secret
        }
    }

    @Test
    void oneRowPerFaultAndAReRunInsertsNothing() throws SQLException {
        int first = writer.write("run-a", FAULTS);
        int again = writer.write("run-b", FAULTS); // same date re-run: same fault ids

        assertThat(first).isEqualTo(2);
        assertThat(again).isZero();
        try (Connection c = owner(); ResultSet rs = c.createStatement().executeQuery(
                "SELECT count(*), max(details->>'new'), min(run_id) FROM sim.fault_log")) {
            rs.next();
            assertThat(rs.getInt(1)).isEqualTo(2);
            assertThat(rs.getString(2)).isEqualTo("450"); // details stored as real JSON
            assertThat(rs.getString(3)).isEqualTo("run-a"); // the first run's row was kept
        }
    }

    @Test
    void thePlatformCannotEvenConnect() {
        assertThatThrownBy(() -> DriverManager.getConnection(POSTGRES.getJdbcUrl(), "platform", "platform").close())
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("permission denied for database");
    }

    private static Connection owner() throws SQLException {
        return DriverManager.getConnection(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
    }
}
