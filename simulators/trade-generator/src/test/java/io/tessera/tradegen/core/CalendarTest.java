package io.tessera.tradegen.core;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.time.LocalDate;
import org.junit.jupiter.api.Test;

/** Spec from the P01 test table (`CalendarTest`), against the real versioned 2026 calendar file. */
class CalendarTest {
    private static final Path FILE = Path.of(System.getProperty("repoRoot"), "data/reference/calendars.csv");

    @Test
    void usSettlementSkipsWeekendsAndThanksgiving() throws Exception {
        TradingCalendar xnys = TradingCalendar.load("XNYS", FILE);
        assertThat(xnys.nextBusinessDay(LocalDate.of(2026, 11, 20))).isEqualTo(LocalDate.of(2026, 11, 23)); // Fri -> Mon
        assertThat(xnys.nextBusinessDay(LocalDate.of(2026, 11, 25))).isEqualTo(LocalDate.of(2026, 11, 27)); // Thanksgiving
        assertThat(xnys.nextBusinessDay(LocalDate.of(2026, 3, 16))).isEqualTo(LocalDate.of(2026, 3, 17)); // golden day
    }

    @Test
    void indiaHasItsOwnHolidays() throws Exception {
        TradingCalendar xnse = TradingCalendar.load("XNSE", FILE);
        assertThat(xnse.nextBusinessDay(LocalDate.of(2026, 3, 2))).isEqualTo(LocalDate.of(2026, 3, 4)); // Holi, 3 Mar
        assertThat(xnse.nextBusinessDay(LocalDate.of(2026, 11, 25))).isEqualTo(LocalDate.of(2026, 11, 26)); // not a US holiday
        assertThat(xnse.isBusinessDay(LocalDate.of(2026, 4, 3))).isFalse(); // Good Friday: closed in India too
    }
}
