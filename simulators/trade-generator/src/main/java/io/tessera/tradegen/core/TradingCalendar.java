package io.tessera.tradegen.core;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.DayOfWeek;
import java.time.LocalDate;
import java.util.Set;
import java.util.stream.Collectors;

/** A market's business days: weekdays that are not exchange holidays (reference data, versioned). */
public final class TradingCalendar {
    private final String mic;
    private final Set<LocalDate> holidays;

    public TradingCalendar(String mic, Set<LocalDate> holidays) {
        this.mic = mic;
        this.holidays = Set.copyOf(holidays);
    }

    /**
     * Loads a holiday file with lines {@code date,mic,name} (header first); keeps one market's rows.
     */
    public static TradingCalendar load(String mic, Path file) throws IOException {
        try (var lines = Files.lines(file)) {
            Set<LocalDate> days = lines.skip(1)
                    .map(line -> line.split(",", 3))
                    .filter(cells -> cells[1].equals(mic))
                    .map(cells -> LocalDate.parse(cells[0]))
                    .collect(Collectors.toSet());
            return new TradingCalendar(mic, days);
        }
    }

    public String mic() {
        return mic;
    }

    public boolean isBusinessDay(LocalDate date) {
        DayOfWeek day = date.getDayOfWeek();
        return day != DayOfWeek.SATURDAY && day != DayOfWeek.SUNDAY && !holidays.contains(date);
    }

    /** The first business day strictly after {@code date}: T+1 settlement. */
    public LocalDate nextBusinessDay(LocalDate date) {
        LocalDate next = date.plusDays(1);
        while (!isBusinessDay(next)) {
            next = next.plusDays(1);
        }
        return next;
    }

    /** The last business day strictly before {@code date}: where yesterday's close comes from. */
    public LocalDate previousBusinessDay(LocalDate date) {
        LocalDate previous = date.minusDays(1);
        while (!isBusinessDay(previous)) {
            previous = previous.minusDays(1);
        }
        return previous;
    }
}
