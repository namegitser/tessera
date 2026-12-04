package io.tessera.tradegen.core;

import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;

/**
 * What a business date's emission sends (deep dive §7, "Emission"): per book, the events whose
 * event time falls after the previous business day's EOD cut-off and at or before this day's.
 * A late trade generated for D-1 therefore arrives in D's window, exactly as it would in reality;
 * allocations after the cut-off also go out with the next day.
 */
public final class EmissionWindow {
    private EmissionWindow() {}

    public static List<TradeEvent> select(GeneratorConfig config, DayGenerator generator, LocalDate date) {
        List<TradeEvent> window = new ArrayList<>();
        for (Book book : config.books().stream().sorted(Comparator.comparing(Book::bookId)).toList()) {
            if (!book.calendar().isBusinessDay(date)) {
                continue; // market closed: nothing is booked today
            }
            LocalDate previous = book.calendar().previousBusinessDay(date);
            Instant from = previous.atTime(book.eodCutoff()).atZone(book.zone()).toInstant();
            Instant to = date.atTime(book.eodCutoff()).atZone(book.zone()).toInstant();
            Stream.concat(generator.generate(previous).stream(), generator.generate(date).stream())
                    .filter(e -> e.bookId().equals(book.bookId()))
                    .filter(e -> e.eventTime().isAfter(from) && !e.eventTime().isAfter(to)) // (from, to]
                    .forEach(window::add);
        }
        window.sort(Comparator.comparing(TradeEvent::eventTime) // same order as the generator; stable for duplicates
                .thenComparing(TradeEvent::bookId)
                .thenComparing(TradeEvent::tradeId)
                .thenComparing(TradeEvent::eventType));
        return List.copyOf(window);
    }
}
