package io.tessera.tradegen.core;

import java.math.BigDecimal;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.List;

/**
 * One book of the fund (P01 domain table): its market calendar and session, its currency
 * (trade currency = settle currency), its target size, whether it may go short, the executing
 * brokers it uses, and its seed holdings at the seed date's close. {@code eodCutoff} (market-local)
 * ends a business date's emission window: anything later belongs to the next day's books.
 */
public record Book(
        String bookId,
        String currency,
        TradingCalendar calendar,
        ZoneId zone,
        LocalTime sessionOpen,
        LocalTime sessionClose,
        LocalTime eodCutoff,
        BigDecimal size,
        boolean shorts,
        List<String> brokers,
        List<Holding> seed) {}
