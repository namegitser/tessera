package io.tessera.tradegen.core;

import io.tessera.tradegen.core.FaultRecord.FaultType;
import io.tessera.tradegen.core.TradeEvent.EventType;
import io.tessera.tradegen.core.TradeEvent.Side;
import java.math.BigDecimal;
import java.math.MathContext;
import java.math.RoundingMode;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.random.RandomGenerator;

/**
 * The pure core (deep dive §7): events for one business date as a function of config, seed
 * holdings and prices only. No Kafka, no database, no wall clock, no hash-ordered iteration.
 *
 * <p>The opening state of day D is the seed plus every trade from the seed date to D-1, so the
 * generator replays its own output day by day from the seed date. Days are memoised: asking for
 * successive dates on one instance replays each day once.
 */
public final class DayGenerator {
    /** Settlement is booked before the market opens on the settle date. */
    private static final LocalTime SETTLE_AT = LocalTime.of(8, 0);
    /** sim.yaml lifecycle.allocate_at: executions are allocated to the book after the close. */
    private static final LocalTime ALLOCATE_AT = LocalTime.of(17, 0);
    /** Momentum tilts a target weight by 5 % of its size toward the trailing return (design addition). */
    private static final BigDecimal MOMENTUM_TILT = new BigDecimal("0.05");
    private static final long CANCEL_AFTER_MINUTES = 30;
    /** A late trade reaches the books the next business morning, around 08:30 (blueprint §17.2). */
    private static final LocalTime LATE_ARRIVAL = LocalTime.of(8, 30);
    /** An amended quantity moves by 10 % (at least one lot), deep dive §7 "Fault injection". */
    private static final BigDecimal AMEND_QUANTITY = new BigDecimal("0.10");
    private static final BigDecimal BP = new BigDecimal("10000");
    private static final DateTimeFormatter COMPACT = DateTimeFormatter.BASIC_ISO_DATE;

    private final GeneratorConfig config;
    private final Prices prices;
    private final Map<String, Map<UUID, BigDecimal>> targetWeights = new TreeMap<>();
    private final TreeMap<LocalDate, State> closes = new TreeMap<>(); // state after each replayed day

    public DayGenerator(GeneratorConfig config, Prices prices) {
        this.config = config;
        this.prices = prices;
        State seed = new State(new TreeMap<>(), List.of(), List.of(), List.of());
        for (Book book : config.books()) {
            Map<UUID, BigDecimal> positions = new TreeMap<>();
            book.seed().forEach(h -> positions.put(h.securityId(), h.quantity()));
            seed.positions().put(book.bookId(), positions);
            targetWeights.put(book.bookId(), weights(positions, config.seedDate()));
        }
        closes.put(config.seedDate(), seed);
    }

    /** All events emitted on {@code date}, for every book, sorted by event time. */
    public List<TradeEvent> generate(LocalDate date) {
        return stateAfter(date).events();
    }

    /** The faults injected into {@code date}'s events (empty when all fault rates are zero). */
    public List<FaultRecord> faults(LocalDate date) {
        return stateAfter(date).faults();
    }

    private State stateAfter(LocalDate date) {
        if (!date.isAfter(config.seedDate())) {
            return new State(Map.of(), List.of(), List.of(), List.of()); // nothing happens before the seed
        }
        while (closes.lastKey().isBefore(date)) {
            LocalDate next = closes.lastKey().plusDays(1);
            closes.put(next, replay(next, closes.lastEntry().getValue()));
        }
        return closes.get(date);
    }

    /** Positions after the close, trades still waiting to settle, that day's events and faults. */
    private record State(
            Map<String, Map<UUID, BigDecimal>> positions, List<TradeEvent> unsettled, List<TradeEvent> events, List<FaultRecord> faults) {}

    private State replay(LocalDate day, State before) {
        Map<String, Map<UUID, BigDecimal>> positions = new TreeMap<>();
        before.positions().forEach((book, p) -> positions.put(book, new TreeMap<>(p)));
        List<TradeEvent> events = new ArrayList<>();
        List<TradeEvent> unsettled = new ArrayList<>();
        List<FaultRecord> faults = new ArrayList<>();

        for (Book book : config.books().stream().sorted(Comparator.comparing(Book::bookId)).toList()) {
            List<TradeEvent> waiting = before.unsettled().stream().filter(t -> t.bookId().equals(book.bookId())).toList();
            if (!book.calendar().isBusinessDay(day)) {
                unsettled.addAll(waiting); // market closed: nothing trades, nothing settles
                continue;
            }
            for (TradeEvent t : waiting) {
                if (t.settleDate().equals(day)) {
                    events.add(lifecycle(t, EventType.SETTLE, t.version(), book, day, SETTLE_AT));
                } else {
                    unsettled.add(t);
                }
            }
            new BookDay(book, day, positions.get(book.bookId()), events, unsettled, faults).run();
        }
        events.sort(Comparator.comparing(TradeEvent::eventTime)
                .thenComparing(TradeEvent::bookId)
                .thenComparing(TradeEvent::tradeId)
                .thenComparing(TradeEvent::eventType));
        return new State(positions, List.copyOf(unsettled), List.copyOf(events), List.copyOf(faults));
    }

    /** One book on one business day: orders from the strategy, executions, lifecycle. */
    private final class BookDay {
        private final Book book;
        private final LocalDate day;
        private final Map<UUID, BigDecimal> positions;
        private final List<TradeEvent> events;
        private final List<TradeEvent> unsettled;
        private final List<FaultRecord> faults;
        private final RandomGenerator orders;
        private final RandomGenerator executions;
        private final RandomGenerator lifecycle;
        private final RandomGenerator faultStream; // its own stream: fault rates never change other trades
        private final Map<UUID, Holding> holdings = new TreeMap<>();
        private int orderCount;
        private int tradeCount;

        BookDay(Book book, LocalDate day, Map<UUID, BigDecimal> positions, List<TradeEvent> events, List<TradeEvent> unsettled,
                List<FaultRecord> faults) {
            this.book = book;
            this.day = day;
            this.positions = positions;
            this.events = events;
            this.unsettled = unsettled;
            this.faults = faults;
            this.orders = Rng.stream(config.masterSeed(), day, "orders:" + book.bookId());
            this.executions = Rng.stream(config.masterSeed(), day, "executions:" + book.bookId());
            this.lifecycle = Rng.stream(config.masterSeed(), day, "lifecycle:" + book.bookId());
            this.faultStream = Rng.stream(config.masterSeed(), day, "faults:" + book.bookId());
            book.seed().forEach(h -> holdings.put(h.securityId(), h));
        }

        void run() {
            LocalDate yesterday = book.calendar().previousBusinessDay(day);
            Map<UUID, BigDecimal> current = weights(positions, yesterday);
            BigDecimal bookValue = value(positions, yesterday);
            if (bookValue.signum() <= 0) {
                return; // weights mean nothing for a book with no (or negative) net value
            }
            BigDecimal band = BigDecimal.valueOf(config.strategy().rebalanceBandBp()).divide(BP);
            for (UUID id : new TreeSet<>(positions.keySet())) {
                BigDecimal target = tilted(targetWeights.get(book.bookId()).get(id), id, yesterday);
                BigDecimal gap = target.subtract(current.get(id));
                BigDecimal change = gap.abs().compareTo(band) > 0 ? gap.divide(BigDecimal.TWO) : BigDecimal.ZERO;
                // Draw the noise decision for EVERY security, every day, so the stream stays aligned.
                boolean noise = orders.nextDouble() < config.strategy().noiseOrderProb().doubleValue();
                BigDecimal noiseBp = BigDecimal.valueOf(orders.nextInt(1, 6) * (orders.nextBoolean() ? 1 : -1));
                if (noise) {
                    change = change.add(noiseBp.divide(BP));
                }
                if (change.signum() != 0) {
                    order(id, change, bookValue, yesterday);
                }
            }
        }

        /**
         * Target weight moved toward the trailing return's sign, by a fraction of its size. No
         * signal without history: a new listing (no close {@code lookback} days ago) keeps its target.
         */
        private BigDecimal tilted(BigDecimal target, UUID id, LocalDate yesterday) {
            LocalDate back = yesterday;
            for (int i = 0; i < config.strategy().momentumLookbackDays(); i++) {
                back = book.calendar().previousBusinessDay(back);
            }
            BigDecimal then = prices.closeIfPresent(id, back).orElse(null);
            if (then == null) {
                return target;
            }
            int trend = prices.close(id, yesterday).compareTo(then);
            return target.add(target.abs().multiply(MOMENTUM_TILT).multiply(BigDecimal.valueOf(trend)));
        }

        /** Quantity = floor(|dw| x book value / price / lot) x lot; split into legs by side rules. */
        private void order(UUID id, BigDecimal change, BigDecimal bookValue, LocalDate yesterday) {
            Holding h = holdings.get(id);
            BigDecimal price = prices.close(id, yesterday);
            BigDecimal lots = change.abs().multiply(bookValue).divide(price.multiply(h.lotSize()), 0, RoundingMode.DOWN);
            BigDecimal quantity = lots.multiply(h.lotSize());
            if (quantity.signum() == 0) {
                return;
            }
            for (Sides.Leg leg : Sides.legs(change.signum() > 0, quantity, positions.get(id), book.shorts())) {
                leg(id, leg.side(), leg.quantity());
            }
        }

        /** One order of one side: 1..n executions, each a NEW trade with its own lifecycle. */
        private void leg(UUID id, Side side, BigDecimal quantity) {
            if (quantity.signum() == 0) {
                return;
            }
            Holding h = holdings.get(id);
            String orderId = book.bookId() + "-" + day.format(COMPACT) + "-O" + String.format("%05d", ++orderCount);
            long lots = quantity.divide(h.lotSize(), 0, RoundingMode.UNNECESSARY).longValueExact();
            int fills = (int) Math.min(executions.nextInt(config.execution().minFills(), config.execution().maxFills() + 1), lots);
            List<BigDecimal> parts = ExecutionModel.splitQuantity(quantity, h.lotSize(), fills, executions);
            long sessionSeconds = java.time.Duration.between(book.sessionOpen(), book.sessionClose()).toSeconds();
            List<LocalTime> times = new ArrayList<>();
            for (int i = 0; i < fills; i++) {
                times.add(book.sessionOpen().plusSeconds(executions.nextLong(0, sessionSeconds)));
            }
            times.sort(null);
            for (int k = 0; k < fills; k++) {
                long slippageBp = Math.round(executions.nextGaussian() * config.execution().slippageSdBp());
                BigDecimal price = ExecutionModel.fillPrice(prices.at(id, day, times.get(k)), slippageBp, h.tickSize());
                String broker = book.brokers().get(executions.nextInt(book.brokers().size()));
                execution(id, side, parts.get(k), price, times.get(k), broker, orderId);
            }
        }

        private void execution(UUID id, Side side, BigDecimal quantity, BigDecimal price, LocalTime time, String broker, String orderId) {
            String tradeId = book.bookId() + "-" + day.format(COMPACT) + "-" + String.format("%06d", ++tradeCount);
            TradeEvent trade = new TradeEvent(
                    eventId(tradeId, EventType.NEW, 1), tradeId, EventType.NEW, 1, config.fundId(), book.bookId(), id,
                    side, quantity, price, book.currency(), book.currency(), day, book.calendar().nextBusinessDay(day),
                    config.commission().get(book.currency()), fees(quantity, price), broker, at(book, day, time), orderId);
            positions.merge(id, trade.signedQuantity(), BigDecimal::add);
            FaultDraws draws = FaultDraws.of(faultStream); // always the same draws per trade, used or not

            // Lifecycle (own stream): a few trades are cancelled; a cancelled trade gets no faults.
            if (lifecycle.nextDouble() < config.cancelRate().doubleValue()) {
                events.add(trade);
                events.add(lifecycle(trade, EventType.CANCEL, 2, book, day, time.plusMinutes(CANCEL_AFTER_MINUTES)));
                positions.merge(id, trade.signedQuantity().negate(), BigDecimal::add);
                return;
            }

            GeneratorConfig.Faults rates = config.faults();
            TradeEvent reported = trade; // the NEW event as the OMS emits it
            TradeEvent booked = trade; // the version ALLOCATE and SETTLE carry
            LocalDate allocateDay = day;
            LocalTime allocateAt = ALLOCATE_AT;
            if (draws.late() < rates.lateTrade().doubleValue()) {
                // Late trade: executed on `day`, but reaches the books the next business morning.
                LocalDate next = book.calendar().nextBusinessDay(day);
                LocalTime arrival = LATE_ARRIVAL.plusMinutes(draws.lateMinutes());
                reported = retimed(trade, at(book, next, arrival));
                allocateDay = next;
                allocateAt = arrival.plusMinutes(1); // never allocate before the trade arrives
                fault(FaultType.LATE_TRADE, reported, Map.of(
                        "delay_minutes", Long.toString(Duration.between(trade.eventTime(), reported.eventTime()).toMinutes()),
                        "original_event_time", trade.eventTime().toString(),
                        "new_event_time", reported.eventTime().toString()));
            } else if (draws.amend() < rates.amend().doubleValue()) {
                booked = amend(trade, draws, time);
                events.add(booked);
                positions.merge(id, booked.signedQuantity().subtract(trade.signedQuantity()), BigDecimal::add);
                boolean quantityChanged = booked.quantity().compareTo(trade.quantity()) != 0;
                fault(FaultType.AMENDED_TRADE, booked, Map.of(
                        "field", quantityChanged ? "quantity" : "price",
                        "old", (quantityChanged ? trade.quantity() : trade.price()).toPlainString(),
                        "new", (quantityChanged ? booked.quantity() : booked.price()).toPlainString()));
            }
            events.add(reported);
            if (draws.duplicate() < rates.duplicateEvent().doubleValue()) {
                events.add(reported); // the identical event (same event_id, same bytes) a second time
                fault(FaultType.DUPLICATE_EVENT, reported, Map.of("duplicated_event_id", reported.eventId().toString()));
            }
            events.add(lifecycle(booked, EventType.ALLOCATE, booked.version(), book, allocateDay, allocateAt));
            unsettled.add(booked);
        }

        /** AMEND (version 2) later the same day: quantity +-10 % (whole lots) or price a few bp (on the tick). */
        private TradeEvent amend(TradeEvent t, FaultDraws draws, LocalTime filled) {
            Holding h = holdings.get(t.securityId());
            BigDecimal quantity = t.quantity();
            BigDecimal price = t.price();
            if (draws.amendQuantity()) {
                BigDecimal lots = quantity.multiply(AMEND_QUANTITY).divide(h.lotSize(), 0, RoundingMode.DOWN).max(BigDecimal.ONE);
                BigDecimal change = lots.multiply(h.lotSize());
                quantity = draws.amendUp() || quantity.compareTo(change) <= 0 ? quantity.add(change) : quantity.subtract(change);
            } else {
                price = ExecutionModel.fillPrice(price, draws.amendUp() ? draws.priceBp() : -draws.priceBp(), h.tickSize());
                if (price.compareTo(t.price()) == 0) { // too small to move a tick: move exactly one tick
                    price = draws.amendUp() || t.price().compareTo(h.tickSize()) <= 0 ? price.add(h.tickSize()) : price.subtract(h.tickSize());
                }
            }
            LocalTime when = filled.plusMinutes(draws.amendMinutes());
            if (!when.isBefore(ALLOCATE_AT)) {
                when = ALLOCATE_AT.minusMinutes(1); // amended before allocation, still the same day
            }
            return new TradeEvent(eventId(t.tradeId(), EventType.AMEND, 2), t.tradeId(), EventType.AMEND, 2, t.fundId(), t.bookId(),
                    t.securityId(), t.side(), quantity, price, t.tradeCurrency(), t.settleCurrency(), t.tradeDate(), t.settleDate(),
                    t.commission(), fees(quantity, price), t.counterpartyId(), at(book, day, when), t.orderId());
        }

        private void fault(FaultType type, TradeEvent event, Map<String, String> details) {
            UUID faultId = Rng.nameUuid(config.masterSeed() + "|" + day + "|" + type + "|" + event.tradeId());
            faults.add(new FaultRecord(faultId, day, type, event.tradeId(), event.eventId(), Map.copyOf(details)));
        }

        private BigDecimal fees(BigDecimal quantity, BigDecimal price) {
            return quantity.multiply(price).multiply(config.feeRate().get(book.currency()))
                    .setScale(2, RoundingMode.HALF_UP); // round once, half-up, when booking
        }
    }

    /**
     * The fault stream's draws for ONE trade. Always all eight, whether or not a fault fires, so
     * raising one rate never shifts the draws of any other trade (faultStreamIndependent).
     */
    private record FaultDraws(double late, double amend, double duplicate, boolean amendQuantity, boolean amendUp,
                              int lateMinutes, int amendMinutes, int priceBp) {
        static FaultDraws of(RandomGenerator r) {
            return new FaultDraws(r.nextDouble(), r.nextDouble(), r.nextDouble(), r.nextBoolean(), r.nextBoolean(),
                    r.nextInt(30), r.nextInt(5, 121), r.nextInt(1, 11));
        }
    }

    /** The same event at another time (a late trade keeps everything else). */
    private static TradeEvent retimed(TradeEvent t, Instant eventTime) {
        return new TradeEvent(t.eventId(), t.tradeId(), t.eventType(), t.version(), t.fundId(), t.bookId(), t.securityId(),
                t.side(), t.quantity(), t.price(), t.tradeCurrency(), t.settleCurrency(), t.tradeDate(), t.settleDate(),
                t.commission(), t.fees(), t.counterpartyId(), eventTime, t.orderId());
    }

    /** A follow-up event of an existing trade: same economics, new type/version/time. */
    private TradeEvent lifecycle(TradeEvent t, EventType type, int version, Book book, LocalDate day, LocalTime time) {
        return new TradeEvent(eventId(t.tradeId(), type, version), t.tradeId(), type, version, t.fundId(), t.bookId(),
                t.securityId(), t.side(), t.quantity(), t.price(), t.tradeCurrency(), t.settleCurrency(), t.tradeDate(),
                t.settleDate(), t.commission(), t.fees(), t.counterpartyId(), at(book, day, time), t.orderId());
    }

    private java.time.Instant at(Book book, LocalDate day, LocalTime time) {
        return day.atTime(time).atZone(book.zone()).toInstant(); // simulated session clock, never Instant.now()
    }

    private UUID eventId(String tradeId, EventType type, int version) {
        return Rng.nameUuid(config.masterSeed() + "|" + tradeId + "|" + type + "|" + version);
    }

    /** Market value of each position at a day's close, as a fraction of the book's net value. */
    private Map<UUID, BigDecimal> weights(Map<UUID, BigDecimal> positions, LocalDate day) {
        BigDecimal total = value(positions, day);
        Map<UUID, BigDecimal> weights = new TreeMap<>();
        positions.forEach((id, q) -> weights.put(id, q.multiply(prices.close(id, day)).divide(total, MathContext.DECIMAL128)));
        return weights;
    }

    private BigDecimal value(Map<UUID, BigDecimal> positions, LocalDate day) {
        return positions.entrySet().stream()
                .map(e -> e.getValue().multiply(prices.close(e.getKey(), day)))
                .reduce(BigDecimal.ZERO, BigDecimal::add);
    }
}
