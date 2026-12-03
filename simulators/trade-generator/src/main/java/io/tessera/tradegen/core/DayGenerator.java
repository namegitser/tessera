package io.tessera.tradegen.core;

import io.tessera.tradegen.core.TradeEvent.EventType;
import io.tessera.tradegen.core.TradeEvent.Side;
import java.math.BigDecimal;
import java.math.MathContext;
import java.math.RoundingMode;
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
    private static final BigDecimal BP = new BigDecimal("10000");
    private static final DateTimeFormatter COMPACT = DateTimeFormatter.BASIC_ISO_DATE;

    private final GeneratorConfig config;
    private final Prices prices;
    private final Map<String, Map<UUID, BigDecimal>> targetWeights = new TreeMap<>();
    private final TreeMap<LocalDate, State> closes = new TreeMap<>(); // state after each replayed day

    public DayGenerator(GeneratorConfig config, Prices prices) {
        this.config = config;
        this.prices = prices;
        State seed = new State(new TreeMap<>(), List.of(), List.of());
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
        if (!date.isAfter(config.seedDate())) {
            return List.of(); // the seed is the position at the seed date's close: nothing before
        }
        while (closes.lastKey().isBefore(date)) {
            LocalDate next = closes.lastKey().plusDays(1);
            closes.put(next, replay(next, closes.lastEntry().getValue()));
        }
        return closes.get(date).events();
    }

    /** Positions after the close, trades still waiting to settle, and that day's events. */
    private record State(Map<String, Map<UUID, BigDecimal>> positions, List<TradeEvent> unsettled, List<TradeEvent> events) {}

    private State replay(LocalDate day, State before) {
        Map<String, Map<UUID, BigDecimal>> positions = new TreeMap<>();
        before.positions().forEach((book, p) -> positions.put(book, new TreeMap<>(p)));
        List<TradeEvent> events = new ArrayList<>();
        List<TradeEvent> unsettled = new ArrayList<>();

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
            new BookDay(book, day, positions.get(book.bookId()), events, unsettled).run();
        }
        events.sort(Comparator.comparing(TradeEvent::eventTime)
                .thenComparing(TradeEvent::bookId)
                .thenComparing(TradeEvent::tradeId)
                .thenComparing(TradeEvent::eventType));
        return new State(positions, List.copyOf(unsettled), List.copyOf(events));
    }

    /** One book on one business day: orders from the strategy, executions, lifecycle. */
    private final class BookDay {
        private final Book book;
        private final LocalDate day;
        private final Map<UUID, BigDecimal> positions;
        private final List<TradeEvent> events;
        private final List<TradeEvent> unsettled;
        private final RandomGenerator orders;
        private final RandomGenerator executions;
        private final RandomGenerator lifecycle;
        private final Map<UUID, Holding> holdings = new TreeMap<>();
        private int orderCount;
        private int tradeCount;

        BookDay(Book book, LocalDate day, Map<UUID, BigDecimal> positions, List<TradeEvent> events, List<TradeEvent> unsettled) {
            this.book = book;
            this.day = day;
            this.positions = positions;
            this.events = events;
            this.unsettled = unsettled;
            this.orders = Rng.stream(config.masterSeed(), day, "orders:" + book.bookId());
            this.executions = Rng.stream(config.masterSeed(), day, "executions:" + book.bookId());
            this.lifecycle = Rng.stream(config.masterSeed(), day, "lifecycle:" + book.bookId());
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
            BigDecimal held = positions.get(id);
            if (change.signum() > 0) { // buying: first cover any short, then buy
                BigDecimal cover = held.signum() < 0 ? quantity.min(held.negate()) : BigDecimal.ZERO;
                leg(id, Side.BUY_TO_COVER, cover);
                leg(id, Side.BUY, quantity.subtract(cover));
            } else { // selling: first sell what we own, then (if allowed) sell short
                BigDecimal sell = held.signum() > 0 ? quantity.min(held) : BigDecimal.ZERO;
                leg(id, Side.SELL, sell);
                if (book.shorts()) {
                    leg(id, Side.SHORT_SELL, quantity.subtract(sell));
                }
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
            BigDecimal fees = quantity.multiply(price).multiply(config.feeRate().get(book.currency()))
                    .setScale(2, RoundingMode.HALF_UP); // round once, half-up, when booking
            TradeEvent trade = new TradeEvent(
                    eventId(tradeId, EventType.NEW, 1), tradeId, EventType.NEW, 1, config.fundId(), book.bookId(), id,
                    side, quantity, price, book.currency(), book.currency(), day, book.calendar().nextBusinessDay(day),
                    config.commission().get(book.currency()), fees, broker, at(book, day, time), orderId);
            events.add(trade);
            positions.merge(id, trade.signedQuantity(), BigDecimal::add);

            // Lifecycle (own stream): a few trades are cancelled; the rest are allocated and await settlement.
            if (lifecycle.nextDouble() < config.cancelRate().doubleValue()) {
                events.add(lifecycle(trade, EventType.CANCEL, 2, book, day, time.plusMinutes(CANCEL_AFTER_MINUTES)));
                positions.merge(id, trade.signedQuantity().negate(), BigDecimal::add);
            } else {
                events.add(lifecycle(trade, EventType.ALLOCATE, 1, book, day, ALLOCATE_AT));
                unsettled.add(trade);
            }
        }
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
