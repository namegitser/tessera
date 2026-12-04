package io.tessera.tradegen;

import io.tessera.tradegen.core.DayGenerator;
import io.tessera.tradegen.core.EmissionWindow;
import io.tessera.tradegen.core.FaultRecord;
import io.tessera.tradegen.core.FaultRecord.FaultType;
import io.tessera.tradegen.core.GeneratorConfig;
import io.tessera.tradegen.core.TradeEvent;
import io.tessera.tradegen.core.TradeEvent.EventType;
import io.tessera.tradegen.emit.KafkaEmitter;
import io.tessera.tradegen.faults.FaultLogWriter;
import io.tessera.tradegen.io.ConfigLoader;
import io.tessera.tradegen.io.FilePrices;
import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;
import org.postgresql.ds.PGSimpleDataSource;

/**
 * Command line for the trade generator (P01 steps 15-17).
 *
 * <pre>
 * --date D                              one business day: event summary
 * --date D --emit [--live --speed N]    write D's faults to sim.fault_log, then send D's emission
 *                                       window to trading.trade_events.v1 (replay, or paced live)
 * --from D1 --to D2 [--log-faults]      a range: observed fault rates vs config; with --log-faults
 *                                       also writes sim.fault_log (role sim, TESSERA_PG_SIM_PASSWORD)
 * </pre>
 * Run through Gradle from the repository root: {@code make generate D=2026-03-16}.
 */
public final class GenerateMain {
    private static final String TOPIC = "trading.trade_events.v1";

    private GenerateMain() {}

    public static void main(String[] args) throws Exception {
        Map<String, String> options = options(args);
        Path root = Path.of("").toAbsolutePath(); // Gradle runs this from the repository root
        GeneratorConfig config = ConfigLoader.load(root);
        FilePrices prices = new FilePrices(root.resolve("data/sim/closes.csv"), root.resolve("data/sim/paths"), ConfigLoader.zones(config));
        DayGenerator generator = new DayGenerator(config, prices);
        if (options.containsKey("date") && options.containsKey("emit")) {
            emit(config, generator, LocalDate.parse(options.get("date")), options);
        } else if (options.containsKey("date")) {
            summary(generator, LocalDate.parse(options.get("date")));
        } else {
            range(config, generator, LocalDate.parse(options.get("from")), LocalDate.parse(options.get("to")), options.containsKey("log-faults"));
        }
    }

    private static void summary(DayGenerator generator, LocalDate date) {
        List<TradeEvent> events = generator.generate(date);
        Map<String, Map<EventType, Long>> counts = new TreeMap<>();
        events.forEach(e -> counts.computeIfAbsent(e.bookId(), k -> new TreeMap<>()).merge(e.eventType(), 1L, Long::sum));
        System.out.println(date + ": " + events.size() + " events " + counts + ", faults " + generator.faults(date).size());
        Map<String, String> settle = events.stream()
                .filter(e -> e.eventType() == EventType.NEW)
                .collect(Collectors.toMap(TradeEvent::bookId, e -> e.tradeDate() + " -> " + e.settleDate(), (a, b) -> a, TreeMap::new));
        System.out.println("trade date -> settle date: " + settle);
        events.stream().filter(e -> e.eventType() == EventType.NEW).limit(5).forEach(e -> System.out.println("  " + e.canonical()));
    }

    /**
     * Step 17: the fault log first (so a failed send can be re-run with the same fault ids), then the
     * day's emission window. Re-running a date re-sends identical events with identical event ids.
     */
    private static void emit(GeneratorConfig config, DayGenerator generator, LocalDate date, Map<String, String> options)
            throws InterruptedException {
        FaultLogWriter writer = new FaultLogWriter(simDataSource());
        writer.migrate();
        int logged = writer.write("gen-" + config.masterSeed() + "-" + date, generator.faults(date));
        List<TradeEvent> window = EmissionWindow.select(config, generator, date);
        String bootstrap = System.getenv().getOrDefault("TESSERA_KAFKA_BOOTSTRAP", "localhost:9092");
        String registry = System.getenv().getOrDefault("TESSERA_SCHEMA_REGISTRY_URL", "http://localhost:8081");
        int sent;
        try (var producer = KafkaEmitter.producer(bootstrap, registry)) {
            KafkaEmitter emitter = new KafkaEmitter(producer, TOPIC);
            sent = options.containsKey("live")
                    ? emitter.live(window, Double.parseDouble(options.getOrDefault("speed", "60")))
                    : emitter.send(window);
        }
        long distinct = window.stream().map(TradeEvent::eventId).distinct().count();
        System.out.printf("%s: %d faults logged (new rows), %d records sent to %s (%d distinct event ids, %d duplicates)%n",
                date, logged, sent, TOPIC, distinct, sent - distinct);
    }

    /** Step 16 check: observed fault rates over a date range, optionally written to sim.fault_log. */
    private static void range(GeneratorConfig config, DayGenerator generator, LocalDate from, LocalDate to, boolean log) {
        FaultLogWriter writer = log ? new FaultLogWriter(simDataSource()) : null;
        if (writer != null) {
            writer.migrate();
        }
        long eligible = 0; // non-cancelled NEW trades: each one draws once per fault type
        Map<FaultType, Long> injected = new EnumMap<>(FaultType.class);
        long inserted = 0;
        List<LocalDate> days = new ArrayList<>();
        for (LocalDate d = from; !d.isAfter(to); d = d.plusDays(1)) {
            List<TradeEvent> events = generator.generate(d);
            if (events.isEmpty()) {
                continue;
            }
            days.add(d);
            var cancelled = events.stream().filter(e -> e.eventType() == EventType.CANCEL).map(TradeEvent::tradeId).collect(Collectors.toSet());
            eligible += events.stream().filter(e -> e.eventType() == EventType.NEW && !cancelled.contains(e.tradeId()))
                    .map(TradeEvent::tradeId).distinct().count();
            List<FaultRecord> faults = generator.faults(d);
            faults.forEach(f -> injected.merge(f.faultType(), 1L, Long::sum));
            if (writer != null) {
                inserted += writer.write("gen-" + config.masterSeed() + "-" + d, faults);
            }
        }
        System.out.printf("%d business days %s..%s, %d trades eligible for faults%n", days.size(), from, to, eligible);
        Map<FaultType, BigDecimal> rates = Map.of(
                FaultType.LATE_TRADE, config.faults().lateTrade(),
                FaultType.AMENDED_TRADE, config.faults().amend(),
                FaultType.DUPLICATE_EVENT, config.faults().duplicateEvent());
        for (FaultType type : FaultType.values()) {
            double p = rates.get(type).doubleValue();
            double mean = eligible * p;
            double sd = Math.sqrt(eligible * p * (1 - p)); // binomial: n trades, each faulted with probability p
            long n = injected.getOrDefault(type, 0L);
            System.out.printf("  %-15s %5d  observed %.3f%%  expected %.1f (3-sigma range %.0f..%.0f)  %s%n",
                    type, n, 100.0 * n / eligible, mean, Math.max(0, mean - 3 * sd), mean + 3 * sd,
                    Math.abs(n - mean) <= 3 * sd ? "OK" : "OUTSIDE");
        }
        if (writer != null) {
            long total = injected.values().stream().mapToLong(Long::longValue).sum();
            System.out.printf("sim.fault_log: %d rows inserted by this run, generator counted %d faults%n", inserted, total);
        }
    }

    /** The sim database as the role `sim` (the only role that may connect; P01 "Fault log"). */
    private static PGSimpleDataSource simDataSource() {
        PGSimpleDataSource ds = new PGSimpleDataSource();
        ds.setUrl(System.getenv().getOrDefault("TESSERA_SIM_JDBC_URL", "jdbc:postgresql://localhost:5432/sim"));
        ds.setUser("sim");
        ds.setPassword(System.getenv("TESSERA_PG_SIM_PASSWORD")); // from .env, never from code
        return ds;
    }

    private static Map<String, String> options(String[] args) {
        Map<String, String> options = new TreeMap<>();
        for (int i = 0; i < args.length; i++) {
            if (!args[i].startsWith("--")) {
                throw new IllegalArgumentException("unexpected argument " + args[i]);
            }
            String key = args[i].substring(2);
            boolean flag = i + 1 >= args.length || args[i + 1].startsWith("--");
            options.put(key, flag ? "" : args[++i]);
        }
        if (!options.containsKey("date") && !(options.containsKey("from") && options.containsKey("to"))) {
            throw new IllegalArgumentException("usage: --date D [--emit [--live --speed N]] | --from D1 --to D2 [--log-faults]");
        }
        return options;
    }
}
