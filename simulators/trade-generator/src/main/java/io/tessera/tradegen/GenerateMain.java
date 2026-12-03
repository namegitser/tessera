package io.tessera.tradegen;

import io.tessera.tradegen.core.DayGenerator;
import io.tessera.tradegen.core.GeneratorConfig;
import io.tessera.tradegen.core.TradeEvent;
import io.tessera.tradegen.io.ConfigLoader;
import io.tessera.tradegen.io.FilePrices;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;

/**
 * Generates one business date from the real config, seeds and tick paths and prints a summary
 * (P01 step 15 check). Kafka emission is added in session 3B.
 *
 * <pre>./gradlew :simulators:trade-generator:run --args="--date 2026-03-16"</pre>
 */
public final class GenerateMain {
    private GenerateMain() {}

    public static void main(String[] args) throws Exception {
        if (args.length != 2 || !args[0].equals("--date")) {
            throw new IllegalArgumentException("usage: --date YYYY-MM-DD");
        }
        LocalDate date = LocalDate.parse(args[1]);
        Path root = Path.of("").toAbsolutePath(); // Gradle runs this from the repository root
        GeneratorConfig config = ConfigLoader.load(root);
        FilePrices prices = new FilePrices(root.resolve("data/sim/closes.csv"), root.resolve("data/sim/paths"), ConfigLoader.zones(config));
        List<TradeEvent> events = new DayGenerator(config, prices).generate(date);

        Map<String, Map<TradeEvent.EventType, Long>> counts = new TreeMap<>();
        events.forEach(e -> counts.computeIfAbsent(e.bookId(), k -> new TreeMap<>()).merge(e.eventType(), 1L, Long::sum));
        System.out.println(date + ": " + events.size() + " events " + counts);
        Map<String, String> settle = events.stream()
                .filter(e -> e.eventType() == TradeEvent.EventType.NEW)
                .collect(Collectors.toMap(TradeEvent::bookId, e -> e.tradeDate() + " -> " + e.settleDate(), (a, b) -> a, TreeMap::new));
        System.out.println("trade date -> settle date: " + settle);
        events.stream().filter(e -> e.eventType() == TradeEvent.EventType.NEW).limit(5).forEach(e -> System.out.println("  " + e.canonical()));
    }
}
