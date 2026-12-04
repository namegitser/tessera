package io.tessera.tradegen.io;

import io.tessera.tradegen.core.Book;
import io.tessera.tradegen.core.GeneratorConfig;
import io.tessera.tradegen.core.Holding;
import io.tessera.tradegen.core.TradingCalendar;
import java.io.BufferedReader;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import tools.jackson.databind.JsonNode;
import tools.jackson.dataformat.yaml.YAMLMapper;

/**
 * Builds a {@link GeneratorConfig} from sim.yaml, the calendar file and the seed CSVs. Every rate
 * and size is read as TEXT and turned into BigDecimal, so configuration never passes through a
 * float. Paths are relative to the repository root.
 */
public final class ConfigLoader {
    private ConfigLoader() {}

    public static GeneratorConfig load(Path root) throws IOException {
        JsonNode y = YAMLMapper.builder().build().readTree(root.resolve("simulators/trade-generator/config/sim.yaml").toFile());
        Path calendars = root.resolve("data/reference/calendars.csv");
        List<Book> books = new ArrayList<>();
        for (var entry : y.get("books").properties()) {
            JsonNode b = entry.getValue();
            if (b.has("trades") && !b.get("trades").asBoolean()) {
                continue; // TSR-PCRD: loans arrive as agent notices, never as OMS trades
            }
            JsonNode session = b.get("session");
            List<String> brokers = new ArrayList<>();
            b.get("brokers").forEach(n -> brokers.add(n.asString()));
            books.add(new Book(
                    entry.getKey(),
                    b.get("currency").asString(),
                    TradingCalendar.load(b.get("calendar").asString(), calendars),
                    ZoneId.of(session.get("zone").asString()),
                    LocalTime.parse(session.get("open").asString()),
                    LocalTime.parse(session.get("close").asString()),
                    LocalTime.parse(y.get("lifecycle").get("eod_cutoff").get(b.get("calendar").asString()).asString()),
                    new BigDecimal(b.get("size").asString()),
                    b.get("shorts").asBoolean(),
                    List.copyOf(brokers),
                    seed(root.resolve(b.get("seed_file").asString()))));
        }
        JsonNode strategy = y.get("strategy");
        JsonNode execution = y.get("execution");
        return new GeneratorConfig(
                y.get("master_seed").asLong(),
                y.get("fund_id").asString(),
                LocalDate.parse(y.get("seed_date").asString()),
                List.copyOf(books),
                new GeneratorConfig.Strategy(
                        strategy.get("rebalance_band_bp").asInt(),
                        strategy.get("momentum_lookback_days").asInt(),
                        new BigDecimal(strategy.get("noise_order_prob").asString())),
                new GeneratorConfig.Execution(
                        execution.get("min_fills").asInt(), execution.get("max_fills").asInt(), execution.get("slippage_sd_bp").asInt()),
                decimals(y.get("commission")),
                decimals(y.get("fee_rate")),
                new BigDecimal(y.get("lifecycle").get("cancel_rate").asString()),
                new GeneratorConfig.Faults(
                        new BigDecimal(y.get("faults").get("late_trade").asString()),
                        new BigDecimal(y.get("faults").get("amend").asString()),
                        new BigDecimal(y.get("faults").get("duplicate_event").asString())));
    }

    /** Each security's market time zone (from its book), for reading the UTC tick paths. */
    public static Map<UUID, ZoneId> zones(GeneratorConfig config) {
        Map<UUID, ZoneId> zones = new TreeMap<>();
        config.books().forEach(b -> b.seed().forEach(h -> zones.put(h.securityId(), b.zone())));
        return zones;
    }

    private static List<Holding> seed(Path file) throws IOException {
        List<Holding> holdings = new ArrayList<>();
        try (BufferedReader in = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
            in.readLine(); // security_id,isin,ticker,primary_mic,currency,quantity,seed_price,lot_size,tick_size
            for (String line = in.readLine(); line != null; line = in.readLine()) {
                String[] c = line.split(",");
                holdings.add(new Holding(UUID.fromString(c[0]), new BigDecimal(c[5]), new BigDecimal(c[7]), new BigDecimal(c[8])));
            }
        }
        return List.copyOf(holdings);
    }

    private static Map<String, BigDecimal> decimals(JsonNode node) {
        Map<String, BigDecimal> map = new TreeMap<>();
        node.properties().forEach(e -> map.put(e.getKey(), new BigDecimal(e.getValue().asString())));
        return Map.copyOf(map);
    }
}
