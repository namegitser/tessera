package io.tessera.tradegen.io;

import io.tessera.tradegen.core.Prices;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;
import java.util.UUID;
import java.util.zip.GZIPInputStream;

/**
 * Prices from the files the Python tick replayer writes (deep dive §8: ONE bridge implementation;
 * Java reads its output instead of re-implementing it).
 *
 * <ul>
 *   <li>Closes: data/sim/closes.csv (business_date, security_id, close, source).
 *   <li>Intraday: data/sim/paths/&lt;date&gt;.csv.gz (security_id, ts in UTC, price), a 5-second grid.
 * </ul>
 * Only one day's paths are held in memory: the generator replays days in order.
 */
public final class FilePrices implements Prices {
    private final Path pathsDir;
    private final Map<UUID, ZoneId> zones;
    private final Map<UUID, NavigableMap<LocalDate, BigDecimal>> closes = new HashMap<>();
    private LocalDate loadedDay;
    private Map<UUID, Grid> loaded = Map.of();

    /** One security's grid for the loaded day: first timestamp, step, prices in order. */
    private record Grid(Instant first, long stepSeconds, List<BigDecimal> prices) {}

    public FilePrices(Path closesFile, Path pathsDir, Map<UUID, ZoneId> zones) throws IOException {
        this.pathsDir = pathsDir;
        this.zones = Map.copyOf(zones);
        try (BufferedReader in = Files.newBufferedReader(closesFile, StandardCharsets.UTF_8)) {
            in.readLine(); // header
            for (String line = in.readLine(); line != null; line = in.readLine()) {
                String[] c = line.split(",");
                closes.computeIfAbsent(UUID.fromString(c[1]), k -> new TreeMap<>())
                        .put(LocalDate.parse(c[0]), new BigDecimal(c[2])); // from text: exact
            }
        }
    }

    @Override
    public BigDecimal close(UUID securityId, LocalDate date) {
        BigDecimal close = closes.getOrDefault(securityId, new TreeMap<>()).get(date);
        if (close == null) {
            throw new IllegalStateException("no close for " + securityId + " on " + date);
        }
        return close;
    }

    @Override
    public java.util.Optional<BigDecimal> closeIfPresent(UUID securityId, LocalDate date) {
        return java.util.Optional.ofNullable(closes.getOrDefault(securityId, new TreeMap<>()).get(date));
    }

    /** The last grid price at or before {@code time} (market-local) on {@code date}. */
    @Override
    public BigDecimal at(UUID securityId, LocalDate date, LocalTime time) {
        if (!date.equals(loadedDay)) {
            loaded = load(date);
            loadedDay = date;
        }
        Grid path = loaded.get(securityId);
        if (path == null) {
            throw new IllegalStateException("no tick path for " + securityId + " on " + date);
        }
        Instant at = date.atTime(time).atZone(zones.get(securityId)).toInstant();
        long step = (at.getEpochSecond() - path.first().getEpochSecond()) / path.stepSeconds();
        int index = (int) Math.max(0, Math.min(step, path.prices().size() - 1));
        return path.prices().get(index);
    }

    private Map<UUID, Grid> load(LocalDate date) {
        Path file = pathsDir.resolve(date + ".csv.gz");
        Map<UUID, List<BigDecimal>> prices = new HashMap<>();
        Map<UUID, List<Instant>> stamps = new HashMap<>();
        try (BufferedReader in = new BufferedReader(new InputStreamReader(
                new GZIPInputStream(Files.newInputStream(file)), StandardCharsets.UTF_8))) {
            in.readLine(); // header
            for (String line = in.readLine(); line != null; line = in.readLine()) {
                String[] c = line.split(",");
                UUID id = UUID.fromString(c[0]);
                prices.computeIfAbsent(id, k -> new ArrayList<>()).add(new BigDecimal(c[2]));
                List<Instant> s = stamps.computeIfAbsent(id, k -> new ArrayList<>(2));
                if (s.size() < 2) {
                    s.add(Instant.parse(c[1])); // the first two stamps give the grid step
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException("cannot read tick paths " + file + " (run build_path for this date)", e);
        }
        Map<UUID, Grid> paths = new HashMap<>();
        prices.forEach((id, p) -> {
            List<Instant> s = stamps.get(id);
            long step = s.get(1).getEpochSecond() - s.get(0).getEpochSecond();
            paths.put(id, new Grid(s.get(0), step, p));
        });
        return paths;
    }
}
