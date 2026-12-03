package io.tessera.tradegen.core;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;
import java.util.random.RandomGenerator;

/** How one order becomes 1..n executions (deep dive §7, "Execution model"). */
public final class ExecutionModel {
    private ExecutionModel() {}

    /**
     * Splits {@code quantity} (a whole number of lots) into {@code fills} positive whole-lot
     * quantities that sum to exactly {@code quantity}: no rounding, nothing lost.
     *
     * <p>Method: pick {@code fills - 1} distinct cut points among 1..lots-1 and take the gaps
     * between 0, the sorted cuts and lots. Every gap is at least one lot, and the gaps add up to
     * exactly the total, because they tile the interval [0, lots].
     */
    public static List<BigDecimal> splitQuantity(BigDecimal quantity, BigDecimal lot, int fills, RandomGenerator rng) {
        long lots = quantity.divide(lot, 0, RoundingMode.UNNECESSARY).longValueExact(); // throws if not whole lots
        if (fills < 1 || fills > lots) {
            throw new IllegalArgumentException("cannot split " + lots + " lots into " + fills + " fills");
        }
        TreeSet<Long> cuts = new TreeSet<>();
        while (cuts.size() < fills - 1) {
            cuts.add(rng.nextLong(1, lots)); // uniform on [1, lots)
        }
        List<BigDecimal> parts = new ArrayList<>(fills);
        long previous = 0;
        for (long cut : cuts) {
            parts.add(lot.multiply(BigDecimal.valueOf(cut - previous)));
            previous = cut;
        }
        parts.add(lot.multiply(BigDecimal.valueOf(lots - previous)));
        return parts;
    }

    /**
     * Fill price: the path price moved by {@code slippageBp} basis points, rounded to the tick.
     * The slippage is an integer drawn from a rounded normal, so no float enters the price.
     */
    public static BigDecimal fillPrice(BigDecimal pathPrice, long slippageBp, BigDecimal tickSize) {
        BigDecimal moved = pathPrice.multiply(BigDecimal.ONE.add(BigDecimal.valueOf(slippageBp, 4))); // s bp = s / 10,000
        return moved.divide(tickSize, 0, RoundingMode.HALF_EVEN).multiply(tickSize);
    }
}
