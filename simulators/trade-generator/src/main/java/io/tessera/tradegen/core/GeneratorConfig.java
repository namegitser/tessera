package io.tessera.tradegen.core;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;

/**
 * Everything the generator's output depends on besides prices (sim.yaml, P01 "Generator
 * configuration"). Rates are BigDecimal parsed from strings, so configuration never passes
 * through a float.
 *
 * @param commission per-execution commission by currency, e.g. USD 20.00
 * @param feeRate    fees as a fraction of principal by currency (exchange/regulatory fees)
 * @param faults     injected-fault rates (session 3B); the core applies them from its own stream
 */
public record GeneratorConfig(
        long masterSeed,
        String fundId,
        LocalDate seedDate,
        List<Book> books,
        Strategy strategy,
        Execution execution,
        Map<String, BigDecimal> commission,
        Map<String, BigDecimal> feeRate,
        BigDecimal cancelRate,
        Faults faults) {

    /** Rebalance band and momentum per deep dive §7; noise = probability of a random order. */
    public record Strategy(int rebalanceBandBp, int momentumLookbackDays, BigDecimal noiseOrderProb) {}

    /** Fills per order are uniform on [minFills, maxFills]; slippage is an integer bp draw. */
    public record Execution(int minFills, int maxFills, int slippageSdBp) {}

    /**
     * Fault rates per NEW trade (blueprint §3.6 defaults: 0.01, 0.02, 0.001). Zero = no faults.
     */
    public record Faults(BigDecimal lateTrade, BigDecimal amend, BigDecimal duplicateEvent) {
        public static final Faults NONE = new Faults(BigDecimal.ZERO, BigDecimal.ZERO, BigDecimal.ZERO);
    }
}
