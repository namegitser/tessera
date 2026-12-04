package io.tessera.tradegen.core;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.util.List;
import java.util.random.RandomGeneratorFactory;
import net.jqwik.api.Assume;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;
import net.jqwik.api.constraints.LongRange;

/** Property spec for order splitting (P01 step 12, `fillsSumToOrderQuantity`). */
class ExecutionModelProperties {

    @Property(tries = 2000)
    void fillsSumToOrderQuantity(
            @ForAll @IntRange(min = 1, max = 100_000) int lots,
            @ForAll @IntRange(min = 1, max = 5) int fills,
            @ForAll @LongRange(min = 1, max = 100) long lotSize,
            @ForAll long seed) {
        Assume.that(fills <= lots); // cannot split 2 lots into 3 positive fills
        BigDecimal lot = BigDecimal.valueOf(lotSize);
        BigDecimal quantity = lot.multiply(BigDecimal.valueOf(lots));

        List<BigDecimal> parts = ExecutionModel.splitQuantity(
                quantity, lot, fills, RandomGeneratorFactory.of("L64X128MixRandom").create(seed));

        assertThat(parts).hasSize(fills);
        assertThat(parts.stream().reduce(BigDecimal.ZERO, BigDecimal::add)).isEqualByComparingTo(quantity);
        assertThat(parts).allSatisfy(p -> {
            assertThat(p.signum()).isPositive();
            assertThat(p.remainder(lot).signum()).isZero(); // whole lots only
        });
    }

    @Property(tries = 2000)
    void fillPricesAreOnTheTickGrid(
            @ForAll @IntRange(min = 1, max = 5_000_000) int pathCents,
            @ForAll @IntRange(min = -50, max = 50) int slippageBp,
            @ForAll("ticks") BigDecimal tick) {
        BigDecimal price = ExecutionModel.fillPrice(BigDecimal.valueOf(pathCents, 2), slippageBp, tick);
        assertThat(price.remainder(tick).signum()).isZero();
        assertThat(price.signum()).isNotNegative();
    }

    @net.jqwik.api.Provide
    net.jqwik.api.Arbitrary<BigDecimal> ticks() {
        return net.jqwik.api.Arbitraries.of(new BigDecimal("0.01"), new BigDecimal("0.05"), new BigDecimal("0.10"));
    }
}
