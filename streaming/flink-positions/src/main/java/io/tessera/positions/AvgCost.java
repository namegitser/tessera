package io.tessera.positions;

import java.math.BigDecimal;
import java.math.MathContext;

/**
 * Average-cost position fold over signed quantities (P04 step 7; deep dive §7). Pure, BigDecimal only.
 * cost = Σ q × p over the open quantity (negative for a short), so the average is cost / qty and is
 * positive for longs and shorts. Reducing a position realises (sell price - average) per unit and
 * leaves the average unchanged; a trade that crosses zero closes the old side and opens the rest
 * at the trade price. Realised P&L is gross of commissions (the ABOR books those).
 */
public final class AvgCost {
    static final MathContext MC = MathContext.DECIMAL128;

    /** An open position: quantity, total cost, realised P&L so far. */
    public record Pos(BigDecimal qty, BigDecimal cost, BigDecimal realised) {
        public static Pos flat() {
            return new Pos(BigDecimal.ZERO, BigDecimal.ZERO, BigDecimal.ZERO);
        }

        /** Average cost per unit (null when flat). */
        public BigDecimal average() {
            return qty.signum() == 0 ? null : cost.divide(qty, MC);
        }
    }

    private AvgCost() {}

    public static Pos apply(Pos p, BigDecimal q, BigDecimal price) {
        if (q.signum() == 0) {
            return p;
        }
        if (p.qty().signum() == 0 || p.qty().signum() == q.signum()) { // open or add
            return new Pos(p.qty().add(q), p.cost().add(q.multiply(price, MC)), p.realised());
        }
        BigDecimal avg = p.cost().divide(p.qty(), MC);
        BigDecimal closeQty = q.abs().min(p.qty().abs()).multiply(BigDecimal.valueOf(q.signum()));
        BigDecimal realised = p.realised().add(closeQty.negate().multiply(price.subtract(avg), MC));
        Pos reduced = new Pos(p.qty().add(closeQty), p.cost().add(closeQty.multiply(avg, MC)), realised);
        if (reduced.qty().signum() == 0) {
            reduced = new Pos(BigDecimal.ZERO, BigDecimal.ZERO, realised); // no residual cost dust
        }
        BigDecimal rest = q.subtract(closeQty); // non-zero only if the sign flips
        return rest.signum() == 0 ? reduced : apply(reduced, rest, price);
    }
}
