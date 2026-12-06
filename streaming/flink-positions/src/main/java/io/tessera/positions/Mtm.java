package io.tessera.positions;

import java.math.BigDecimal;
import java.math.MathContext;
import java.math.RoundingMode;
import java.util.Collection;

/**
 * Mark-to-market and book totals (P04 step 11; deep dive §9). Pure, full BigDecimal precision; values
 * are rounded once, to 2 dp HALF_UP (ADR 0007), only when written for display (`display`).
 *   MV = q P;  unrealised = q (P - average cost);
 *   day P&L = q_SOD (P - prev close adj) + Σ today q_i (P - p_i)   [price effect + trading effect]
 *   base (USD) = local / USD-per-local rate of the PREVIOUS fixing (no intraday FX feed).
 */
public final class Mtm {
    static final MathContext MC = MathContext.DECIMAL128;

    /** Book totals in USD (the pnl:{book} Redis hash). */
    public record BookTotals(String bookId, BigDecimal dayPnlBase, BigDecimal unrealisedBase, BigDecimal longMvBase,
            BigDecimal shortMvBase, BigDecimal grossBase, BigDecimal netBase, long asOfEventMillis) {}

    private Mtm() {}

    public static MtmRow mark(PositionSnapshot p, BigDecimal price, long tickMillis) {
        BigDecimal mv = p.qty().multiply(price, MC);
        BigDecimal avg = p.qty().signum() == 0 ? BigDecimal.ZERO : p.cost().divide(p.qty(), MC);
        BigDecimal unrealised = p.qty().signum() == 0 ? BigDecimal.ZERO : mv.subtract(p.cost(), MC);
        BigDecimal day = p.sodQty().multiply(price.subtract(p.prevCloseAdj()), MC);
        for (TradeLeg trade : p.todayTrades()) {
            day = day.add(trade.quantity().multiply(price.subtract(trade.price()), MC), MC);
        }
        BigDecimal fx = p.fxRatePrev();
        return new MtmRow(p.businessDate(), p.bookId(), p.securityId(), p.currency(), p.qty(), avg, price, tickMillis, mv, unrealised,
                day, p.realised(), fx, mv.divide(fx, MC), unrealised.divide(fx, MC), day.divide(fx, MC),
                p.asOfEventMillis(), p.eventsApplied());
    }

    public static BookTotals totals(String bookId, Collection<MtmRow> rows) {
        BigDecimal day = BigDecimal.ZERO, unrealised = BigDecimal.ZERO, longMv = BigDecimal.ZERO,
                shortMv = BigDecimal.ZERO;
        long asOf = 0;
        for (MtmRow r : rows) {
            day = day.add(r.dayPnlBase(), MC);
            unrealised = unrealised.add(r.unrealisedBase(), MC);
            if (r.mvBase().signum() > 0) {
                longMv = longMv.add(r.mvBase(), MC);
            } else {
                shortMv = shortMv.add(r.mvBase(), MC);
            }
            asOf = Math.max(asOf, r.asOfEventMillis());
        }
        return new BookTotals(bookId, day, unrealised, longMv, shortMv, longMv.subtract(shortMv, MC),
                longMv.add(shortMv, MC), asOf);
    }

    /** The one rounding point: 2 dp, HALF_UP, as a plain string (never scientific notation). */
    public static String display(BigDecimal value) {
        return value.setScale(2, RoundingMode.HALF_UP).toPlainString();
    }
}
