package io.tessera.tradegen.core;

import io.tessera.tradegen.core.TradeEvent.Side;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;

/** Which sides an order becomes, given the position it trades against (P01 "Sides"). */
public final class Sides {
    private Sides() {}

    /** One leg of an order: a side and a positive quantity. */
    public record Leg(Side side, BigDecimal quantity) {}

    /**
     * Buying first covers any short, then buys; selling first sells what is owned, then (only if
     * the book may go short) sells short. Long 100, sell 300 -> SELL 100 + SHORT_SELL 200; in a
     * long-only book the same order is capped at SELL 100. Zero-quantity legs are left out.
     * (Brokers require every sell to be marked long or short; design addition.)
     */
    public static List<Leg> legs(boolean buy, BigDecimal quantity, BigDecimal held, boolean shortsAllowed) {
        List<Leg> legs = new ArrayList<>(2);
        if (buy) {
            BigDecimal cover = held.signum() < 0 ? quantity.min(held.negate()) : BigDecimal.ZERO;
            add(legs, Side.BUY_TO_COVER, cover);
            add(legs, Side.BUY, quantity.subtract(cover));
        } else {
            BigDecimal sell = held.signum() > 0 ? quantity.min(held) : BigDecimal.ZERO;
            add(legs, Side.SELL, sell);
            if (shortsAllowed) {
                add(legs, Side.SHORT_SELL, quantity.subtract(sell));
            }
        }
        return List.copyOf(legs);
    }

    private static void add(List<Leg> legs, Side side, BigDecimal quantity) {
        if (quantity.signum() > 0) {
            legs.add(new Leg(side, quantity));
        }
    }
}
