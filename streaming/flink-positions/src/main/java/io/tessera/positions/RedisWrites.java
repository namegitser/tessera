package io.tessera.positions;

import java.math.BigDecimal;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * The Redis key design of P04 ("Redis key design"): pos:{book} -> security -> JSON row,
 * pnl:{book} -> totals, tick:<security> -> latest price. {book} is a Redis Cluster hash tag, so one
 * book's keys share a slot and one MULTI/EXEC can update them together on ElastiCache. Every value
 * is an overwrite of the latest state (idempotent under replay); decimals are rounded once (Mtm).
 */
public final class RedisWrites {
    private RedisWrites() {}

    public static RedisWrite position(MtmRow r) {
        String json = "{"
                + field("qty", r.qty().toPlainString()) + ","
                + field("avg_cost", r.avgCost().toPlainString()) + ","
                + field("last_price", r.lastPrice().toPlainString()) + ","
                + field("mv_local", Mtm.display(r.mvLocal())) + ","
                + field("ccy", r.currency()) + ","
                + field("unrl_pnl_local", Mtm.display(r.unrealisedLocal())) + ","
                + field("day_pnl_local", Mtm.display(r.dayPnlLocal())) + ","
                + field("mv_base", Mtm.display(r.mvBase())) + ","
                + field("as_of_event_ts", Long.toString(r.asOfEventMillis())) + ","
                // Readers must know this cost is the IBOR's average cost, not the ABOR's FIFO lots.
                + field("cost_basis", "AVG_COST")
                + "}";
        return new RedisWrite("pos:{" + r.bookId() + "}", Map.of(r.securityId(), json), r.asOfEventMillis());
    }

    public static RedisWrite book(Mtm.BookTotals t) {
        Map<String, String> fields = new LinkedHashMap<>();
        fields.put("day_pnl_base", Mtm.display(t.dayPnlBase()));
        fields.put("unrl_pnl_base", Mtm.display(t.unrealisedBase()));
        fields.put("long_mv_base", Mtm.display(t.longMvBase()));
        fields.put("short_mv_base", Mtm.display(t.shortMvBase()));
        fields.put("gross_base", Mtm.display(t.grossBase()));
        fields.put("net_base", Mtm.display(t.netBase()));
        fields.put("as_of_event_ts", Long.toString(t.asOfEventMillis()));
        return new RedisWrite("pnl:{" + t.bookId() + "}", fields);
    }

    public static RedisWrite tick(Tick t) {
        Map<String, String> fields = new LinkedHashMap<>();
        fields.put("price", t.price().stripTrailingZeros().toPlainString());
        fields.put("ccy", t.currency());
        fields.put("event_time", Long.toString(t.tsMillis()));
        fields.put("seq", Long.toString(t.seq()));
        return new RedisWrite("tick:" + t.securityId(), fields);
    }

    /** A JSON "name":"value" pair; values here are numbers, ISO codes or ids (no escaping needed). */
    private static String field(String name, String value) {
        return "\"" + name + "\":\"" + value + "\"";
    }

    static BigDecimal parse(String plain) {
        return new BigDecimal(plain);
    }
}
