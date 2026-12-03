package io.tessera.tradegen.emit;

import io.tessera.tradegen.core.TradeEvent;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import org.apache.avro.Conversions;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;

/**
 * TradeEvent -> Avro record of contracts/avro/trading/trade_event.v1.avsc (read from the classpath,
 * the same file the contract test checks). Decimals are set to the schema's scale (10) first: a
 * price parsed as "112" has scale 0, and Avro would reject it (P01 pitfall "BigDecimal scale").
 */
public final class TradeEventAvro {
    public static final Schema SCHEMA = load();
    private static final Conversions.DecimalConversion DECIMALS = new Conversions.DecimalConversion();

    private TradeEventAvro() {}

    public static GenericRecord toRecord(TradeEvent e) {
        GenericData.Record r = new GenericData.Record(SCHEMA);
        r.put("event_id", e.eventId().toString());
        r.put("trade_id", e.tradeId());
        r.put("event_type", new GenericData.EnumSymbol(SCHEMA.getField("event_type").schema(), e.eventType().name()));
        r.put("version", e.version());
        r.put("fund_id", e.fundId());
        r.put("book_id", e.bookId());
        r.put("security_id", e.securityId().toString());
        r.put("side", new GenericData.EnumSymbol(SCHEMA.getField("side").schema(), e.side().name()));
        r.put("quantity", decimal("quantity", e.quantity()));
        r.put("price", decimal("price", e.price()));
        r.put("trade_currency", e.tradeCurrency());
        r.put("settle_currency", e.settleCurrency());
        r.put("trade_date", (int) e.tradeDate().toEpochDay()); // Avro date = days since 1970-01-01
        r.put("settle_date", (int) e.settleDate().toEpochDay());
        r.put("commission", decimal("commission", e.commission()));
        r.put("fees", decimal("fees", e.fees()));
        r.put("counterparty_id", e.counterpartyId());
        r.put("event_time", e.eventTime().toEpochMilli()); // timestamp-millis, UTC
        r.put("order_id", e.orderId());
        return r;
    }

    /** The unscaled integer's bytes at the schema's scale; setScale without rounding throws, never rounds. */
    private static Object decimal(String field, BigDecimal value) {
        Schema schema = SCHEMA.getField(field).schema();
        LogicalTypes.Decimal type = (LogicalTypes.Decimal) schema.getLogicalType();
        return DECIMALS.toBytes(value.setScale(type.getScale()), schema, type);
    }

    private static Schema load() {
        try (InputStream in = TradeEventAvro.class.getResourceAsStream("/trading/trade_event.v1.avsc")) {
            return new Schema.Parser().parse(in);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
