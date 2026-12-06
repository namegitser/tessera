package io.tessera.positions;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.LocalDate;
import org.apache.avro.Conversions;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;

/**
 * Avro GenericRecord -> the job's records. A plain GenericDatumReader leaves logical types raw
 * (decimal = bytes, uuid/enum = Utf8, date = int, timestamp = long), so they are converted here,
 * once: decimals become BigDecimal with the schema's scale, never a double.
 */
public final class AvroDecoders {
    private static final Conversions.DecimalConversion DECIMAL = new Conversions.DecimalConversion();

    private AvroDecoders() {}

    static String text(GenericRecord r, String field) {
        Object v = r.get(field);
        return v == null ? null : v.toString();
    }

    static BigDecimal decimal(GenericRecord r, String field) {
        Object v = r.get(field);
        if (v == null || v instanceof BigDecimal) {
            return (BigDecimal) v;
        }
        Schema schema = r.getSchema().getField(field).schema();
        return DECIMAL.fromBytes(((ByteBuffer) v).duplicate(), schema, schema.getLogicalType());
    }

    public static TradeEvent trade(GenericRecord r) {
        return new TradeEvent(
                text(r, "event_id"), text(r, "trade_id"), text(r, "event_type"), (Integer) r.get("version"),
                text(r, "fund_id"), text(r, "book_id"), text(r, "security_id"), text(r, "side"),
                decimal(r, "quantity"), decimal(r, "price"), decimal(r, "commission"), decimal(r, "fees"),
                text(r, "trade_currency"), LocalDate.ofEpochDay((Integer) r.get("trade_date")),
                (Long) r.get("event_time"), text(r, "order_id"));
    }

    public static Tick tick(GenericRecord r) {
        Object close = r.get("is_close");
        return new Tick(text(r, "security_id"), (Long) r.get("ts"), decimal(r, "price"), text(r, "currency"),
                (Long) r.get("seq"), close != null && (Boolean) close);
    }

    public static SodPosition sod(GenericRecord r) {
        return new SodPosition(LocalDate.ofEpochDay((Integer) r.get("business_date")), text(r, "book_id"),
                text(r, "security_id"), decimal(r, "sod_quantity"), decimal(r, "sod_avg_cost"),
                decimal(r, "prev_close_adj"), decimal(r, "fx_rate_prev"), text(r, "currency"));
    }

    public static SecurityRef security(GenericRecord r) {
        return new SecurityRef(text(r, "security_id"), (Integer) r.get("version"), text(r, "status"),
                text(r, "currency"), text(r, "primary_mic"), text(r, "asset_class"),
                decimal(r, "lot_size"), decimal(r, "tick_size"));
    }
}
