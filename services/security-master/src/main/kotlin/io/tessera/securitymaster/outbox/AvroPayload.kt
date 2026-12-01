package io.tessera.securitymaster.outbox

import org.apache.avro.LogicalTypes
import org.apache.avro.Schema
import org.apache.avro.generic.GenericData
import tools.jackson.databind.JsonNode
import java.math.BigDecimal
import java.nio.ByteBuffer
import java.time.LocalDate

/**
 * Turns an outbox JSON payload into an Avro record, walking the Avro schema field by field.
 * The outbox stores plain JSON (readable in psql); Avro needs typed values:
 *  - date        -> days since 1970-01-01 (int)
 *  - decimal     -> the unscaled integer's bytes at the schema's scale (JSON carried a string)
 *  - enum        -> an EnumSymbol
 *  - ["null", T] -> null, or the value converted as T
 * Anything the schema does not expect fails loudly instead of being guessed.
 */
object AvroPayload {
    fun toRecord(
        schema: Schema,
        node: JsonNode,
    ): GenericData.Record {
        val record = GenericData.Record(schema)
        for (field in schema.fields) {
            record.put(field.name(), value(field.schema(), node.get(field.name()), field.name()))
        }
        return record
    }

    private fun value(
        schema: Schema,
        node: JsonNode?,
        path: String,
    ): Any? {
        if (schema.type == Schema.Type.UNION) {
            if (node == null || node.isNull) return null
            return value(schema.types.first { it.type != Schema.Type.NULL }, node, path)
        }
        requireNotNull(node) { "missing value for non-null field '$path'" }
        val logical = schema.logicalType
        return when (schema.type) {
            Schema.Type.RECORD -> toRecord(schema, node)
            Schema.Type.ARRAY -> (0 until node.size()).map { value(schema.elementType, node.get(it), "$path[$it]") }
            Schema.Type.ENUM -> GenericData.EnumSymbol(schema, node.asString())
            Schema.Type.STRING -> node.asString()
            Schema.Type.INT ->
                if (logical is LogicalTypes.Date) LocalDate.parse(node.asString()).toEpochDay().toInt() else node.asInt()
            Schema.Type.LONG -> node.asLong()
            Schema.Type.BYTES -> {
                val decimal = logical as? LogicalTypes.Decimal ?: error("'$path': plain bytes not supported")
                // setScale without a rounding mode throws if digits would be lost: never round money.
                ByteBuffer.wrap(BigDecimal(node.asString()).setScale(decimal.scale).unscaledValue().toByteArray())
            }
            else -> error("'$path': Avro type ${schema.type} not supported")
        }
    }
}
