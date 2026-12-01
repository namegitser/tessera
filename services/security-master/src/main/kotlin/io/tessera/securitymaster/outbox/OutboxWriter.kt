package io.tessera.securitymaster.outbox

import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.stereotype.Component
import org.springframework.transaction.annotation.Propagation
import org.springframework.transaction.annotation.Transactional
import tools.jackson.databind.json.JsonMapper
import java.util.UUID

/**
 * Writes one outbox row holding the security's FULL current state (never a delta), in the
 * caller's transaction (P01 deep dive §4). The change and its outbox row therefore commit or
 * roll back together; the relay publishes the row to `reference.securities.v1` afterwards.
 * The payload follows contracts/avro/reference/security_state.v1.avsc field for field.
 */
@Component
class OutboxWriter(
    private val jdbc: JdbcClient,
) {
    private val json = JsonMapper.builder().build()

    @Transactional(propagation = Propagation.MANDATORY) // must run inside the change's transaction
    fun write(
        securityId: UUID,
        eventType: String,
    ) {
        val state =
            jdbc
                .sql(
                    """
                    SELECT s.status, s.current_version, v.valid_from, v.recorded_at, v.name, v.asset_class,
                           v.security_type, v.currency, v.primary_mic, v.country_of_risk, v.issuer_lei,
                           v.lot_size, v.tick_size
                      FROM security s
                      JOIN security_version v ON v.security_id = s.security_id AND v.version = s.current_version
                     WHERE s.security_id = :id
                    """,
                ).param("id", securityId)
                .query { rs, _ ->
                    linkedMapOf<String, Any?>(
                        "security_id" to securityId.toString(),
                        "version" to rs.getInt("current_version"),
                        "status" to rs.getString("status"),
                        "valid_from" to rs.getString("valid_from"),
                        "recorded_at" to rs.getTimestamp("recorded_at").toInstant().toEpochMilli(),
                        "name" to rs.getString("name"),
                        "asset_class" to rs.getString("asset_class"),
                        "security_type" to rs.getString("security_type"),
                        "currency" to rs.getString("currency")?.trim(),
                        "primary_mic" to rs.getString("primary_mic"),
                        "country_of_risk" to rs.getString("country_of_risk")?.trim(),
                        "issuer_lei" to rs.getString("issuer_lei")?.trim(),
                        // Decimals travel as strings in JSON: a JSON number would become a double.
                        "lot_size" to rs.getBigDecimal("lot_size").toPlainString(),
                        "tick_size" to rs.getBigDecimal("tick_size").toPlainString(),
                    )
                }.single()
        state["identifiers"] =
            jdbc
                .sql(
                    """
                    SELECT id_type, id_value, mic, valid_from, valid_to FROM security_xref
                     WHERE security_id = :id ORDER BY id_type, id_value, valid_from
                    """,
                ).param("id", securityId)
                .query { rs, _ ->
                    mapOf(
                        "id_type" to rs.getString("id_type"),
                        "id_value" to rs.getString("id_value"),
                        "mic" to rs.getString("mic"),
                        "valid_from" to rs.getString("valid_from"),
                        "valid_to" to rs.getString("valid_to"),
                    )
                }.list()
        jdbc
            .sql(
                """
                INSERT INTO outbox (aggregate_id, aggregate_version, event_type, payload)
                VALUES (:id, :version, :type, :payload::jsonb)
                """,
            ).param("id", securityId)
            .param("version", state["version"])
            .param("type", eventType)
            .param("payload", json.writeValueAsString(state))
            .update()
    }
}
