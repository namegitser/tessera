package io.tessera.securitymaster.golden

import io.tessera.securitymaster.outbox.OutboxWriter
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import java.time.LocalDate
import java.util.UUID

/**
 * Golden-source evaluation (P01 deep dive §3). Every vendor value is kept in
 * attribute_observation; `source_rank` (lower wins, 0 = MANUAL steward override) picks the
 * winner; a changed winner writes a new SCD2 version and an outbox row, all in one transaction.
 */
@Service
class GoldenSourceService(
    private val jdbc: JdbcClient,
    private val outbox: OutboxWriter,
) {
    @Transactional
    fun observe(
        securityId: UUID,
        attribute: String,
        source: String,
        value: String,
        asOf: LocalDate,
    ) {
        val column = COLUMNS[attribute] ?: throw IllegalArgumentException("attribute '$attribute' is not ranked")

        // Serialise writers per security: a second change waits here until the first commits.
        val currentVersion =
            jdbc
                .sql("SELECT current_version FROM security WHERE security_id = :id FOR UPDATE")
                .param("id", securityId)
                .query(Int::class.java)
                .optional()
                .orElseThrow { IllegalArgumentException("no security $securityId") }

        // 1. Store the observation (winner flags are recomputed below).
        jdbc
            .sql(
                """
                INSERT INTO attribute_observation (security_id, attribute, source, value, as_of_date)
                VALUES (:id, :attribute, :source, :value, :asOf)
                """,
            ).param("id", securityId)
            .param("attribute", attribute)
            .param("source", source)
            .param("value", value)
            .param("asOf", asOf)
            .update()

        // 2-3. Latest observation per source, ranked: lower rank, then newer as_of_date, then source name.
        val winner =
            jdbc
                .sql(
                    """
                    SELECT DISTINCT ON (o.source) o.obs_id, o.value, o.source, o.as_of_date,
                           COALESCE(r.rank, 999) AS rank
                      FROM attribute_observation o
                      LEFT JOIN source_rank r ON r.attribute = o.attribute AND r.source = o.source
                     WHERE o.security_id = :id AND o.attribute = :attribute
                     ORDER BY o.source, o.as_of_date DESC, o.obs_id DESC
                    """,
                ).param("id", securityId)
                .param("attribute", attribute)
                .query {
                    rs,
                    _,
                    ->
                    Candidate(
                        rs.getLong("obs_id"),
                        rs.getString("value"),
                        rs.getString("source"),
                        rs.getInt("rank"),
                        rs.getObject("as_of_date", LocalDate::class.java),
                    )
                }.list()
                .sortedWith(compareBy<Candidate> { it.rank }.thenByDescending { it.asOf }.thenBy { it.source })
                .first()

        // 4. Mark the winner; every other observation of this attribute is a loser, kept for audit.
        jdbc
            .sql(
                """
                UPDATE attribute_observation SET is_winner = (obs_id = :winner)
                 WHERE security_id = :id AND attribute = :attribute
                """,
            ).param("winner", winner.obsId)
            .param("id", securityId)
            .param("attribute", attribute)
            .update()

        // 5. Does the golden value differ from the open version's?
        val open =
            jdbc
                .sql("SELECT valid_from, $column AS value FROM security_version WHERE security_id = :id AND valid_to IS NULL")
                .param("id", securityId)
                .query { rs, _ -> rs.getObject("valid_from", LocalDate::class.java) to rs.getString("value") }
                .single()
        if (open.second == winner.value) return

        val effective = winner.asOf
        val next = currentVersion + 1
        when {
            effective < open.first -> {
                // Backdated: would need splitting existing versions. A steward decides; history is not rewritten.
                jdbc
                    .sql(
                        """
                        INSERT INTO data_ops_task (task_id, security_id, kind, payload)
                        VALUES (:task, :id, 'BACKDATED_CHANGE', jsonb_build_object('attribute', :attribute,
                                'value', :value, 'source', :source, 'as_of', :asOf::text))
                        """,
                    ).param("task", UUID.randomUUID())
                    .param("id", securityId)
                    .param("attribute", attribute)
                    .param("value", winner.value)
                    .param("source", winner.source)
                    .param("asOf", effective)
                    .update()
                return
            }
            effective == open.first -> {
                // Same-day correction (design addition): a zero-length version is impossible, so the
                // open version is replaced and renumbered; the old value survives in observations.
                jdbc
                    .sql(
                        """
                        UPDATE security_version SET version = :next, $column = :value, recorded_at = now()
                         WHERE security_id = :id AND valid_to IS NULL
                        """,
                    ).param("next", next)
                    .param("value", winner.value)
                    .param("id", securityId)
                    .update()
            }
            else -> {
                // Normal SCD2 change: close the open version, open a copy with the new value.
                jdbc
                    .sql("UPDATE security_version SET valid_to = :eff WHERE security_id = :id AND valid_to IS NULL")
                    .param("eff", effective)
                    .param("id", securityId)
                    .update()
                jdbc
                    .sql(
                        """
                        INSERT INTO security_version (security_id, version, valid_from, name, asset_class, security_type,
                               currency, primary_mic, country_of_risk, issuer_lei, lot_size, tick_size)
                        SELECT security_id, :next, :eff, name, asset_class, security_type,
                               currency, primary_mic, country_of_risk, issuer_lei, lot_size, tick_size
                          FROM security_version WHERE security_id = :id AND version = :prev
                        """,
                    ).param("next", next)
                    .param("eff", effective)
                    .param("id", securityId)
                    .param("prev", currentVersion)
                    .update()
                jdbc
                    .sql("UPDATE security_version SET $column = :value WHERE security_id = :id AND version = :next")
                    .param("value", winner.value)
                    .param("id", securityId)
                    .param("next", next)
                    .update()
            }
        }
        jdbc
            .sql("UPDATE security SET current_version = :next WHERE security_id = :id")
            .param("next", next)
            .param("id", securityId)
            .update()
        outbox.write(securityId, "SecurityChanged")
    }

    private data class Candidate(
        val obsId: Long,
        val value: String,
        val source: String,
        val rank: Int,
        val asOf: LocalDate,
    )

    private companion object {
        /** Ranked attributes and their security_version column (a whitelist: never interpolate input). */
        val COLUMNS =
            mapOf(
                "name" to "name",
                "security_type" to "security_type",
                "primary_mic" to "primary_mic",
                "country_of_risk" to "country_of_risk",
            )
    }
}
