package io.tessera.securitymaster.persistence

import io.tessera.securitymaster.resolve.IdentifierRef
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.stereotype.Repository
import org.springframework.transaction.annotation.Transactional
import java.math.BigDecimal
import java.time.LocalDate
import java.util.UUID

/** A brand-new security with everything written in its creating transaction. */
data class NewSecurity(
    val securityId: UUID,
    val status: String, // PENDING (resolved) or ACTIVE (steward create)
    val validFrom: LocalDate,
    val name: String,
    val assetClass: String?,
    val securityType: String?,
    val currency: String? = null,
    val primaryMic: String? = null,
    val xrefs: List<IdentifierRef>,
    val observations: Map<String, String>, // attribute -> value, all from one source
    val observationSource: String,
    val taskKinds: List<String>,
    val taskPayload: String,
)

data class VersionRow(
    val version: Int,
    val validFrom: LocalDate,
    val validTo: LocalDate?,
    val name: String,
    val assetClass: String?,
    val securityType: String?,
    val currency: String?,
    val primaryMic: String?,
    val lotSize: BigDecimal,
    val tickSize: BigDecimal,
)

data class XrefRow(
    val idType: String,
    val idValue: String,
    val mic: String,
    val validFrom: LocalDate,
    val validTo: LocalDate?,
    val source: String,
)

/** Plain SQL over the secmaster schema (V1__init.sql). Intervals are half-open [from, to). */
@Repository
class SecurityRepository(
    private val jdbc: JdbcClient,
) {
    /** The security an identifier pointed to on `asOf`; the exclusion constraint allows at most one. */
    fun findByIdentifier(
        ref: IdentifierRef,
        asOf: LocalDate,
    ): UUID? =
        jdbc
            .sql(
                """
                SELECT security_id FROM security_xref
                 WHERE id_type = :type AND id_value = :value AND mic = :mic
                   AND valid_from <= :asOf AND (valid_to IS NULL OR :asOf < valid_to)
                """,
            ).param("type", ref.type.name)
            .param("value", ref.value)
            .param("mic", ref.mic)
            .param("asOf", asOf)
            .query(UUID::class.java)
            .optional()
            .orElse(null)

    fun status(id: UUID): String? =
        jdbc
            .sql("SELECT status FROM security WHERE security_id = :id")
            .param("id", id)
            .query(String::class.java)
            .optional()
            .orElse(null)

    /**
     * Creates the security, version 1, identifiers, observations and steward tasks. Runs inside
     * the caller's transaction, which also writes the outbox row. Returns false if the id
     * already existed: a concurrent create of the same identifier won the race (same
     * deterministic id), and nothing is written.
     */
    @Transactional
    fun create(s: NewSecurity): Boolean {
        val inserted =
            jdbc
                .sql(
                    """
                    INSERT INTO security (security_id, status, current_version)
                    VALUES (:id, :status, 1) ON CONFLICT (security_id) DO NOTHING
                    """,
                ).param("id", s.securityId)
                .param("status", s.status)
                .update()
        if (inserted == 0) return false

        jdbc
            .sql(
                """
                INSERT INTO security_version
                    (security_id, version, valid_from, name, asset_class, security_type, currency, primary_mic)
                VALUES (:id, 1, :from, :name, :assetClass, :securityType, :currency, :primaryMic)
                """,
            ).param("id", s.securityId)
            .param("from", s.validFrom)
            .param("name", s.name)
            .param("assetClass", s.assetClass)
            .param("securityType", s.securityType)
            .param("currency", s.currency)
            .param("primaryMic", s.primaryMic)
            .update()

        for (x in s.xrefs) {
            jdbc
                .sql(
                    """
                    INSERT INTO security_xref (security_id, id_type, id_value, mic, valid_from, source)
                    VALUES (:id, :type, :value, :mic, :from, :source)
                    """,
                ).param("id", s.securityId)
                .param("type", x.type.name)
                .param("value", x.value)
                .param("mic", x.mic)
                .param("from", s.validFrom)
                .param("source", s.observationSource)
                .update()
        }
        for ((attribute, value) in s.observations) {
            jdbc
                .sql(
                    """
                    INSERT INTO attribute_observation (security_id, attribute, source, value, as_of_date, is_winner)
                    VALUES (:id, :attribute, :source, :value, :asOf, true)
                    """,
                ).param("id", s.securityId)
                .param("attribute", attribute)
                .param("source", s.observationSource)
                .param("value", value)
                .param("asOf", s.validFrom)
                .update()
        }
        for (kind in s.taskKinds) {
            jdbc
                .sql(
                    "INSERT INTO data_ops_task (task_id, security_id, kind, payload) VALUES (:task, :id, :kind, :payload::jsonb)",
                ).param("task", UUID.randomUUID())
                .param("id", s.securityId)
                .param("kind", kind)
                .param("payload", s.taskPayload)
                .update()
        }
        return true
    }

    /** The version valid on `asOf`, or null. */
    fun versionAsOf(
        id: UUID,
        asOf: LocalDate,
    ): VersionRow? = versions(id, "AND valid_from <= :asOf AND (valid_to IS NULL OR :asOf < valid_to)", asOf).firstOrNull()

    fun allVersions(id: UUID): List<VersionRow> = versions(id, "", null)

    private fun versions(
        id: UUID,
        filter: String,
        asOf: LocalDate?,
    ): List<VersionRow> {
        var spec =
            jdbc
                .sql(
                    """
                    SELECT version, valid_from, valid_to, name, asset_class, security_type, currency, primary_mic,
                           lot_size, tick_size
                      FROM security_version WHERE security_id = :id $filter ORDER BY version
                    """,
                ).param("id", id)
        if (asOf != null) spec = spec.param("asOf", asOf)
        return spec
            .query { rs, _ ->
                VersionRow(
                    version = rs.getInt("version"),
                    validFrom = rs.getObject("valid_from", LocalDate::class.java),
                    validTo = rs.getObject("valid_to", LocalDate::class.java),
                    name = rs.getString("name"),
                    assetClass = rs.getString("asset_class"),
                    securityType = rs.getString("security_type"),
                    currency = rs.getString("currency"),
                    primaryMic = rs.getString("primary_mic"),
                    lotSize = rs.getBigDecimal("lot_size"),
                    tickSize = rs.getBigDecimal("tick_size"),
                )
            }.list()
    }

    /** Identifiers of a security; with `asOf`, only those valid on that date. */
    fun xrefs(
        id: UUID,
        asOf: LocalDate? = null,
    ): List<XrefRow> {
        val filter = if (asOf == null) "" else "AND valid_from <= :asOf AND (valid_to IS NULL OR :asOf < valid_to)"
        var spec =
            jdbc
                .sql(
                    """
                    SELECT id_type, id_value, mic, valid_from, valid_to, source
                      FROM security_xref WHERE security_id = :id $filter ORDER BY id_type, valid_from
                    """,
                ).param("id", id)
        if (asOf != null) spec = spec.param("asOf", asOf)
        return spec
            .query { rs, _ ->
                XrefRow(
                    idType = rs.getString("id_type"),
                    idValue = rs.getString("id_value"),
                    mic = rs.getString("mic"),
                    validFrom = rs.getObject("valid_from", LocalDate::class.java),
                    validTo = rs.getObject("valid_to", LocalDate::class.java),
                    source = rs.getString("source"),
                )
            }.list()
    }

    fun exists(id: UUID): Boolean = status(id) != null
}
