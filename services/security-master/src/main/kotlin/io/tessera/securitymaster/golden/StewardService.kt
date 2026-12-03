package io.tessera.securitymaster.golden

import io.tessera.securitymaster.domain.IdType
import io.tessera.securitymaster.domain.SecurityIds
import io.tessera.securitymaster.outbox.OutboxWriter
import io.tessera.securitymaster.persistence.NewSecurity
import io.tessera.securitymaster.persistence.SecurityRepository
import io.tessera.securitymaster.resolve.IdentifierRef
import org.springframework.dao.DataIntegrityViolationException
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import org.springframework.transaction.support.TransactionTemplate
import java.time.LocalDate
import java.util.UUID

/** What a data steward submits to create a security directly (POST /securities). */
data class StewardCreate(
    val name: String,
    val source: String = "MANUAL",
    val securityType: String? = null,
    val assetClass: String? = null,
    val currency: String? = null,
    val primaryMic: String? = null,
    val validFrom: LocalDate,
    val identifiers: List<IdentifierRef>,
)

/** An identifier is already mapped to a security on that date (API maps it to 409). */
class IdentifierConflictException(
    message: String,
) : RuntimeException(message)

/** What a steward supplies to activate a PENDING security (POST /securities/{id}/activate). */
data class Activation(
    val currency: String,
    val primaryMic: String,
    val ticker: String?,
    val validFrom: LocalDate,
)

/** The security's state does not allow this activation (API maps it to 409). */
class ActivationConflictException(
    message: String,
) : RuntimeException(message)

@Service
class StewardService(
    private val repo: SecurityRepository,
    private val outbox: OutboxWriter,
    private val tx: TransactionTemplate,
    private val jdbc: JdbcClient,
    private val golden: GoldenSourceService,
) {
    /**
     * Activation (P01 "Activation"): the steward completes currency and primary MIC (and optionally
     * the exchange ticker), and the security becomes ACTIVE. One transaction, ONE new SCD2 version,
     * ONE outbox event, so consumers that keep the highest version always see the status change.
     * Repeating the same activation is a no-op. Returns the status, or null if the id is unknown.
     */
    @Transactional
    fun activate(
        id: UUID,
        req: Activation,
    ): String? {
        require(Regex("^[A-Z]{3}$").matches(req.currency)) { "currency must be ISO 4217" }
        require(Regex("^[A-Z0-9]{4}$").matches(req.primaryMic)) { "primary_mic must be an ISO 10383 MIC" }
        val ticker = req.ticker?.let { IdentifierRef(IdType.TICKER, it, req.primaryMic).normalised() } // tickers are per exchange

        val (status, currentVersion) =
            jdbc
                .sql("SELECT status, current_version FROM security WHERE security_id = :id FOR UPDATE")
                .param("id", id)
                .query { rs, _ -> rs.getString("status") to rs.getInt("current_version") }
                .optional()
                .orElse(null) ?: return null
        val open =
            jdbc
                .sql("SELECT valid_from, currency, primary_mic FROM security_version WHERE security_id = :id AND valid_to IS NULL")
                .param("id", id)
                .query { rs, _ ->
                    Triple(rs.getObject("valid_from", LocalDate::class.java), rs.getString("currency")?.trim(), rs.getString("primary_mic"))
                }.single()

        if (status == "ACTIVE") {
            val same = open.second == req.currency && open.third == req.primaryMic && (ticker == null || hasXref(id, ticker))
            if (same) return status // idempotent repeat
            throw ActivationConflictException("security $id is already ACTIVE with other attributes; change them as observations")
        }
        if (status != "PENDING") throw ActivationConflictException("security $id is $status, only PENDING can be activated")
        if (req.validFrom < open.first) {
            throw ActivationConflictException("activation on ${req.validFrom} is before the open version (${open.first})")
        }

        // The steward's values are observations like any other source's (MANUAL ranks first).
        val winners =
            listOf("currency" to req.currency, "primary_mic" to req.primaryMic).associate { (attribute, value) ->
                attribute to golden.recordObservation(id, attribute, "MANUAL", value, req.validFrom).value
            }
        golden.openVersion(id, currentVersion, req.validFrom, winners)
        jdbc.sql("UPDATE security SET status = 'ACTIVE' WHERE security_id = :id").param("id", id).update()
        if (ticker != null && !hasXref(id, ticker)) {
            try {
                jdbc
                    .sql(
                        """
                        INSERT INTO security_xref (security_id, id_type, id_value, mic, valid_from, source)
                        VALUES (:id, 'TICKER', :value, :mic, :from, 'MANUAL')
                        """,
                    ).param("id", id)
                    .param("value", ticker.value)
                    .param("mic", ticker.mic)
                    .param("from", req.validFrom)
                    .update()
            } catch (e: DataIntegrityViolationException) {
                // The exclusion constraint: this ticker already names another security on that date.
                throw IdentifierConflictException("${ticker.key()} is already mapped: ${e.mostSpecificCause.message}")
            }
        }
        outbox.write(id, "SecurityActivated")
        return "ACTIVE"
    }

    private fun hasXref(
        id: UUID,
        ref: IdentifierRef,
    ): Boolean =
        jdbc
            .sql(
                """
                SELECT count(*) FROM security_xref
                 WHERE security_id = :id AND id_type = :type AND id_value = :value AND mic = :mic AND valid_to IS NULL
                """,
            ).param("id", id)
            .param("type", ref.type.name)
            .param("value", ref.value)
            .param("mic", ref.mic)
            .query(Int::class.java)
            .single() > 0

    fun create(req: StewardCreate): UUID {
        require(req.name.isNotBlank()) { "name is required" }
        require(req.identifiers.isNotEmpty()) { "at least one identifier is required" }
        require(req.currency == null || Regex("^[A-Z]{3}$").matches(req.currency)) { "currency must be ISO 4217" }
        val ids = req.identifiers.map { it.normalised() } // 400 on any invalid identifier
        ids.firstOrNull { repo.findByIdentifier(it, req.validFrom) != null }?.let {
            throw IdentifierConflictException("${it.key()} is already mapped on ${req.validFrom}")
        }
        val id = SecurityIds.forKey(ids.first().key())
        val security =
            NewSecurity(
                securityId = id,
                status = "ACTIVE",
                validFrom = req.validFrom,
                name = req.name,
                assetClass = req.assetClass,
                securityType = req.securityType,
                currency = req.currency,
                primaryMic = req.primaryMic,
                xrefs = ids,
                observations =
                    buildMap {
                        put("name", req.name)
                        req.securityType?.let { put("security_type", it) }
                        req.primaryMic?.let { put("primary_mic", it) }
                    },
                observationSource = req.source,
                taskKinds = emptyList(),
                taskPayload = "{}",
            )
        try {
            val created =
                tx.execute {
                    repo.create(security).also { if (it) outbox.write(id, "SecurityCreated") }
                }
            if (!created) throw IdentifierConflictException("security $id already exists")
        } catch (e: DataIntegrityViolationException) {
            // The exclusion constraint caught an identifier mapped concurrently: still a conflict.
            throw IdentifierConflictException("identifier already mapped: ${e.mostSpecificCause.message}")
        }
        return id
    }
}
