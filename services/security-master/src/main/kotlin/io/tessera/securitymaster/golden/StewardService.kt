package io.tessera.securitymaster.golden

import io.tessera.securitymaster.domain.SecurityIds
import io.tessera.securitymaster.outbox.OutboxWriter
import io.tessera.securitymaster.persistence.NewSecurity
import io.tessera.securitymaster.persistence.SecurityRepository
import io.tessera.securitymaster.resolve.IdentifierRef
import org.springframework.dao.DataIntegrityViolationException
import org.springframework.stereotype.Service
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

@Service
class StewardService(
    private val repo: SecurityRepository,
    private val outbox: OutboxWriter,
    private val tx: TransactionTemplate,
) {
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
