package io.tessera.securitymaster.resolve

import io.tessera.securitymaster.domain.IdType
import io.tessera.securitymaster.domain.SecurityIds
import io.tessera.securitymaster.persistence.NewSecurity
import io.tessera.securitymaster.persistence.SecurityRepository
import org.springframework.stereotype.Service
import tools.jackson.databind.json.JsonMapper
import java.time.LocalDate
import java.util.UUID

data class ResolveResult(
    val securityId: UUID,
    val status: String,
    val created: Boolean,
)

/** OpenFIGI answered that the identifier does not exist (API maps it to 422). */
class IdentifierNotFoundException(
    message: String,
) : RuntimeException(message)

/**
 * Identifier resolution (P01 deep dive §2): validate -> look up -> (unknown) ask OpenFIGI
 * OUTSIDE any transaction -> create PENDING security in one transaction.
 */
@Service
class ResolutionService(
    private val repo: SecurityRepository,
    private val openFigi: OpenFigiClient,
) {
    private val json = JsonMapper.builder().build()

    fun resolve(
        raw: IdentifierRef,
        asOf: LocalDate,
    ): ResolveResult {
        val ref = raw.normalised() // 1. validate (throws -> 400)
        repo.findByIdentifier(ref, asOf)?.let { return ResolveResult(it, repo.status(it)!!, created = false) } // 2-3

        // 5. Network call with no transaction open: never hold row locks while waiting on OpenFIGI.
        val figi = openFigi.map(ref)
        if (figi is FigiResult.NoMatch) throw IdentifierNotFoundException("OpenFIGI found no security for ${ref.key()}")

        val id = SecurityIds.forKey(ref.key())
        val created = repo.create(newSecurity(id, ref, asOf, figi)) // 7. one transaction
        // Lost the race to a concurrent resolve of the same identifier: return what it created.
        return ResolveResult(id, repo.status(id)!!, created)
    }

    /** 6. Interpret the OpenFIGI answer into what gets written. */
    private fun newSecurity(
        id: UUID,
        ref: IdentifierRef,
        asOf: LocalDate,
        figi: FigiResult,
    ): NewSecurity {
        val tasks = mutableListOf("NEW_PENDING")
        val xrefs = mutableListOf(ref)
        var listing: FigiListing? = null
        when (figi) {
            is FigiResult.Unavailable -> tasks += "ENRICHMENT_FAILED" // degrade: create with what we know
            is FigiResult.Match -> {
                listing = pickListing(figi.listings)
                if (listing == null) {
                    tasks += "AMBIGUOUS_FIGI"
                } else {
                    xrefs += figiXrefs(listing).filterNot { it.type == ref.type && it.value == ref.value }
                }
            }
            FigiResult.NoMatch -> error("handled by caller")
        }
        val observations =
            buildMap {
                listing?.name?.let { put("name", it) }
                listing?.securityType?.let { put("security_type", it) }
            }
        val payload =
            json.writeValueAsString(
                mapOf("requested" to ref.key(), "openfigi" to (figi as? FigiResult.Unavailable)?.reason),
            )
        return NewSecurity(
            securityId = id,
            validFrom = asOf,
            name = listing?.name ?: "PENDING ${ref.key()}",
            assetClass = listing?.marketSector,
            securityType = listing?.securityType,
            xrefs = xrefs,
            observations = observations,
            observationSource = if (listing != null) "OPENFIGI" else "REQUEST",
            taskKinds = tasks,
            taskPayload = payload,
            outboxPayload =
                json.writeValueAsString(
                    mapOf(
                        "security_id" to id.toString(),
                        "version" to 1,
                        "status" to "PENDING",
                        "name" to (listing?.name ?: "PENDING ${ref.key()}"),
                        "identifiers" to xrefs.map { mapOf("type" to it.type.name, "value" to it.value, "mic" to it.mic) },
                    ),
                ),
        )
    }

    /**
     * Several listings per ISIN is normal (one per exchange). Prefer the composite listing (its
     * FIGI equals its composite FIGI); otherwise accept listings only if they share one composite.
     * Different composites means different securities: ambiguous, a steward decides.
     */
    private fun pickListing(listings: List<FigiListing>): FigiListing? {
        listings.firstOrNull { it.compositeFigi != null && it.figi == it.compositeFigi }?.let { return it }
        return listings.takeIf { l -> l.map { it.compositeFigi }.toSet().size == 1 }?.first()
    }

    private fun figiXrefs(l: FigiListing): List<IdentifierRef> =
        listOfNotNull(
            IdentifierRef(IdType.FIGI, l.figi).normalised(),
            l.compositeFigi?.takeIf { it != l.figi }?.let { IdentifierRef(IdType.COMPOSITE_FIGI, it).normalised() },
            l.shareClassFigi?.let { IdentifierRef(IdType.SHARE_CLASS_FIGI, it).normalised() },
        )
}
