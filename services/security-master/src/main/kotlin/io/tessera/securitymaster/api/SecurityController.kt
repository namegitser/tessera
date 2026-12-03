package io.tessera.securitymaster.api

import io.tessera.securitymaster.domain.IdType
import io.tessera.securitymaster.golden.Activation
import io.tessera.securitymaster.golden.ActivationConflictException
import io.tessera.securitymaster.golden.IdentifierConflictException
import io.tessera.securitymaster.golden.StewardCreate
import io.tessera.securitymaster.golden.StewardService
import io.tessera.securitymaster.persistence.SecurityRepository
import io.tessera.securitymaster.persistence.VersionRow
import io.tessera.securitymaster.persistence.XrefRow
import io.tessera.securitymaster.resolve.IdentifierNotFoundException
import io.tessera.securitymaster.resolve.IdentifierRef
import io.tessera.securitymaster.resolve.ResolutionService
import org.springframework.format.annotation.DateTimeFormat
import org.springframework.http.HttpStatus
import org.springframework.http.ProblemDetail
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.ExceptionHandler
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.RestController
import org.springframework.web.bind.annotation.RestControllerAdvice
import java.time.Clock
import java.time.LocalDate
import java.util.UUID

/** A security as of a date: its version then, and the identifiers valid then. */
data class SecurityView(
    val securityId: UUID,
    val status: String,
    val asOf: LocalDate,
    val version: VersionRow,
    val identifiers: List<XrefRow>,
)

data class HistoryView(
    val securityId: UUID,
    val versions: List<VersionRow>,
    val identifiers: List<XrefRow>,
)

data class ResolveRequest(
    val isin: String? = null,
    val cusip: String? = null,
    val sedol: String? = null,
    val figi: String? = null,
    val ticker: String? = null,
    val mic: String? = null,
    val asOf: LocalDate? = null,
)

data class ResolveResponse(
    val securityId: UUID,
    val status: String,
)

data class IdentifierInput(
    val idType: IdType,
    val idValue: String,
    val mic: String? = null,
)

/** Steward create request body (snake_case JSON). */
data class CreateRequest(
    val name: String,
    val source: String = "MANUAL",
    val securityType: String? = null,
    val assetClass: String? = null,
    val currency: String? = null,
    val primaryMic: String? = null,
    val validFrom: LocalDate? = null,
    val identifiers: List<IdentifierInput> = emptyList(),
)

/** Steward activation request body (snake_case JSON); currency and primary_mic are required. */
data class ActivateRequest(
    val currency: String? = null,
    val primaryMic: String? = null,
    val ticker: String? = null,
    val validFrom: LocalDate? = null,
)

class SecurityNotFoundException(
    message: String,
) : RuntimeException(message)

/** Exactly one identifier per request; anything else is a 400. */
private fun identifierFrom(
    isin: String?,
    cusip: String?,
    sedol: String?,
    figi: String?,
    ticker: String?,
    mic: String?,
): IdentifierRef {
    val given =
        listOfNotNull(
            isin?.let { IdentifierRef(IdType.ISIN, it) },
            cusip?.let { IdentifierRef(IdType.CUSIP, it) },
            sedol?.let { IdentifierRef(IdType.SEDOL, it) },
            figi?.let { IdentifierRef(IdType.FIGI, it) },
            ticker?.let { IdentifierRef(IdType.TICKER, it, mic.orEmpty()) },
        )
    require(given.size == 1) { "give exactly one of isin, cusip, sedol, figi or ticker (+ mic)" }
    return given.single()
}

@RestController
@RequestMapping("/securities")
class SecurityController(
    private val repo: SecurityRepository,
    private val resolution: ResolutionService,
    private val steward: StewardService,
    private val clock: Clock,
) {
    /** Validated create by a data steward: 201, 400 invalid, 409 identifier already mapped. */
    @PostMapping
    fun create(
        @RequestBody req: CreateRequest,
    ): ResponseEntity<ResolveResponse> {
        val id =
            steward.create(
                StewardCreate(
                    name = req.name,
                    source = req.source,
                    securityType = req.securityType,
                    assetClass = req.assetClass,
                    currency = req.currency,
                    primaryMic = req.primaryMic,
                    validFrom = req.validFrom ?: LocalDate.now(clock),
                    identifiers = req.identifiers.map { IdentifierRef(it.idType, it.idValue, it.mic.orEmpty()) },
                ),
            )
        return ResponseEntity.status(HttpStatus.CREATED).body(ResolveResponse(id, repo.status(id)!!))
    }

    /** Steward activation: 200 (also for an identical repeat), 400 invalid, 404 unknown, 409 not allowed. */
    @PostMapping("/{id}/activate")
    fun activate(
        @PathVariable id: UUID,
        @RequestBody req: ActivateRequest,
    ): ResolveResponse {
        val activation =
            Activation(
                currency = requireNotNull(req.currency) { "currency is required" },
                primaryMic = requireNotNull(req.primaryMic) { "primary_mic is required" },
                ticker = req.ticker,
                validFrom = req.validFrom ?: LocalDate.now(clock),
            )
        val status = steward.activate(id, activation) ?: throw SecurityNotFoundException("no security $id")
        return ResolveResponse(id, status)
    }

    @GetMapping("/{id}")
    fun byId(
        @PathVariable id: UUID,
    ): SecurityView = view(id, LocalDate.now(clock))

    /** Pure lookup through the cross-reference table: never creates anything (GET is safe). */
    @GetMapping
    fun lookup(
        @RequestParam isin: String?,
        @RequestParam cusip: String?,
        @RequestParam sedol: String?,
        @RequestParam figi: String?,
        @RequestParam ticker: String?,
        @RequestParam mic: String?,
        @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE) asOf: LocalDate?,
    ): SecurityView {
        val date = asOf ?: LocalDate.now(clock)
        val ref = identifierFrom(isin, cusip, sedol, figi, ticker, mic).normalised()
        val id = repo.findByIdentifier(ref, date) ?: throw SecurityNotFoundException("no security for ${ref.key()} on $date")
        return view(id, date)
    }

    @GetMapping("/{id}/history")
    fun history(
        @PathVariable id: UUID,
    ): HistoryView {
        if (!repo.exists(id)) throw SecurityNotFoundException("no security $id")
        return HistoryView(id, repo.allVersions(id), repo.xrefs(id))
    }

    /** Lookup-or-create: 200 if known, 201 if a PENDING security was created. Idempotent. */
    @PostMapping("/resolve")
    fun resolve(
        @RequestBody req: ResolveRequest,
    ): ResponseEntity<ResolveResponse> {
        val ref = identifierFrom(req.isin, req.cusip, req.sedol, req.figi, req.ticker, req.mic)
        val result = resolution.resolve(ref, req.asOf ?: LocalDate.now(clock))
        return ResponseEntity
            .status(if (result.created) HttpStatus.CREATED else HttpStatus.OK)
            .body(ResolveResponse(result.securityId, result.status))
    }

    private fun view(
        id: UUID,
        date: LocalDate,
    ): SecurityView {
        val status = repo.status(id) ?: throw SecurityNotFoundException("no security $id")
        val version = repo.versionAsOf(id, date) ?: throw SecurityNotFoundException("security $id did not exist on $date")
        return SecurityView(id, status, date, version, repo.xrefs(id, date))
    }
}

/** Errors as RFC 9457 problem details (application/problem+json). */
@RestControllerAdvice
class ApiErrors {
    @ExceptionHandler(IllegalArgumentException::class)
    fun badRequest(e: IllegalArgumentException) = problem(HttpStatus.BAD_REQUEST, e)

    @ExceptionHandler(SecurityNotFoundException::class)
    fun notFound(e: SecurityNotFoundException) = problem(HttpStatus.NOT_FOUND, e)

    @ExceptionHandler(IdentifierNotFoundException::class)
    fun unknownAtOpenFigi(e: IdentifierNotFoundException) = problem(HttpStatus.UNPROCESSABLE_CONTENT, e)

    @ExceptionHandler(IdentifierConflictException::class)
    fun conflict(e: IdentifierConflictException) = problem(HttpStatus.CONFLICT, e)

    @ExceptionHandler(ActivationConflictException::class)
    fun activationConflict(e: ActivationConflictException) = problem(HttpStatus.CONFLICT, e)

    private fun problem(
        status: HttpStatus,
        e: Exception,
    ) = ProblemDetail.forStatusAndDetail(status, e.message ?: status.reasonPhrase)
}
