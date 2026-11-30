package io.tessera.securitymaster.api

import io.tessera.securitymaster.domain.IdType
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
    private val clock: Clock,
) {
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

    private fun problem(
        status: HttpStatus,
        e: Exception,
    ) = ProblemDetail.forStatusAndDetail(status, e.message ?: status.reasonPhrase)
}
