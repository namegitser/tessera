package io.tessera.securitymaster.resolve

import io.tessera.securitymaster.domain.IdType
import org.slf4j.LoggerFactory
import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.http.HttpStatusCode
import org.springframework.http.MediaType
import org.springframework.http.client.SimpleClientHttpRequestFactory
import org.springframework.stereotype.Component
import org.springframework.web.client.ResourceAccessException
import org.springframework.web.client.RestClient
import org.springframework.web.client.RestClientResponseException
import tools.jackson.databind.JsonNode
import java.time.Duration
import kotlin.random.Random

@ConfigurationProperties("tessera.openfigi")
data class OpenFigiProperties(
    val baseUrl: String = "https://api.openfigi.com",
    val apiKey: String = "",
    val timeoutMillis: Long = 5000,
    val maxAttempts: Int = 3,
    val backoffMillis: Long = 500,
)

/** One listing returned by OpenFIGI's v3 mapping API. */
data class FigiListing(
    val figi: String,
    val compositeFigi: String?,
    val shareClassFigi: String?,
    val name: String?,
    val ticker: String?,
    val exchCode: String?,
    val securityType: String?,
    val marketSector: String?,
)

sealed interface FigiResult {
    data class Match(
        val listings: List<FigiListing>,
    ) : FigiResult

    data object NoMatch : FigiResult

    data class Unavailable(
        val reason: String,
    ) : FigiResult
}

/**
 * Client for OpenFIGI's mapping API (POST /v3/mapping): a JSON array of jobs in, one result per
 * job out (`data` with listings, or `warning` when nothing matched). Retries 429, 5xx and network
 * errors with exponential backoff and jitter; after the last attempt it reports Unavailable
 * instead of throwing, so the caller can degrade gracefully (P01 deep dive §2, step 6).
 */
@Component
class OpenFigiClient(
    private val props: OpenFigiProperties,
) {
    private val log = LoggerFactory.getLogger(javaClass)

    private val http: RestClient =
        RestClient
            .builder()
            .baseUrl(props.baseUrl)
            .requestFactory(
                SimpleClientHttpRequestFactory().apply {
                    setConnectTimeout(Duration.ofMillis(props.timeoutMillis))
                    setReadTimeout(Duration.ofMillis(props.timeoutMillis))
                },
            ).build()

    fun map(ref: IdentifierRef): FigiResult {
        val job = mutableMapOf("idType" to idTypeFor(ref.type), "idValue" to ref.value)
        if (ref.type == IdType.TICKER) job["exchCode"] = exchCodeFor(ref.mic)
        var lastReason = ""
        for (attempt in 1..props.maxAttempts) {
            try {
                val body =
                    http
                        .post()
                        .uri("/v3/mapping")
                        .contentType(MediaType.APPLICATION_JSON)
                        .headers { if (props.apiKey.isNotBlank()) it.set("X-OPENFIGI-APIKEY", props.apiKey) }
                        .body(listOf(job))
                        .retrieve()
                        .body(JsonNode::class.java)
                return parse(body)
            } catch (e: RestClientResponseException) {
                if (!retryable(e.statusCode)) return FigiResult.Unavailable("OpenFIGI HTTP ${e.statusCode.value()}")
                lastReason = "OpenFIGI HTTP ${e.statusCode.value()}"
            } catch (e: ResourceAccessException) {
                lastReason = "OpenFIGI unreachable: ${e.message}"
            }
            if (attempt < props.maxAttempts) {
                val delay = props.backoffMillis * (1L shl (attempt - 1)) + Random.nextLong(props.backoffMillis / 2 + 1)
                log.warn("{} (attempt {}/{}), retrying in {} ms", lastReason, attempt, props.maxAttempts, delay)
                Thread.sleep(delay)
            }
        }
        return FigiResult.Unavailable(lastReason)
    }

    private fun parse(body: JsonNode?): FigiResult {
        val first = body?.get(0) ?: return FigiResult.Unavailable("empty OpenFIGI response")
        val data = first.get("data") ?: return FigiResult.NoMatch // {"warning": "No identifier found."}
        val listings =
            (0 until data.size()).map { i ->
                val it = data.get(i)
                FigiListing(
                    figi = it.get("figi").asString(),
                    compositeFigi = it.get("compositeFIGI")?.asString(),
                    shareClassFigi = it.get("shareClassFIGI")?.asString(),
                    name = it.get("name")?.asString(),
                    ticker = it.get("ticker")?.asString(),
                    exchCode = it.get("exchCode")?.asString(),
                    securityType = it.get("securityType")?.asString(),
                    marketSector = it.get("marketSector")?.asString(),
                )
            }
        return if (listings.isEmpty()) FigiResult.NoMatch else FigiResult.Match(listings)
    }

    private fun retryable(status: HttpStatusCode) = status.value() == 429 || status.is5xxServerError

    private fun idTypeFor(type: IdType) =
        when (type) {
            IdType.ISIN -> "ID_ISIN"
            IdType.CUSIP -> "ID_CUSIP"
            IdType.SEDOL -> "ID_SEDOL"
            IdType.FIGI, IdType.COMPOSITE_FIGI, IdType.SHARE_CLASS_FIGI -> "ID_BB_GLOBAL"
            IdType.TICKER -> "TICKER"
        }

    /** OpenFIGI composite exchange codes for the markets Tessera trades (US and India). */
    private fun exchCodeFor(mic: String) =
        when (mic) {
            "XNAS", "XNYS", "ARCX", "BATS" -> "US"
            "XNSE", "XBOM" -> "IN"
            else -> throw IllegalArgumentException("unsupported MIC for ticker lookup: $mic")
        }
}
