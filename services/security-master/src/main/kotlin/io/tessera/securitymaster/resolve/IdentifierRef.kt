package io.tessera.securitymaster.resolve

import io.tessera.securitymaster.domain.Cusip
import io.tessera.securitymaster.domain.Figi
import io.tessera.securitymaster.domain.IdType
import io.tessera.securitymaster.domain.Isin
import io.tessera.securitymaster.domain.Sedol

/**
 * One identifier as a caller sends it. `normalised()` validates it (shape + check digit) and
 * returns the canonical form; invalid input throws IllegalArgumentException, which the API maps
 * to 400. A ticker means nothing without its exchange, so it requires a MIC.
 */
data class IdentifierRef(
    val type: IdType,
    val value: String,
    val mic: String = "",
) {
    fun normalised(): IdentifierRef =
        when (type) {
            IdType.ISIN -> copy(value = Isin.parse(value).value, mic = "")
            IdType.CUSIP -> copy(value = Cusip.parse(value).value, mic = "")
            IdType.SEDOL -> copy(value = Sedol.parse(value).value, mic = "")
            IdType.FIGI, IdType.COMPOSITE_FIGI, IdType.SHARE_CLASS_FIGI -> copy(value = Figi.parse(value).value, mic = "")
            IdType.TICKER -> {
                require(mic.isNotBlank()) { "a ticker needs a MIC (exchange code), e.g. XNAS" }
                require(value.isNotBlank()) { "ticker is empty" }
                copy(value = value.trim().uppercase(), mic = mic.trim().uppercase())
            }
        }

    /** Stable text used to derive the security id, e.g. "ISIN:US0378331005" or "TICKER:XNAS:AAPL". */
    fun key(): String = if (type == IdType.TICKER) "TICKER:$mic:$value" else "$type:$value"
}
