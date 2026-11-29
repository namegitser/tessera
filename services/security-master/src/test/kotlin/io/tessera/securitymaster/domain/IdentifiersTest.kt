package io.tessera.securitymaster.domain

import net.jqwik.api.Arbitraries
import net.jqwik.api.Arbitrary
import net.jqwik.api.ForAll
import net.jqwik.api.Property
import net.jqwik.api.Provide
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test

/** Spec for identifier value types (P01 deep dive §1; worked check digits in P01 "Reference data"). */
class IdentifiersTest {
    // ---- worked examples from the P01 doc -------------------------------------------------------

    @Test
    fun `ISIN examples`() {
        assertThat(Isin.parse("US0378331005").value).isEqualTo("US0378331005") // Apple
        assertThat(Isin.parse(" ine002a01018 ").value).isEqualTo("INE002A01018") // Reliance, normalised
        assertThatThrownBy { Isin.parse("US0378331006") }.isInstanceOf(IllegalArgumentException::class.java)
        assertThatThrownBy { Isin.parse("US037833100") }.isInstanceOf(IllegalArgumentException::class.java)
    }

    @Test
    fun `CUSIP SEDOL FIGI LEI examples`() {
        assertThat(Cusip.parse("037833100").value).isEqualTo("037833100")
        assertThatThrownBy { Cusip.parse("037833101") }.isInstanceOf(IllegalArgumentException::class.java)
        assertThat(Sedol.parse("2046251").value).isEqualTo("2046251")
        assertThatThrownBy { Sedol.parse("2046252") }.isInstanceOf(IllegalArgumentException::class.java)
        assertThat(Figi.parse("BBG000B9XRY4").value).isEqualTo("BBG000B9XRY4")
        assertThat(Figi.parse("BBG001S5N8V8").value).isEqualTo("BBG001S5N8V8")
        assertThatThrownBy { Figi.parse("BBG000B9XRY5") }.isInstanceOf(IllegalArgumentException::class.java)
        assertThatThrownBy { Figi.parse("BBA000B9XRY4") }.isInstanceOf(IllegalArgumentException::class.java) // vowel
        assertThat(Lei.parse("HWUPKR0MPOU8FGXBT394").value).isEqualTo("HWUPKR0MPOU8FGXBT394")
        assertThatThrownBy { Lei.parse("HWUPKR0MPOU8FGXBT395") }.isInstanceOf(IllegalArgumentException::class.java)
    }

    // ---- properties (jqwik, 1,000 tries each by default) ----------------------------------------

    @Property
    fun `ISIN with computed check digit is valid`(
        @ForAll("isinPayload") payload: String,
    ) {
        assertThat(Isin.parse(payload + CheckDigits.isin(payload)).value).startsWith(payload)
    }

    @Property
    fun `changing one digit of a valid ISIN makes it invalid`(
        @ForAll("isinPayload") payload: String,
        @ForAll("digitPosition") pos: Int,
        @ForAll("nonZeroDelta") delta: Int,
    ) {
        val valid = payload + CheckDigits.isin(payload)
        val index = 2 + pos % 10 // a numeric or alphanumeric body position, or the check digit
        val c = valid[index]
        if (!c.isDigit()) return // Luhn guarantees single-error detection on digits
        val mutated = valid.replaceRange(index, index + 1, ((c - '0' + delta) % 10).toString())
        assertThatThrownBy { Isin.parse(mutated) }.isInstanceOf(IllegalArgumentException::class.java)
    }

    @Property
    fun `US ISIN built from a valid CUSIP is valid`(
        @ForAll("cusipPayload") payload: String,
    ) {
        val cusip = payload + CheckDigits.cusip(payload)
        val isinPayload = "US$cusip"
        assertThat(Isin.parse(isinPayload + CheckDigits.isin(isinPayload)).value).contains(cusip)
    }

    @Property
    fun `CUSIP SEDOL FIGI LEI with computed check digits are valid`(
        @ForAll("cusipPayload") cusip: String,
        @ForAll("sedolPayload") sedol: String,
        @ForAll("figiPayload") figi: String,
        @ForAll("leiPayload") lei: String,
    ) {
        Cusip.parse(cusip + CheckDigits.cusip(cusip))
        Sedol.parse(sedol + CheckDigits.sedol(sedol))
        Figi.parse(figi + CheckDigits.figi(figi))
        Lei.parse(lei + CheckDigits.lei(lei))
    }

    // ---- generators ------------------------------------------------------------------------------

    @Provide
    fun isinPayload(): Arbitrary<String> =
        Arbitraries
            .strings()
            .withCharRange('A', 'Z')
            .ofLength(2)
            .flatMap { cc ->
                Arbitraries
                    .strings()
                    .withCharRange('0', '9')
                    .ofLength(9)
                    .map { cc + it }
            }

    @Provide
    fun cusipPayload(): Arbitrary<String> =
        Arbitraries
            .strings()
            .withChars("0123456789ABCDEFGHJKLMNPQRSTUVWXYZ") // pragma: allowlist secret (character set)
            .ofLength(8)

    @Provide
    fun sedolPayload(): Arbitrary<String> = Arbitraries.strings().withCharRange('0', '9').ofLength(6)

    @Provide
    fun figiPayload(): Arbitrary<String> =
        Arbitraries
            .strings()
            .withChars(FIGI_BODY)
            .ofLength(8)
            .map { "BBG$it" }

    @Provide
    fun leiPayload(): Arbitrary<String> =
        Arbitraries
            .strings()
            .withChars("0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ")
            .ofLength(18)

    @Provide
    fun digitPosition(): Arbitrary<Int> = Arbitraries.integers().between(0, 9)

    @Provide
    fun nonZeroDelta(): Arbitrary<Int> = Arbitraries.integers().between(1, 9)

    private companion object {
        const val FIGI_BODY = "0123456789BCDFGHJKLMNPQRSTVWXYZ" // pragma: allowlist secret (FIGI characters: no vowels)
    }
}
