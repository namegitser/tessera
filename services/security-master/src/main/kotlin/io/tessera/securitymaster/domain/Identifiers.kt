package io.tessera.securitymaster.domain

/*
 * Security identifiers as value types (P01 deep dive §1). Each `parse` normalises (trim,
 * upper-case) and validates shape and check digit, so an invalid identifier cannot exist as an
 * object. Check digits catch typing errors; they do not prove the identifier exists (OpenFIGI does).
 */

/** Identifier types stored in `security_xref.id_type`. */
enum class IdType { ISIN, CUSIP, SEDOL, FIGI, COMPOSITE_FIGI, SHARE_CLASS_FIGI, TICKER }

/** Check-digit algorithms. Each takes the payload (identifier without its check digit). */
object CheckDigits {
    /** 0-9 -> 0-9, A-Z -> 10-35 (the conversion ISIN, CUSIP, FIGI and LEI share). */
    private fun charValue(c: Char): Int =
        when (c) {
            in '0'..'9' -> c - '0'
            in 'A'..'Z' -> c - 'A' + 10
            else -> throw IllegalArgumentException("invalid character '$c'")
        }

    /** Sum of the decimal digits of n (14 -> 1 + 4 = 5). */
    private fun digitSum(n: Int): Int = n / 10 + n % 10

    /** ISIN (ISO 6166): expand letters to numbers, then Luhn, doubling the rightmost digit. */
    fun isin(payload: String): Int {
        val digits = payload.map { charValue(it).toString() }.joinToString("")
        val sum = digits.reversed().withIndex().sumOf { (i, ch) -> if (i % 2 == 0) digitSum((ch - '0') * 2) else ch - '0' }
        return (10 - sum % 10) % 10
    }

    /** CUSIP: double each character value in even positions (2nd, 4th, ...), add digit sums. */
    fun cusip(payload: String): Int = doubleEverySecondValue(payload)

    /** FIGI: the same rule as CUSIP over 11 characters. */
    fun figi(payload: String): Int = doubleEverySecondValue(payload)

    private fun doubleEverySecondValue(payload: String): Int {
        val sum =
            payload.withIndex().sumOf { (i, c) ->
                val v = charValue(c) * (if (i % 2 == 1) 2 else 1)
                v.toString().sumOf { it - '0' } // values can exceed 99 (e.g. Z = 35 -> 70): add every digit
            }
        return (10 - sum % 10) % 10
    }

    /** SEDOL: weights 1, 3, 1, 7, 3, 9 on the six payload characters. */
    fun sedol(payload: String): Int {
        val weights = intArrayOf(1, 3, 1, 7, 3, 9)
        val sum = payload.withIndex().sumOf { (i, c) -> charValue(c) * weights[i] }
        return (10 - sum % 10) % 10
    }

    /** LEI (ISO 17442, ISO 7064 MOD 97-10): two check digits so the whole number mod 97 == 1. */
    fun lei(payload: String): String {
        val n = (payload.map { charValue(it).toString() }.joinToString("") + "00").toBigInteger()
        val check = 98 - n.mod(97.toBigInteger()).toInt()
        return check.toString().padStart(2, '0')
    }

    fun leiIsValid(code: String): Boolean =
        code
            .map { charValue(it).toString() }
            .joinToString("")
            .toBigInteger()
            .mod(97.toBigInteger())
            .toInt() == 1
}

private fun normalise(raw: String) = raw.trim().uppercase()

@JvmInline
value class Isin private constructor(
    val value: String,
) {
    companion object {
        private val SHAPE = Regex("^[A-Z]{2}[A-Z0-9]{9}[0-9]$")

        fun parse(raw: String): Isin {
            val v = normalise(raw)
            require(SHAPE.matches(v)) { "ISIN must be 2 letters, 9 alphanumerics and 1 digit: '$v'" }
            require(CheckDigits.isin(v.dropLast(1)) == v.last() - '0') { "ISIN check digit mismatch: '$v'" }
            return Isin(v)
        }
    }
}

@JvmInline
value class Cusip private constructor(
    val value: String,
) {
    companion object {
        private val SHAPE = Regex("^[A-Z0-9]{8}[0-9]$")

        fun parse(raw: String): Cusip {
            val v = normalise(raw)
            require(SHAPE.matches(v)) { "CUSIP must be 8 alphanumerics and 1 digit: '$v'" }
            require(CheckDigits.cusip(v.dropLast(1)) == v.last() - '0') { "CUSIP check digit mismatch: '$v'" }
            return Cusip(v)
        }
    }
}

@JvmInline
value class Sedol private constructor(
    val value: String,
) {
    companion object {
        private val SHAPE = Regex("^[0-9B-DF-HJ-NP-TV-Z]{6}[0-9]$") // no vowels

        fun parse(raw: String): Sedol {
            val v = normalise(raw)
            require(SHAPE.matches(v)) { "SEDOL must be 6 characters (no vowels) and 1 digit: '$v'" }
            require(CheckDigits.sedol(v.dropLast(1)) == v.last() - '0') { "SEDOL check digit mismatch: '$v'" }
            return Sedol(v)
        }
    }
}

@JvmInline
value class Figi private constructor(
    val value: String,
) {
    companion object {
        // 2 consonants, "G", 8 consonants or digits, 1 check digit; vowels are never used.
        private val SHAPE = Regex("^[B-DF-HJ-NP-TV-Z]{2}G[0-9B-DF-HJ-NP-TV-Z]{8}[0-9]$")

        fun parse(raw: String): Figi {
            val v = normalise(raw)
            require(SHAPE.matches(v)) { "FIGI must be 12 characters, 3rd 'G', no vowels: '$v'" }
            require(CheckDigits.figi(v.dropLast(1)) == v.last() - '0') { "FIGI check digit mismatch: '$v'" }
            return Figi(v)
        }
    }
}

@JvmInline
value class Lei private constructor(
    val value: String,
) {
    companion object {
        private val SHAPE = Regex("^[A-Z0-9]{18}[0-9]{2}$")

        fun parse(raw: String): Lei {
            val v = normalise(raw)
            require(SHAPE.matches(v)) { "LEI must be 18 alphanumerics and 2 digits: '$v'" }
            require(CheckDigits.leiIsValid(v)) { "LEI check digits mismatch: '$v'" }
            return Lei(v)
        }
    }
}
