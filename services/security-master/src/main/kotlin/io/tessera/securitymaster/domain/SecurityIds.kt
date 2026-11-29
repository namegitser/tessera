package io.tessera.securitymaster.domain

import java.nio.ByteBuffer
import java.security.MessageDigest
import java.util.UUID

/**
 * Deterministic security ids: a name-based UUID version 5 (RFC 9562, SHA-1) over a fixed
 * Tessera namespace and the identifier that created the security, e.g. "ISIN:US0378331005".
 *
 * Why: two concurrent resolves of the same unknown ISIN compute the same id, so the second
 * INSERT ... ON CONFLICT does nothing; and reloading the same reference data into an empty
 * database reproduces the same ids, so stored trades still join (P01 deep dive §2).
 * The id is computed once, at creation, and never recomputed when identifiers change.
 *
 * Java's UUID.nameUUIDFromBytes is version 3 (MD5), hence this small implementation.
 */
object SecurityIds {
    /** Fixed namespace for Tessera securities. Never change it: every id depends on it. */
    val NAMESPACE: UUID = UUID.fromString("6f1c3a52-7d0e-4b2a-9c4e-5b8f1a2d3e4f")

    fun forKey(name: String): UUID {
        val ns = ByteBuffer.allocate(16).putLong(NAMESPACE.mostSignificantBits).putLong(NAMESPACE.leastSignificantBits)
        val hash = MessageDigest.getInstance("SHA-1").digest(ns.array() + name.toByteArray(Charsets.UTF_8))
        hash[6] = ((hash[6].toInt() and 0x0f) or 0x50).toByte() // version 5
        hash[8] = ((hash[8].toInt() and 0x3f) or 0x80).toByte() // IETF variant
        val bb = ByteBuffer.wrap(hash, 0, 16)
        return UUID(bb.long, bb.long)
    }
}
