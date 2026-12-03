package io.tessera.tradegen.core;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.LocalDate;
import java.util.UUID;
import java.util.random.RandomGenerator;
import java.util.random.RandomGeneratorFactory;

/**
 * Independent, reproducible randomness (deep dive §7, "Deterministic randomness").
 *
 * <p>Each (master seed, date, purpose) gets its own stream, e.g. purpose "orders:TSR-USLS". If
 * fault decisions shared the order stream, raising a fault rate would shift every later draw and
 * change all trades. The algorithm is named explicitly: RandomGenerator.getDefault() may change
 * between JDK releases.
 */
public final class Rng {
    private static final String ALGORITHM = "L64X128MixRandom";

    private Rng() {}

    public static RandomGenerator stream(long masterSeed, LocalDate date, String purpose) {
        byte[] hash = sha(masterSeed + "|" + date + "|" + purpose, "SHA-256");
        long seed = ByteBuffer.wrap(hash, 0, 8).getLong();
        return RandomGeneratorFactory.of(ALGORITHM).create(seed);
    }

    /**
     * A name-based UUID, version 5 (SHA-1, RFC 9562): the same name always gives the same id.
     * Used for event ids, so re-running a date re-sends identical ids (consumers dedupe on them).
     */
    public static UUID nameUuid(String name) {
        byte[] hash = sha(name, "SHA-1");
        hash[6] = (byte) ((hash[6] & 0x0f) | 0x50); // version 5
        hash[8] = (byte) ((hash[8] & 0x3f) | 0x80); // IETF variant
        ByteBuffer bytes = ByteBuffer.wrap(hash, 0, 16);
        return new UUID(bytes.getLong(), bytes.getLong());
    }

    private static byte[] sha(String text, String algorithm) {
        try {
            return MessageDigest.getInstance(algorithm).digest(text.getBytes(StandardCharsets.UTF_8));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(algorithm + " is required by every JDK", e);
        }
    }
}
