package io.tessera.positions;

import java.util.Map;

/** One Redis HSET: a key and the fields to overwrite (values are strings, decimals as plain text). */
public record RedisWrite(String key, Map<String, String> fields) {}
