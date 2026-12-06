package io.tessera.positions;

import java.util.Map;

/**
 * One Redis HSET: a key and the fields to overwrite (values are strings, decimals as plain text).
 * asOfEventMillis feeds the freshness gauge (0 when the write is not a position).
 */
public record RedisWrite(String key, Map<String, String> fields, long asOfEventMillis) {
    public RedisWrite(String key, Map<String, String> fields) {
        this(key, fields, 0L);
    }
}
