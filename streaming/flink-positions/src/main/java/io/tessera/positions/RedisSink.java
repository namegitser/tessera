package io.tessera.positions;

import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.Transaction;

/**
 * Writes RedisWrite records as HSET overwrites (P04 step 12; deep dive §10). Buffered and flushed
 * as one MULTI/EXEC per batch: every 100 records, every 200 ms of activity and on each checkpoint.
 * At-least-once is enough: replaying an overwrite leaves the same final state. Never use an
 * increment command here (not idempotent; HINCRBYFLOAT is even binary floating point).
 */
public class RedisSink implements Sink<RedisWrite> {
    private final String host;
    private final int port;
    private final String jobVersion;

    public RedisSink(String host, int port, String jobVersion) {
        this.host = host;
        this.port = port;
        this.jobVersion = jobVersion;
    }

    @Override
    public SinkWriter<RedisWrite> createWriter(WriterInitContext context) {
        Writer writer = new Writer(host, port, jobVersion);
        // Freshness SLI (P04 §16): wall clock minus the newest trade event time written to Redis.
        context.metricGroup().gauge("tessera_ibor_trade_lag_ms", writer::lagMillis);
        return writer;
    }

    static final class Writer implements SinkWriter<RedisWrite> {
        private static final int BATCH = 100;
        private static final long MAX_DELAY_MILLIS = 200;
        private final Jedis jedis;
        private final List<RedisWrite> buffer = new ArrayList<>();
        private long lastFlush = System.currentTimeMillis();
        private volatile long newestEventMillis;

        Writer(String host, int port, String jobVersion) {
            this.jedis = new Jedis(host, port);
            // Health metadata: which build is serving live positions, since when.
            jedis.hset("ibor:meta", java.util.Map.of("job_version", jobVersion,
                    "started_at", java.time.Instant.now().toString()));
        }

        long lagMillis() {
            return newestEventMillis == 0 ? 0 : System.currentTimeMillis() - newestEventMillis;
        }

        @Override
        public void write(RedisWrite element, Context context) {
            buffer.add(element);
            newestEventMillis = Math.max(newestEventMillis, element.asOfEventMillis());
            if (buffer.size() >= BATCH || System.currentTimeMillis() - lastFlush >= MAX_DELAY_MILLIS) {
                send();
            }
        }

        @Override
        public void flush(boolean endOfInput) {
            send(); // called on every checkpoint: nothing older than one interval stays unwritten
        }

        private void send() {
            if (!buffer.isEmpty()) {
                Transaction tx = jedis.multi();
                for (RedisWrite w : buffer) {
                    tx.hset(w.key(), w.fields());
                }
                tx.exec();
                buffer.clear();
            }
            lastFlush = System.currentTimeMillis();
        }

        @Override
        public void close() {
            send();
            jedis.close();
        }
    }
}
