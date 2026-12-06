package io.tessera.positions.scoring;

import java.io.IOException;
import java.util.List;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import redis.clients.jedis.Jedis;

/**
 * Latest anomaly score per security in Redis ({@code anomaly:<security_id>}: ts, score,
 * model_version). Async results arrive unordered, so a Lua compare-and-set writes only if the
 * tick is newer than the stored one: an old score can never overwrite a newer one (P09 §15).
 */
public class AnomalyScoreRedisSink implements Sink<ScoredTick> {
    static final String NEWER_ONLY = """
            local ts = redis.call('HGET', KEYS[1], 'ts')
            if (not ts) or tonumber(ARGV[1]) > tonumber(ts) then
              redis.call('HSET', KEYS[1], 'ts', ARGV[1], 'score', ARGV[2], 'model_version', ARGV[3])
              return 1
            end
            return 0
            """;
    private final String host;
    private final int port;

    public AnomalyScoreRedisSink(String host, int port) {
        this.host = host;
        this.port = port;
    }

    @Override
    public SinkWriter<ScoredTick> createWriter(WriterInitContext context) {
        return new Writer(new Jedis(host, port));
    }

    static final class Writer implements SinkWriter<ScoredTick> {
        private final Jedis jedis;

        Writer(Jedis jedis) {
            this.jedis = jedis;
        }

        @Override
        public void write(ScoredTick s, Context context) {
            jedis.eval(NEWER_ONLY, List.of("anomaly:" + s.tick().securityId()),
                    List.of(Long.toString(s.tick().tsMillis()), Double.toString(s.score()),
                            String.valueOf(s.modelVersion())));
        }

        @Override
        public void flush(boolean endOfInput) {}

        @Override
        public void close() throws IOException {
            jedis.close();
        }
    }
}
