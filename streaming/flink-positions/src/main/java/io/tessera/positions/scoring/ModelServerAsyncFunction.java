package io.tessera.positions.scoring;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.tessera.positions.Tick;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction;

/**
 * Scores a tick batch with the model server's predict:batch (P09 §15). Every failure completes
 * the batch as UNSCORED instead of failing: the default timeout() fails the job and restarts it,
 * turning a slow model server into a stalled stream (and late intraday P&L). A small breaker
 * completes immediately while the server keeps failing, so in-flight capacity never fills up and
 * backpressure never reaches the mark-to-market path.
 */
public class ModelServerAsyncFunction extends RichAsyncFunction<TickBatch, List<ScoredTick>> {
    static final int BREAKER_THRESHOLD = 5;
    static final long BREAKER_COOLDOWN_MS = 30_000;
    private final String url;
    private final long requestTimeoutMs;
    private transient HttpClient client;
    private transient ObjectMapper json;
    // touched from HTTP callback threads: atomic / volatile
    private transient AtomicInteger failures;
    private transient volatile long openUntil;

    public ModelServerAsyncFunction(String modelServerUrl) {
        this(modelServerUrl, 100); // the async operator's own timeout is 100 ms too
    }

    public ModelServerAsyncFunction(String modelServerUrl, long requestTimeoutMs) {
        this.url = modelServerUrl + "/v1/models/price-anomaly/predict:batch";
        this.requestTimeoutMs = requestTimeoutMs;
    }

    @Override
    public void open(OpenContext ctx) {
        // HTTP/1.1: uvicorn does not speak HTTP/2, and an h2c upgrade attempt only adds latency
        client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofMillis(200)).build();
        json = new ObjectMapper();
        failures = new AtomicInteger();
    }

    String body(TickBatch batch) throws Exception {
        ObjectNode root = json.createObjectNode().put("request_id", batch.requestId());
        ArrayNode items = root.putArray("items");
        for (Tick t : batch.ticks()) {
            items.addObject().put("kind", "price").put("security_id", t.securityId())
                    .put("tick_price", t.price().doubleValue());
        }
        return json.writeValueAsString(root);
    }

    List<ScoredTick> parse(TickBatch batch, String responseBody) throws Exception {
        JsonNode root = json.readTree(responseBody);
        int version = root.path("model_version").asInt();
        List<ScoredTick> out = new ArrayList<>();
        JsonNode results = root.path("results");
        for (int i = 0; i < batch.ticks().size(); i++) {
            double s = results.get(i).path("probabilities").path("anomaly_score").asDouble();
            out.add(new ScoredTick(batch.ticks().get(i), s, ScoredTick.SCORED, version));
        }
        return out;
    }

    static List<ScoredTick> unscored(TickBatch batch, String reason) {
        List<ScoredTick> out = new ArrayList<>();
        batch.ticks().forEach(t -> out.add(ScoredTick.unscored(t, reason)));
        return out;
    }

    @Override
    public void asyncInvoke(TickBatch batch, ResultFuture<List<ScoredTick>> result) throws Exception {
        if (System.currentTimeMillis() < openUntil) {
            result.complete(Collections.singletonList(unscored(batch, "BREAKER_OPEN")));
            return;
        }
        HttpRequest req = HttpRequest.newBuilder(URI.create(url)).header("Content-Type", "application/json")
                .timeout(Duration.ofMillis(requestTimeoutMs)).POST(HttpRequest.BodyPublishers.ofString(body(batch))).build();
        client.sendAsync(req, HttpResponse.BodyHandlers.ofString()).whenComplete((resp, err) -> {
            try {
                if (err == null && resp.statusCode() == 200) {
                    failures.set(0);
                    result.complete(Collections.singletonList(parse(batch, resp.body())));
                    return;
                }
            } catch (Exception parseError) {
                // fall through to UNSCORED: a response we cannot read is a failure, not a crash
            }
            if (failures.incrementAndGet() >= BREAKER_THRESHOLD) {
                openUntil = System.currentTimeMillis() + BREAKER_COOLDOWN_MS;
                failures.set(0);
            }
            result.complete(Collections.singletonList(unscored(batch, "ERROR")));
        });
    }

    @Override
    public void timeout(TickBatch batch, ResultFuture<List<ScoredTick>> result) {
        result.complete(Collections.singletonList(unscored(batch, "TIMEOUT")));
    }
}
