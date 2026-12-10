package io.tessera.positions.scoring;

import static org.assertj.core.api.Assertions.assertThat;

import com.sun.net.httpserver.HttpServer;
import io.tessera.positions.Tick;
import java.math.BigDecimal;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.flink.api.common.functions.DefaultOpenContext;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.functions.async.CollectionSupplier;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.ProcessFunctionTestHarnesses;
import org.junit.jupiter.api.Test;

/** P09 step 17: micro-batching, async scoring that never fails the job, and the unscored split. */
class ScoringTest {

    static Tick tick(String sec, long seq) {
        return new Tick(sec, 1_000L * seq, new BigDecimal("100.5"), "USD", seq, false);
    }

    static TickBatch batch(int n) {
        List<Tick> ticks = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            ticks.add(tick("SEC-" + i, i));
        }
        return new TickBatch(0, ticks);
    }

    @Test
    void batcherFlushesAtSizeOrAfterTheWait() throws Exception {
        var harness = new KeyedOneInputStreamOperatorTestHarness<>(
                new KeyedProcessOperator<>(new TickMicroBatcher(100, 5)), (Tick t) -> 0, Types.INT);
        harness.open();
        harness.setProcessingTime(0);
        for (int i = 0; i < 100; i++) {
            harness.processElement(tick("A", i), i);
        }
        assertThat(harness.extractOutputValues()).hasSize(1);
        assertThat(harness.extractOutputValues().get(0).ticks()).hasSize(100);
        harness.processElement(tick("B", 200), 200);
        harness.processElement(tick("C", 201), 201);
        harness.setProcessingTime(4);
        assertThat(harness.extractOutputValues()).hasSize(1); // not yet: 5 ms after the first tick
        harness.setProcessingTime(5);
        assertThat(harness.extractOutputValues()).hasSize(2);
        assertThat(harness.extractOutputValues().get(1).ticks()).hasSize(2);
        harness.close();
    }

    @Test
    void requestIdIsDeterministicSoReplaysDedupe() {
        assertThat(batch(3).requestId()).isEqualTo(batch(3).requestId()).isNotEqualTo(batch(4).requestId());
    }

    static final class Collect implements ResultFuture<List<ScoredTick>> {
        final CompletableFuture<List<ScoredTick>> done = new CompletableFuture<>();

        @Override
        public void complete(Collection<List<ScoredTick>> result) {
            done.complete(result.iterator().next());
        }

        @Override
        public void completeExceptionally(Throwable error) {
            done.completeExceptionally(error);
        }

        @Override
        public void complete(CollectionSupplier<List<ScoredTick>> supplier) {
            try {
                complete(supplier.get());
            } catch (Exception e) {
                done.completeExceptionally(e);
            }
        }
    }

    static HttpServer server(int status, AtomicInteger calls) throws Exception {
        HttpServer http = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        http.createContext("/v1/models/price-anomaly/predict:batch", ex -> {
            calls.incrementAndGet();
            byte[] body = ("{\"model_version\": 3, \"results\": [{\"probabilities\": {\"anomaly_score\": 0.71}},"
                    + "{\"probabilities\": {\"anomaly_score\": 0.42}}]}").getBytes(StandardCharsets.UTF_8);
            ex.sendResponseHeaders(status, body.length);
            ex.getResponseBody().write(body);
            ex.close();
        });
        http.start();
        return http;
    }

    @Test
    void scoresABatchAndMarksFailuresUnscoredInsteadOfFailing() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        HttpServer ok = server(200, calls);
        var fn = new ModelServerAsyncFunction("http://127.0.0.1:" + ok.getAddress().getPort(), 3000);
        fn.open(DefaultOpenContext.INSTANCE);
        Collect r = new Collect();
        fn.asyncInvoke(batch(2), r);
        List<ScoredTick> scored = r.done.get(5, TimeUnit.SECONDS);
        assertThat(scored).extracting(ScoredTick::score).containsExactly(0.71, 0.42);
        assertThat(scored).allMatch(s -> s.scored() && s.modelVersion() == 3);
        ok.stop(0);

        HttpServer failing = server(500, calls);
        var bad = new ModelServerAsyncFunction("http://127.0.0.1:" + failing.getAddress().getPort(), 3000);
        bad.open(DefaultOpenContext.INSTANCE);
        for (int i = 0; i < ModelServerAsyncFunction.BREAKER_THRESHOLD; i++) {
            Collect f = new Collect();
            bad.asyncInvoke(batch(2), f);
            assertThat(f.done.get(5, TimeUnit.SECONDS)).allMatch(s -> "ERROR".equals(s.status()));
        }
        int before = calls.get();
        Collect open = new Collect();
        bad.asyncInvoke(batch(2), open); // breaker open: answered at once, no HTTP call
        assertThat(open.done.get(1, TimeUnit.SECONDS)).allMatch(s -> "BREAKER_OPEN".equals(s.status()));
        assertThat(calls.get()).isEqualTo(before);
        failing.stop(0);

        Collect t = new Collect();
        bad.timeout(batch(2), t); // the default would fail the job; ours marks the batch UNSCORED
        assertThat(t.done.get()).allMatch(s -> "TIMEOUT".equals(s.status()) && !s.scored());
    }

    @Test
    void unscoredTicksGoToTheSideOutput() throws Exception {
        var harness = ProcessFunctionTestHarnesses.forProcessFunction(new SplitUnscored());
        Tick a = tick("A", 1);
        Tick b = tick("B", 2);
        harness.processElement(List.of(new ScoredTick(a, 0.7, ScoredTick.SCORED, 3), ScoredTick.unscored(b, "TIMEOUT")), 0);
        assertThat(harness.extractOutputValues()).extracting(ScoredTick::tick).containsExactly(a);
        assertThat(harness.getSideOutput(SplitUnscored.UNSCORED)).extracting(r -> r.getValue().tick()).containsExactly(b);
    }
}
