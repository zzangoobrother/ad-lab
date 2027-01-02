package com.adlab.serving.dsp;

import static org.assertj.core.api.Assertions.assertThat;

import com.adlab.serving.dsp.OpenRtbMessages.BidRequest;
import com.adlab.serving.dsp.OpenRtbMessages.Imp;
import com.adlab.serving.dsp.OpenRtbMessages.Video;
import com.adlab.shared.AdMetrics;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.cumulative.CumulativeDistributionSummary;
import io.micrometer.core.instrument.distribution.DistributionStatisticConfig;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class DspMetricsTest {

    private static final Duration LONG = Duration.ofSeconds(5);

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private FakeDsp dsp;

    @BeforeEach
    void start() throws IOException {
        dsp = new FakeDsp();
    }

    @AfterEach
    void stop() {
        dsp.close();
    }

    @Test
    @DisplayName("응답 종류별로 result를 남긴다")
    void recordsResults() {
        DspClient client = client(40, true);

        answer(204, "");
        client.bid(request(), LONG);
        answer(500, "");
        client.bid(request(), LONG);
        answer(200, "not-json");
        client.bid(request(), LONG);
        answer(200, FakeDsp.response(FakeDsp.bid("1", "cr-1", 8000, 30)));
        client.bid(request(), LONG);
        dsp.handler = exchange -> {
            try {
                Thread.sleep(300);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            FakeDsp.respond(exchange, 204, "");
        };
        client.bid(request(), Duration.ofMillis(50));

        for (String result : new String[] {"no_bid", "error", "invalid", "bid", "timeout"}) {
            assertThat(count(result)).as(result).isOne();
        }
    }

    @Test
    @DisplayName("동시 호출 상한 거절과 서킷 차단을 구분하고 동시 호출 수의 최댓값이 남는다")
    void recordsRejectionsAndInflight() throws Exception {
        DspClient single = client(1, true);
        CountDownLatch release = new CountDownLatch(1);
        dsp.handler = exchange -> {
            try {
                release.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            FakeDsp.respond(exchange, 204, "");
        };
        CompletableFuture<BidResult> held = CompletableFuture.supplyAsync(() -> single.bid(request(), LONG));
        awaitCalls(1);
        single.bid(request(), LONG);
        release.countDown();
        held.get(5, TimeUnit.SECONDS);

        assertThat(count("bulkhead")).isOne();
        answer(500, "");
        for (int i = 0; i < 200; i++) {
            single.bid(request(), LONG);
        }
        assertThat(count("circuit_open")).isPositive();
        DistributionSummary inflight = registry.find("adlab.dsp.inflight").summary();
        assertThat(inflight.max()).isEqualTo(1);
        // 보내지 않은 호출은 동시 호출 수에 넣지 않는다
        assertThat(inflight.count()).isEqualTo(count("error") + 1);
    }

    @Test
    @DisplayName("격리를 꺼도 결과와 동시 호출 수를 남긴다")
    void recordsWithoutIsolation() throws Exception {
        DspClient client = client(1, false);
        CountDownLatch release = new CountDownLatch(1);
        dsp.handler = exchange -> {
            try {
                release.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            FakeDsp.respond(exchange, 204, "");
        };
        var first = CompletableFuture.supplyAsync(() -> client.bid(request(), LONG));
        var second = CompletableFuture.supplyAsync(() -> client.bid(request(), LONG));
        awaitCalls(2);
        release.countDown();
        first.get(5, TimeUnit.SECONDS);
        second.get(5, TimeUnit.SECONDS);

        assertThat(count("no_bid")).isEqualTo(2);
        assertThat(registry.find("adlab.dsp.inflight").summary().max()).isEqualTo(2);
    }

    @Test
    @DisplayName("예산이 만료돼 보내지 않은 호출은 동시 호출 수 표본에 넣지 않는다")
    void ignoresCallsNotSent() {
        DspClient client = client(40, true);

        client.bid(request(), Duration.ZERO);

        assertThat(dsp.calls).hasValue(0);
        assertThat(count("no_time")).isOne();
        assertThat(count("timeout")).isZero();
        assertThat(inflight().count()).isZero();
    }

    @Test
    @DisplayName("남은 시간이 최소 예산보다 적으면 timeout이 아니라 no_time이고 동시 호출 수 표본에 넣지 않는다")
    void recordsNoTime() {
        DspClient client = new DspClient(new DspProperties(dsp.baseUrl(), "mock-dsp", List.of("media.example"),
                40, true, LONG, Duration.ofMillis(85), Duration.ofMillis(50), LONG), new AdMetrics(registry));

        client.bid(request(), Duration.ofMillis(30));

        assertThat(dsp.calls).hasValue(0);
        assertThat(count("no_time")).isOne();
        assertThat(count("timeout")).isZero();
        assertThat(inflight().count()).isZero();
    }

    @Test
    @DisplayName("요청을 만들 수 없어 보내지 못한 호출도 표본에 넣지 않는다")
    void ignoresCallsThatCannotBeBuilt() {
        DspClient broken = new DspClient(new DspProperties("ftp://nowhere", "mock-dsp", List.of("media.example"),
                40, true, LONG, Duration.ofMillis(85), Duration.ZERO, LONG), new AdMetrics(registry));

        broken.bid(request(), LONG);

        assertThat(count("error")).isOne();
        assertThat(inflight().count()).isZero();
    }

    @Test
    @DisplayName("어떤 결과로 끝나도 동시 호출 수가 되돌아온다")
    void releasesInflightOnEveryPath() {
        DspClient client = client(40, false);

        answer(500, "");
        client.bid(request(), LONG);
        answer(200, "not-json");
        client.bid(request(), LONG);
        dsp.handler = exchange -> exchange.close();
        client.bid(request(), LONG);
        answer(204, "");
        client.bid(request(), LONG);

        assertThat(inflight().count()).isEqualTo(4);
        assertThat(inflight().max()).isEqualTo(1);
    }

    @Test
    @DisplayName("지표 기록이 느려도 DSP 예산을 쓰지 않아 결과가 바뀌지 않는다")
    void slowRecordingDoesNotChangeResult() {
        answer(204, "");
        // 첫 호출의 클래스 로딩과 연결 생성은 예산 검증에서 뺀다
        client(40, true).bid(request(), LONG);
        SimpleMeterRegistry slow = new SimpleMeterRegistry() {
            @Override
            protected DistributionSummary newDistributionSummary(Meter.Id id, DistributionStatisticConfig config,
                    double scale) {
                return new CumulativeDistributionSummary(id, clock, config, scale, false) {
                    @Override
                    protected void recordNonNegative(double amount) {
                        sleep(1_500);
                        super.recordNonNegative(amount);
                    }
                };
            }
        };
        DspClient client = new DspClient(dsp.properties(40, true, LONG), new AdMetrics(slow));

        assertThat(client.bid(request(), Duration.ofSeconds(1))).isEqualTo(new BidResult.NoBid());
        assertThat(slow.find("adlab.dsp.inflight").summary().count()).isOne();
    }

    private DistributionSummary inflight() {
        return registry.find("adlab.dsp.inflight").summary();
    }

    private void awaitCalls(int count) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (dsp.calls.get() < count) {
            assertThat(System.nanoTime()).as("DSP 호출 대기").isLessThan(deadline);
            Thread.sleep(5);
        }
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private DspClient client(int maxConcurrent, boolean isolation) {
        return new DspClient(dsp.properties(maxConcurrent, isolation, LONG), new AdMetrics(registry));
    }

    private long count(String result) {
        Timer timer = registry.find("adlab.dsp.call").tags("result", result).timer();
        return timer == null ? 0 : timer.count();
    }

    private void answer(int status, String body) {
        dsp.handler = exchange -> FakeDsp.respond(exchange, status, body);
    }

    private static BidRequest request() {
        return new BidRequest("req-1",
                List.of(new Imp("1", new Video(List.of("video/mp4"), 1, 60), 0, "KRW")), 5000, List.of("KRW"));
    }
}
