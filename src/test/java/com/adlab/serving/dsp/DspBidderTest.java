package com.adlab.serving.dsp;

import static com.adlab.serving.dsp.FakeDsp.respond;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.adlab.serving.application.BidContext;
import com.adlab.serving.application.ExternalBids;
import com.adlab.serving.application.ExternalResult;
import com.adlab.serving.application.ServingProperties;
import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.function.LongSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class DspBidderTest {

    private static final BidContext CONTEXT = new BidContext("req-1", "p-1", "TV", 2, 60);
    private static final Duration BUDGET = Duration.ofSeconds(5);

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
    @DisplayName("base-url이 없거나 자리나 길이가 없으면 부르지 않고, 예산이 85ms 이하면 REJECTED다")
    void notCalled() {
        ExternalBids notCalled = new ExternalBids(List.of(), ExternalResult.NOT_CALLED);

        assertThat(bidder("", Duration.ofSeconds(2)).bid(CONTEXT, BUDGET)).isEqualTo(notCalled);
        DspBidder bidder = bidder(dsp.baseUrl(), Duration.ofSeconds(2));
        assertThat(bidder.bid(new BidContext("req-1", "p-1", "TV", 0, 60), BUDGET)).isEqualTo(notCalled);
        assertThat(bidder.bid(new BidContext("req-1", "p-1", "TV", 1, 0), BUDGET)).isEqualTo(notCalled);
        ExternalBids rejected = new ExternalBids(List.of(), ExternalResult.REJECTED);
        assertThat(bidder.bid(CONTEXT, Duration.ofMillis(85))).isEqualTo(rejected);
        assertThat(bidder.bid(CONTEXT, Duration.ofMillis(-1))).isEqualTo(rejected);
        assertThat(dsp.calls).hasValue(0);
    }

    @Test
    @DisplayName("남은 자리 수만큼 imp를 보내고 maxduration은 남은 시간, tmax는 예산에서 85ms를 뺀 값이다")
    void buildsRequest() {
        bidder(dsp.baseUrl(), Duration.ofSeconds(10), () -> 0L).bid(CONTEXT, Duration.ofMillis(5085));

        assertThat(dsp.lastRequest).contains("\"id\":\"1\"", "\"id\":\"2\"", "\"maxduration\":60", "\"tmax\":5000")
                .doesNotContain("\"id\":\"3\"");
    }

    @Test
    @DisplayName("DSP 예산은 80ms를 넘지 않는다")
    void capsBudget() {
        // 첫 호출의 클래스 로딩 시간이 섞이지 않게 먼저 한 번 부른다
        bidder(dsp.baseUrl(), Duration.ofSeconds(2)).bid(CONTEXT, BUDGET);
        bidder(dsp.baseUrl(), Duration.ofMillis(80), () -> 0L).bid(CONTEXT, BUDGET);
        assertThat(dsp.lastRequest).contains("\"tmax\":80");
        DspBidder bidder = bidder(dsp.baseUrl(), Duration.ofMillis(80));
        dsp.handler = exchange -> {
            try {
                Thread.sleep(500);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            respond(exchange, 204, "");
        };
        long start = System.nanoTime();

        assertThat(bidder.bid(CONTEXT, BUDGET).result()).isEqualTo(ExternalResult.TIMEOUT);

        assertThat((System.nanoTime() - start) / 1_000_000).isLessThan(150);
    }

    @Test
    @DisplayName("결과 분류를 ExternalResult로 바꾼다")
    void mapsResults() {
        DspBidder bidder = bidder(dsp.baseUrl(), Duration.ofSeconds(2));

        assertThat(bidder.bid(CONTEXT, BUDGET).result()).isEqualTo(ExternalResult.NO_BID);
        dsp.handler = exchange -> respond(exchange, 500, "");
        assertThat(bidder.bid(CONTEXT, BUDGET).result()).isEqualTo(ExternalResult.ERROR);
        dsp.handler = exchange -> respond(exchange, 200, "broken");
        assertThat(bidder.bid(CONTEXT, BUDGET).result()).isEqualTo(ExternalResult.INVALID);
        dsp.handler = exchange -> respond(exchange, 200, FakeDsp.response(FakeDsp.bid("1", "cr-1", 8000, 30)));
        ExternalBids bids = bidder.bid(CONTEXT, BUDGET);
        assertThat(bids.result()).isEqualTo(ExternalResult.BID);
        assertThat(bids.ads()).hasSize(1);
        dsp.handler = exchange -> respond(exchange, 500, "");
        for (int i = 0; i < 200; i++) {
            bidder.bid(CONTEXT, BUDGET);
        }
        assertThat(bidder.bid(CONTEXT, BUDGET)).isEqualTo(new ExternalBids(List.of(), ExternalResult.REJECTED));
    }

    @Test
    @DisplayName("마감은 들어올 때 정하므로 요청 준비 중에 끝나면 보내지 않고 REJECTED")
    void expiredBeforeSend() {
        FakeClock clock = new FakeClock();
        clock.set(0, Duration.ofMillis(100).toNanos());

        assertThat(bidder(dsp.baseUrl(), Duration.ofMillis(80), clock).bid(CONTEXT, BUDGET).result())
                .isEqualTo(ExternalResult.REJECTED);
        assertThat(dsp.calls).hasValue(0);
    }

    @Test
    @DisplayName("예약 시간과 최소 예산의 합이 결정 예산 이상이면 base-url이 비어 있어도 생성에 실패한다")
    void rejectsImpossibleBudget() {
        for (String baseUrl : List.of(dsp.baseUrl(), "")) {
            assertThatThrownBy(() -> bidderWithBudget(baseUrl, Duration.ofMillis(135)))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("adlab.dsp.reserve")
                    .hasMessageContaining("adlab.dsp.min-budget")
                    .hasMessageContaining("adlab.serving.budget")
                    .hasMessageContaining("PT0.135S");
        }
        assertThatCode(() -> bidderWithBudget(dsp.baseUrl(), Duration.ofMillis(136))).doesNotThrowAnyException();
    }

    private DspBidder bidderWithBudget(String baseUrl, Duration decisionBudget) {
        DspProperties properties = new DspProperties(baseUrl, "mock-dsp", List.of("media.example"), 40, true,
                Duration.ofMillis(80), Duration.ofMillis(85), Duration.ofMillis(50), Duration.ofSeconds(5));
        return new DspBidder(new DspClient(properties), properties, serving(decisionBudget));
    }

    private static ServingProperties serving(Duration budget) {
        return new ServingProperties(budget, Duration.ofMinutes(15), Duration.ofDays(7));
    }

    private DspBidder bidder(String baseUrl, Duration maxBudget) {
        return bidder(baseUrl, maxBudget, System::nanoTime);
    }

    private DspBidder bidder(String baseUrl, Duration maxBudget, LongSupplier nanoTime) {
        DspProperties properties = new DspProperties(baseUrl, "mock-dsp", List.of("media.example"), 40, true,
                maxBudget, Duration.ofMillis(85), Duration.ZERO, Duration.ofSeconds(5));
        return new DspBidder(new DspClient(properties, nanoTime), properties, serving(Duration.ofSeconds(10)));
    }
}
