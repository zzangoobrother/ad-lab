package com.adlab.serving.api;

import static com.adlab.serving.api.DecisionRequests.request;
import static com.adlab.serving.api.DecisionRequests.send;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;

import com.adlab.serving.api.DecisionRequests.Response;
import com.adlab.serving.dsp.DspCircuits;
import com.adlab.serving.dsp.DspClient;
import com.adlab.serving.infrastructure.CandidateRepository;
import com.adlab.support.Fixtures;
import com.adlab.support.IntegrationTest;
import com.adlab.support.MockDspProcess;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.test.web.servlet.MockMvc;

/** 실제 mock-dsp 프로세스에 장애를 주입해 운영 시간 예산(결정 200ms, DSP 80ms, 예약 85ms)으로 확인한다. */
@IntegrationTest
@AutoConfigureMockMvc
@TestPropertySource(properties = "adlab.serving.budget=200ms")
// 이 컨텍스트의 base-url은 테스트가 끝나면 죽는 프로세스를 가리키고, 서킷 상태도 남으므로 버린다
@DirtiesContext
class DspFallbackTest {

    /**
     * 200이면 서버가 예산 200ms 안에 결정을 끝냈다는 뜻이다. 여기서 재는 시간은 그 바깥의
     * MockMvc 직렬화, 인증, 테스트 JVM의 GC까지 포함하므로 50ms를 더 둔다.
     */
    private static final long LIMIT_MS = 250;
    private static final int WARM_UP_REQUESTS = 50;

    private static MockDspProcess mock;
    private static boolean warmedUp;

    @DynamicPropertySource
    static void dsp(DynamicPropertyRegistry registry) {
        mock = MockDspProcess.start();
        registry.add("adlab.dsp.base-url", mock::baseUrl);
    }

    @AfterAll
    static void stopMock() {
        warmedUp = false;
        if (mock != null) {
            mock.close();
        }
    }

    @Autowired
    MockMvc mvc;

    @Autowired
    Fixtures fixtures;

    @Autowired
    JdbcClient jdbc;

    @Autowired
    DspClient client;

    @MockitoSpyBean
    CandidateRepository candidates;

    @BeforeEach
    void setUp() {
        fixtures.placement(DecisionRequests.PLACEMENT, "LIVE", 2, 60, "SLATE");
        mock.fault("NORMAL", 0);
        if (!warmedUp) {
            warmUp();
            warmedUp = true;
        }
        DspCircuits.reset(client);
        mock.resetStats();
    }

    /** 첫 요청의 클래스 로딩과 JIT, 연결 생성이 시간 예산 검증에 섞이지 않게 한다. 마지막에는 정상 입찰이 되는지 확인한다. */
    private void warmUp() {
        for (int i = 0; i < WARM_UP_REQUESTS; i++) {
            // 초반의 시간 초과로 서킷이 열리면 그 뒤로는 입찰 경로를 지나가지 않는다
            DspCircuits.reset(client);
            send(mvc, request("warm-" + i));
        }
        Response warmed = send(mvc, request("warm-check"));
        assertThat(warmed.ads()).as("워밍업 뒤의 정상 입찰: %s", warmed.text()).isNotEmpty();
    }

    @Test
    @DisplayName("직접 광고 30초에 DSP 광고를 더해 FILLED이고, 결정 시점의 DSP 가격을 저장한다")
    void filled() {
        directAd("a");

        Response response = decide("b1");

        assertThat(response.status()).as(response.text()).isEqualTo(200);
        assertThat(response.string("outcome")).as(response.text()).isEqualTo("FILLED");
        assertThat(response.string("reason")).isNull();
        assertThat(response.ads()).hasSize(2);
        assertThat(response.ads().get(0).get("source").asString()).isEqualTo("DIRECT");
        assertThat(response.ads().get(1).get("source").asString()).isEqualTo("DSP");
        assertThat(response.text()).doesNotContain("cpm", "mock-dsp");
        // 첫 테스트에는 워밍업의 행도 남아 있으므로 이번 응답의 노출로 찾는다
        Map<String, Object> row = jdbc.sql("SELECT * FROM served_ad WHERE impression_id = :id")
                .param("id", response.ads().get(1).get("impressionId").asString())
                .query()
                .singleRow();
        assertThat(row).containsEntry("source", "DSP").containsEntry("cpm_krw", 8000L).containsEntry("campaign_ref", "mock-dsp")
                .containsEntry("creative_ref", "mock-cr-1").containsEntry("slot_index", 1)
                .containsEntry("duration_sec", 30);
        assertThat(mock.bidRequests()).isOne();
    }

    @ParameterizedTest(name = "{0} {1}ms -> {2}")
    @DisplayName("DSP가 채우지 못하면 직접 광고만 PARTIAL로 내보내고 원인을 구분한다")
    @CsvSource({
        "NO_BID, 0, DSP_NO_BID",
        "DELAY, 500, DSP_TIMEOUT",
        "DRIP, 500, DSP_TIMEOUT",
        "ERROR, 0, DSP_ERROR",
        "INVALID, 0, DSP_INVALID"
    })
    void partial(String mode, long delayMs, String reason) {
        directAd("a");
        mock.fault(mode, delayMs);

        Timed timed = timed("b1");
        Response response = timed.response();

        assertThat(response.status()).as(response.text()).isEqualTo(200);
        assertThat(response.string("outcome")).isEqualTo("PARTIAL");
        assertThat(response.string("reason")).isEqualTo(reason);
        assertThat(response.ads()).hasSize(1);
        assertThat(response.ads().get(0).get("source").asString()).isEqualTo("DIRECT");
        assertThat(response.body().get("remainingDurationSec").asInt()).isEqualTo(30);
        assertThat(response.string("fallback")).isEqualTo("SLATE");
        assertThat(timed.millis()).isLessThan(LIMIT_MS);
        assertThat(mock.bidRequests()).isOne();
    }

    @ParameterizedTest(name = "{0} {1}ms -> {2}")
    @DisplayName("직접 광고가 없으면 같은 원인의 NO_FILL이다")
    @CsvSource({
        "NO_BID, 0, DSP_NO_BID",
        "DELAY, 500, DSP_TIMEOUT",
        "DRIP, 500, DSP_TIMEOUT",
        "ERROR, 0, DSP_ERROR",
        "INVALID, 0, DSP_INVALID"
    })
    void noFill(String mode, long delayMs, String reason) {
        mock.fault(mode, delayMs);

        Timed timed = timed("b1");
        Response response = timed.response();

        assertThat(response.status()).as(response.text()).isEqualTo(200);
        assertThat(response.string("outcome")).isEqualTo("NO_FILL");
        assertThat(response.string("reason")).isEqualTo(reason);
        assertThat(response.ads()).isEmpty();
        assertThat(response.body().get("remainingDurationSec").asInt()).isEqualTo(60);
        assertThat(timed.millis()).isLessThan(LIMIT_MS);
        // 요청을 보내기 전에 예산이 끝나도 DSP_TIMEOUT이므로, 장애를 넣은 Mock에 실제로 닿았는지 본다
        assertThat(mock.bidRequests()).isOne();
    }

    @Test
    @DisplayName("직접 광고로 다 채우면 DSP를 부르지 않는다")
    void directOnly() {
        directAd("a");
        directAd("b");

        Response response = decide("b1");

        assertThat(response.string("outcome")).as(response.text()).isEqualTo("FILLED");
        assertThat(mock.bidRequests()).isZero();
    }

    @Test
    @DisplayName("ERROR가 이어져 서킷이 열리면 DSP_REJECTED이고 DSP를 더 부르지 않는다")
    void circuitOpens() {
        directAd("a");
        mock.fault("ERROR", 0);
        List<String> reasons = new ArrayList<>();

        for (int i = 0; i < 205; i++) {
            reasons.add(decide("b" + i).string("reason"));
        }

        assertThat(reasons.subList(0, 200)).containsOnly("DSP_ERROR");
        assertThat(reasons.subList(200, 205)).containsOnly("DSP_REJECTED");
        assertThat(mock.bidRequests()).isEqualTo(200);
    }

    @Test
    @DisplayName("같은 요청의 재시도는 DSP를 다시 부르지 않고 같은 응답을 준다")
    void retry() {
        directAd("a");
        Response first = decide("b1");
        assertThat(first.string("outcome")).as(first.text()).isEqualTo("FILLED");
        // DSP를 다시 부른다면 응답이 달라지는 조건
        mock.fault("NO_BID", 0);

        Response retry = decide("b1");

        assertThat(retry.status()).isEqualTo(200);
        assertThat(retry.text()).isEqualTo(first.text());
        assertThat(mock.bidRequests()).isOne();
    }

    @Test
    @DisplayName("조회가 오래 걸려 DSP 몫이 최소 예산보다 적으면 부르지 않고 직접 광고만 DSP_REJECTED다")
    void skipsDspWithoutTime() {
        directAd("a");
        // 결정 200ms에서 80ms 넘게 쓰면 예약 85ms를 뺀 DSP 몫이 35ms 이하가 된다
        doAnswer(invocation -> {
            Object found = invocation.callRealMethod();
            Thread.sleep(80);
            return found;
        }).when(candidates).findEligible(any(), anyString(), anyString(), any());

        Response response = decide("b1");

        assertThat(response.status()).as(response.text()).isEqualTo(200);
        assertThat(response.string("outcome")).as(response.text()).isEqualTo("PARTIAL");
        assertThat(response.string("reason")).isEqualTo("DSP_REJECTED");
        assertThat(response.ads()).hasSize(1);
        assertThat(response.ads().get(0).get("source").asString()).isEqualTo("DIRECT");
        assertThat(mock.bidRequests()).isZero();
    }

    private record Timed(Response response, long millis) {
    }

    private Timed timed(String breakId) {
        long start = System.nanoTime();
        Response response = send(mvc, request(breakId));
        long millis = (System.nanoTime() - start) / 1_000_000;
        System.out.printf("결정 응답 %dms status=%d reason=%s%n", millis, response.status(), response.string("reason"));
        return new Timed(response, millis);
    }

    private Response decide(String breakId) {
        return timed(breakId).response();
    }

    private void directAd(String name) {
        fixtures.campaign("cmp-" + name, 1, 10_000);
        fixtures.creative("cr-" + name, "cmp-" + name, 30);
    }
}
