package com.adlab.serving.api;

import static com.adlab.serving.api.DecisionRequests.request;
import static com.adlab.serving.api.DecisionRequests.send;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import com.adlab.serving.api.DecisionRequests.Response;
import com.adlab.serving.application.ExternalAd;
import com.adlab.serving.application.ExternalBidder;
import com.adlab.serving.application.ExternalBids;
import com.adlab.serving.application.ExternalResult;
import com.adlab.serving.infrastructure.DecisionRepository;
import com.adlab.shared.Deadline;
import com.adlab.shared.token.TrackingTokenCodec;
import com.adlab.support.Fixtures;
import com.adlab.support.IntegrationTest;
import java.sql.Connection;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionSystemException;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/** 후보 조회와 커밋 사이의 변경과 커밋 전후의 실패. 외부 입찰 호출을 끼어드는 지점으로 쓴다. */
@IntegrationTest
@AutoConfigureMockMvc
@TestPropertySource(properties = "adlab.serving.budget=2s")
@ExtendWith(OutputCaptureExtension.class)
class DecisionGuardTest {

    private static final long OVER_BUDGET_MS = 2_200;

    @MockitoBean
    ExternalBidder bidder;

    @MockitoSpyBean
    DecisionRepository decisions;

    @MockitoSpyBean
    PlatformTransactionManager transactionManager;

    @MockitoSpyBean
    TrackingTokenCodec codec;

    @Autowired
    MockMvc mvc;

    @Autowired
    Fixtures fixtures;

    @Autowired
    JdbcClient jdbc;

    @Autowired
    DataSource dataSource;

    // 입찰을 부르는 시점(조회 뒤, 커밋 전)에 실행할 일
    private Runnable between = () -> {
    };
    private ExternalBids bids = new ExternalBids(List.of(), ExternalResult.NOT_CALLED);
    private final List<Boolean> calledInTransaction = new ArrayList<>();

    @BeforeEach
    void setUp() {
        fixtures.placement(DecisionRequests.PLACEMENT, "LIVE", 2, 60, "SLATE");
        doAnswer(invocation -> {
            calledInTransaction.add(TransactionSynchronizationManager.isActualTransactionActive());
            between.run();
            return bids;
        }).when(bidder).bid(any(), any());
    }

    @Test
    @DisplayName("조회 뒤 캠페인이 중지되면 다음 후보를 내보내고, 입찰은 트랜잭션 밖에서 한 번만 부른다")
    void pausedCampaign() {
        ad("first", 2, 10_000, 30);
        ad("next", 1, 9_000, 30);
        jdbc.sql("UPDATE placement SET max_ads = 2").update();
        // 첫 조회에서는 first만 들어가도록 next를 길게 두어 입찰이 불리게 한다
        jdbc.sql("UPDATE creative SET duration_sec = 45 WHERE creative_id = 'cr-next'").update();
        between = () -> update("UPDATE campaign SET status = 'PAUSED' WHERE campaign_id = 'cmp-first'");

        Response response = send(mvc, request("b1"));

        assertServed(response, "PARTIAL", 15, "cr-next");
        assertThat(calledInTransaction).containsExactly(false);
        verify(bidder, times(1)).bid(any(), any());
    }

    @Test
    @DisplayName("조회 뒤 단가가 바뀌면 새 정책의 단가로 저장한다")
    void changedPrice() {
        ad("a", 1, 10_000, 30);
        between = () -> {
            update("INSERT INTO campaign_policy VALUES ('cmp-a', 2, 12000, '{}', '{}')");
            update("UPDATE campaign SET version = 2");
        };

        Response response = send(mvc, request("b1"));

        assertServed(response, "PARTIAL", 30, "cr-a");
        assertThat(jdbc.sql("SELECT cpm_krw FROM served_ad").query(Long.class).single()).isEqualTo(12_000L);
    }

    @Test
    @DisplayName("조회 뒤 승인이 취소된 소재는 내보내지 않는다")
    void unapprovedCreative() {
        ad("a", 1, 10_000, 30);
        between = () -> update("UPDATE creative SET approved = FALSE");

        assertServed(send(mvc, request("b1")), "NO_FILL", 60);
    }

    @Test
    @DisplayName("조회 뒤 비활성화된 소재는 내보내지 않는다")
    void disabledCreative() {
        ad("a", 1, 10_000, 30);
        between = () -> update("UPDATE creative SET enabled = FALSE");

        assertServed(send(mvc, request("b1")), "NO_FILL", 60);
    }

    @Test
    @DisplayName("조회 뒤 캠페인 기간이 끝나도 내보내지 않는다")
    void endedPeriod() {
        ad("a", 1, 10_000, 30);
        between = () -> update("UPDATE campaign SET ends_at = now() - interval '1 hour'");

        assertServed(send(mvc, request("b1")), "NO_FILL", 60);
    }

    @Test
    @DisplayName("조회 뒤 지면의 max_duration_sec가 줄면 새 상한으로 다시 고른다")
    void shrunkPlacement() {
        // 처음에는 45초 광고만 들어가고(남은 15초) 20초 광고는 빠진다
        ad("long", 2, 10_000, 45);
        ad("short", 1, 9_000, 20);
        between = () -> update("UPDATE placement SET max_duration_sec = 30");

        Response response = send(mvc, request("b1"));

        assertServed(response, "PARTIAL", 40, "cr-short");
    }

    @Test
    @DisplayName("직접 광고가 길어지면 첫 입찰의 DSP 광고를 버려 길이 합이 상한을 넘지 않는다")
    void longerDirectAdDropsDspAd() {
        ad("a", 1, 10_000, 30);
        bids = dsp(30);
        between = () -> update("UPDATE creative SET duration_sec = 45");

        Response response = send(mvc, request("b1"));

        assertServed(response, "PARTIAL", 15, "cr-a");
        assertThat(response.string("reason")).isEqualTo("INSUFFICIENT_ELIGIBLE_ADS");
        verify(bidder, times(1)).bid(any(), any());
    }

    @Test
    @DisplayName("직접 광고가 빠져도 DSP 광고는 다시 맞춰 저장한다")
    void keepsDspAdWhenDirectDropped() {
        ad("a", 1, 10_000, 30);
        bids = dsp(30);
        between = () -> update("UPDATE creative SET enabled = FALSE");

        Response response = send(mvc, request("b1"));

        assertServed(response, "PARTIAL", 30, "dsp-cr");
        Map<String, Object> row = jdbc.sql("SELECT * FROM served_ad").query().singleRow();
        assertThat(row).containsEntry("source", "DSP").containsEntry("campaign_ref", "buyer-1")
                .containsEntry("cpm_krw", 7_000L).containsEntry("billing_policy", "CPM_V1")
                .containsEntry("slot_index", 0);
    }

    @Test
    @DisplayName("직접 광고와 DSP 광고로 상한을 채우면 FILLED이고 DSP가 뒤에 온다")
    void filledWithDspAd() {
        ad("a", 1, 10_000, 30);
        bids = dsp(30);

        Response response = send(mvc, request("b1"));

        assertServed(response, "FILLED", 0, "cr-a", "dsp-cr");
        assertThat(response.string("reason")).isNull();
        assertThat(response.ads().get(1).get("source").asString()).isEqualTo("DSP");
    }

    @Test
    @DisplayName("남은 시간보다 긴 DSP 광고는 버리고 후보 부족을 reason에 남긴다")
    void dropsTooLongDspAd() {
        ad("a", 1, 10_000, 30);
        bids = dsp(31);

        Response response = send(mvc, request("b1"));

        assertServed(response, "PARTIAL", 30, "cr-a");
        assertThat(response.string("reason")).isEqualTo("INSUFFICIENT_ELIGIBLE_ADS");
    }

    @Test
    @DisplayName("두 번의 확인에서 모두 지면이 기기를 막으면 DSP 광고 없이 PLACEMENT_CHANGED NO_FILL이다")
    void deviceBlockedTwice() {
        ad("a", 1, 10_000, 30);
        bids = dsp(30);
        between = () -> update("UPDATE placement SET device_types = '{MOBILE}'");

        Response response = send(mvc, request("b1"));

        assertServed(response, "NO_FILL", 60);
        assertThat(response.string("reason")).isEqualTo("PLACEMENT_CHANGED");
    }

    @Test
    @DisplayName("커밋 전 DB 실패는 503이고 남은 행이 없다")
    void databaseFailureBeforeCommit() {
        ad("a", 1, 10_000, 30);
        doThrow(new DataAccessResourceFailureException("실패")).when(decisions).insertAds(any(Deadline.class), anyString(), anyList());

        assertUnavailable(send(mvc, request("b1")));

        assertNoRows();
    }

    @Test
    @DisplayName("커밋 전에 예산이 소진되면 503이고 남은 행이 없다")
    void budgetExhaustedBeforeCommit() {
        ad("a", 1, 10_000, 30);
        doAnswer(invocation -> {
            invocation.callRealMethod();
            Thread.sleep(OVER_BUDGET_MS);
            return null;
        }).when(decisions).insertAds(any(Deadline.class), anyString(), anyList());

        assertUnavailable(send(mvc, request("b1")));

        assertNoRows();
    }

    @Test
    @DisplayName("입찰이 예산을 다 쓰면 503이고 남은 행이 없다")
    void budgetExhaustedByBidder() {
        ad("a", 1, 10_000, 30);
        between = () -> sleep(OVER_BUDGET_MS);

        assertUnavailable(send(mvc, request("b1")));

        assertNoRows();
    }

    @Test
    @DisplayName("다른 트랜잭션이 캠페인 행을 잠그고 있으면 예산 안에 503이고 남은 행이 없다")
    void lockContention() throws Exception {
        ad("a", 1, 10_000, 30);
        try (Connection other = dataSource.getConnection(); Statement statement = other.createStatement()) {
            other.setAutoCommit(false);
            statement.executeUpdate("UPDATE campaign SET priority = 9");
            try {
                long started = System.nanoTime();

                assertUnavailable(send(mvc, request("b1")));

                assertThat((System.nanoTime() - started) / 1_000_000).isLessThan(3_000);
                assertNoRows();
            } finally {
                other.rollback();
            }
        }
    }

    @Test
    @DisplayName("커밋 뒤 응답 전에 예외가 나면 503이고 재시도하면 저장된 결정이 나온다")
    void failureAfterCommit() {
        ad("a", 1, 10_000, 30);
        afterDecisionCommit(() -> {
            throw new TransactionSystemException("커밋 결과를 알 수 없음");
        });

        assertRetryReturnsStoredDecision();
    }

    @Test
    @DisplayName("커밋이 예산을 넘겨 끝나면 503이고 재시도하면 저장된 결정이 나온다")
    void slowCommit() {
        ad("a", 1, 10_000, 30);
        afterDecisionCommit(() -> sleep(OVER_BUDGET_MS));

        assertRetryReturnsStoredDecision();
    }

    @Test
    @DisplayName("저장 경합에서 지면 저장된 결정을 돌려주고 광고는 하나만 남는다")
    void loserReturnsStoredDecision() {
        ad("a", 1, 10_000, 30);
        List<Response> winner = new ArrayList<>();
        AtomicBoolean once = new AtomicBoolean();
        between = () -> {
            if (once.compareAndSet(false, true)) {
                winner.add(send(mvc, request("b1")));
            }
        };

        Response loser = send(mvc, request("b1"));

        assertThat(loser.status()).isEqualTo(200);
        assertThat(loser.text()).isEqualTo(winner.getFirst().text());
        assertThat(count("ad_decision")).isOne();
        assertThat(count("served_ad")).isOne();
    }

    @Test
    @DisplayName("토큰 서명이 예산을 넘기면 503이고 결정은 남아 재시도가 그 결정을 돌려준다")
    void slowSigning() {
        ad("a", 1, 10_000, 30);
        doAnswer(invocation -> {
            sleep(OVER_BUDGET_MS);
            return invocation.callRealMethod();
        }).when(codec).sign(any(), anyString());

        assertUnavailable(send(mvc, request("b1")));

        assertStoredDecisionReturnedAfter(() -> reset(codec));
    }

    @Test
    @DisplayName("커밋 뒤 서명에 실패하면 재시도 가능한 503이고 키를 되살리면 같은 결정이 나온다")
    void signingFailure(CapturedOutput output) {
        ad("a", 1, 10_000, 30);
        doThrow(new IllegalStateException("서명 키가 설정에 없습니다 keyId=k1")).when(codec).sign(any(), anyString());

        assertUnavailable(send(mvc, request("b1")));
        assertUnavailable(send(mvc, request("b1")));

        assertThat(output).contains("응답 생성 실패").contains("keyId=k1")
                .doesNotContain("v1.k1.", "test-signing-key", "synthetic-profile-01", DecisionRequests.TOKEN);
        assertStoredDecisionReturnedAfter(() -> reset(codec));
    }

    @Test
    @DisplayName("직접 광고와 같은 mediaRef의 DSP 광고는 내보내지 않는다")
    void dropsDspAdWithSameMedia() {
        ad("a", 1, 10_000, 30);
        bids = new ExternalBids(List.of(
                new ExternalAd("buyer-1", "dsp-same", 7_000, 30, "https://media.example/cr-a.mp4")),
                ExternalResult.BID);

        Response response = send(mvc, request("b1"));

        assertServed(response, "PARTIAL", 30, "cr-a");
        assertThat(response.string("reason")).isEqualTo("INSUFFICIENT_ELIGIBLE_ADS");
    }

    @Test
    @DisplayName("DSP 광고끼리 mediaRef나 (buyerId, creativeRef)가 같으면 뒤의 것을 버린다")
    void dropsDuplicatedDspAds() {
        bids = new ExternalBids(List.of(
                new ExternalAd("buyer-1", "dsp-1", 7_000, 15, "https://dsp.example/1.mp4"),
                new ExternalAd("buyer-2", "dsp-2", 6_000, 15, "https://dsp.example/1.mp4"),
                new ExternalAd("buyer-1", "dsp-1", 5_000, 15, "https://dsp.example/2.mp4"),
                new ExternalAd("buyer-3", "dsp-3", 4_000, 15, "https://dsp.example/3.mp4")),
                ExternalResult.BID);

        assertServed(send(mvc, request("b1")), "FILLED", 30, "dsp-1", "dsp-3");
    }

    @Test
    @DisplayName("모든 입찰 광고가 버려져 광고가 없으면 reason은 NO_ELIGIBLE_AD다")
    void noFillWhenEveryBidDropped() {
        bids = dsp(61);

        Response response = send(mvc, request("b1"));

        assertServed(response, "NO_FILL", 60);
        assertThat(response.string("reason")).isEqualTo("NO_ELIGIBLE_AD");
    }

    @Test
    @DisplayName("두 번째 확인에서 직접 광고 하나만 탈락하면 나머지 직접 광고와 DSP 광고를 저장한다")
    void dropsOnlyOneDirectAdOnLastAttempt() {
        ad("a", 2, 10_000, 30);
        ad("b", 1, 9_000, 45);
        bids = dsp(15);
        // 첫 조회 뒤: a의 단가를 바꿔 다시 조회하게 하고 b를 줄여 두 번째 조회에서는 둘 다 고르게 한다
        between = () -> {
            update("INSERT INTO campaign_policy VALUES ('cmp-a', 2, 12000, '{}', '{}')");
            update("UPDATE campaign SET version = 2 WHERE campaign_id = 'cmp-a'");
            update("UPDATE creative SET duration_sec = 30 WHERE creative_id = 'cr-b'");
        };
        // 두 번째 커밋의 캠페인 잠금 직전에 다른 연결에서 a의 소재를 끈다
        AtomicInteger commits = new AtomicInteger();
        doAnswer(invocation -> {
            if (commits.incrementAndGet() == 2) {
                CompletableFuture.runAsync(() -> update(
                        "UPDATE creative SET enabled = FALSE WHERE creative_id = 'cr-a'")).join();
            }
            return invocation.callRealMethod();
        }).when(decisions).lockCampaigns(any(Deadline.class), anyList());

        Response response = send(mvc, request("b1"));

        assertServed(response, "FILLED", 15, "cr-b", "dsp-cr");
        assertThat(commits).hasValue(2);
        assertThat(response.ads().get(0).get("slotIndex").asInt()).isZero();
        assertThat(response.ads().get(1).get("slotIndex").asInt()).isEqualTo(1);
        assertThat(jdbc.sql("SELECT slot_index FROM served_ad ORDER BY slot_index").query(Integer.class).list())
                .containsExactly(0, 1);
    }

    private void assertStoredDecisionReturnedAfter(Runnable recover) {
        String stored = jdbc.sql("SELECT decision_id FROM ad_decision").query(String.class).single();
        recover.run();

        Response retry = send(mvc, request("b1"));

        assertThat(retry.status()).as(retry.text()).isEqualTo(200);
        assertThat(retry.string("decisionId")).isEqualTo(stored);
        assertThat(retry.ads()).hasSize(1);
        assertThat(count("ad_decision")).isOne();
    }

    // 조회 트랜잭션의 커밋은 그대로 두고, 입찰 뒤의 첫 커밋(결정 저장)이 끝난 직후에 끼어든다
    private void afterDecisionCommit(Runnable action) {
        AtomicBoolean armed = new AtomicBoolean();
        between = () -> armed.set(true);
        doAnswer(invocation -> {
            boolean target = armed.compareAndSet(true, false);
            invocation.callRealMethod();
            if (target) {
                action.run();
            }
            return null;
        }).when(transactionManager).commit(any());
    }

    private void assertRetryReturnsStoredDecision() {
        assertUnavailable(send(mvc, request("b1")));
        String stored = jdbc.sql("SELECT decision_id FROM ad_decision").query(String.class).single();
        reset(transactionManager);
        between = () -> {
        };

        Response retry = send(mvc, request("b1"));

        assertThat(retry.status()).isEqualTo(200);
        assertThat(retry.string("decisionId")).isEqualTo(stored);
        assertThat(retry.ads()).hasSize(1);
    }

    // 첫 응답, 재시도 응답, ad_decision, served_ad가 서로 맞는지 본다
    private void assertServed(Response response, String outcome, int remainingSec, String... creatives) {
        assertThat(response.status()).as(response.text()).isEqualTo(200);
        assertThat(response.string("outcome")).isEqualTo(outcome);
        assertThat(response.body().get("remainingDurationSec").asInt()).isEqualTo(remainingSec);
        assertThat(response.ads()).hasSize(creatives.length);
        assertThat(jdbc.sql("SELECT creative_ref FROM served_ad ORDER BY slot_index").query(String.class).list())
                .containsExactly(creatives);
        Map<String, Object> row = jdbc.sql("SELECT * FROM ad_decision").query().singleRow();
        assertThat(row).containsEntry("outcome", outcome).containsEntry("remaining_sec", remainingSec)
                .containsEntry("reason", response.string("reason"));
        assertThat(send(mvc, request("b1")).text()).isEqualTo(response.text());
    }

    private static void assertUnavailable(Response response) {
        assertThat(response.status()).as(response.text()).isEqualTo(503);
        assertThat(response.string("code")).isEqualTo("DECISION_UNAVAILABLE");
        assertThat(response.body().get("retryable").asBoolean()).isTrue();
        assertThat(response.body().get("ads")).isNull();
    }

    private void assertNoRows() {
        assertThat(count("ad_decision")).isZero();
        assertThat(count("served_ad")).isZero();
    }

    private static ExternalBids dsp(int durationSec) {
        return new ExternalBids(
                List.of(new ExternalAd("buyer-1", "dsp-cr", 7_000, durationSec, "https://dsp.example/ad.mp4")),
                ExternalResult.BID);
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    private void ad(String name, int priority, long cpmKrw, int durationSec) {
        fixtures.campaign("cmp-" + name, priority, cpmKrw);
        fixtures.creative("cr-" + name, "cmp-" + name, durationSec);
    }

    private void update(String sql) {
        jdbc.sql(sql).update();
    }

    private long count(String table) {
        return jdbc.sql("SELECT count(*) FROM " + table).query(Long.class).single();
    }
}
