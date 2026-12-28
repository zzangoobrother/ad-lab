package com.adlab.serving.api;

import static com.adlab.serving.api.DecisionRequests.TOKEN;
import static com.adlab.serving.api.DecisionRequests.request;
import static com.adlab.serving.api.DecisionRequests.send;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doReturn;

import com.adlab.serving.api.DecisionRequests.Response;
import com.adlab.shared.token.TrackingToken;
import com.adlab.shared.token.TrackingTokenCodec;
import com.adlab.support.Fixtures;
import com.adlab.support.IntegrationTest;
import com.adlab.support.MutableClock;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.bean.override.convention.TestBean;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.test.web.servlet.MockMvc;

@IntegrationTest
@AutoConfigureMockMvc
class AdDecisionApiTest {

    @TestBean
    Clock clock;

    static Clock clock() {
        return new MutableClock();
    }

    @MockitoSpyBean
    TrackingTokenCodec codec;

    @Autowired
    MockMvc mvc;

    @Autowired
    Fixtures fixtures;

    @Autowired
    JdbcClient jdbc;

    @BeforeEach
    void setUp() {
        ((MutableClock) clock).reset();
        fixtures.placement(DecisionRequests.PLACEMENT, "LIVE", 2, 60, "SLATE");
    }

    @Test
    @DisplayName("상한만큼 채우면 FILLED이고 reason은 null이며 단가를 노출하지 않는다")
    void filled() {
        ad("a", 2, 10_000, 30);
        ad("b", 1, 9_000, 30);

        Response response = send(mvc, request("b1"));

        assertThat(response.status()).isEqualTo(200);
        assertThat(response.string("outcome")).isEqualTo("FILLED");
        assertThat(response.string("reason")).isNull();
        assertThat(response.string("decisionId")).startsWith("dec-");
        assertThat(response.ads()).hasSize(2);
        assertThat(response.ads().get(0).get("slotIndex").asInt()).isZero();
        assertThat(response.ads().get(0).get("source").asString()).isEqualTo("DIRECT");
        assertThat(response.ads().get(0).get("impressionId").asString()).startsWith("imp-");
        assertThat(response.ads().get(1).get("mediaRef").asString()).isEqualTo("https://media.example/cr-b.mp4");
        assertThat(response.body().get("remainingDurationSec").asInt()).isZero();
        assertThat(response.string("fallback")).isNull();
        assertThat(response.text()).doesNotContain("cpm", "campaign", "cmp-", "billing");
    }

    @Test
    @DisplayName("추적 토큰은 노출, 세션, 결정 시각, 15분 재생 기한, 7일 수신 기한을 담는다")
    void tokenBindsDecision() {
        ad("a", 1, 10_000, 30);

        Response response = send(mvc, request("b1"));
        TrackingToken token = codec.verify(response.ads().get(0).get("trackingToken").asString());

        assertThat(token.impressionId()).isEqualTo(response.ads().get(0).get("impressionId").asString());
        assertThat(token.sessionId()).isEqualTo("ps-1");
        assertThat(token.playUntil()).isEqualTo(token.decidedAt().plus(Duration.ofMinutes(15)));
        assertThat(token.receiveUntil()).isEqualTo(token.decidedAt().plus(Duration.ofDays(7)));
        assertThat(token.playUntil().toString()).isEqualTo(response.string("playUntil"));
    }

    @Test
    @DisplayName("결정 시점의 조건을 served_ad에 저장한다")
    void storesSnapshot() {
        ad("a", 1, 10_000, 30);

        send(mvc, request("b1"));

        Map<String, Object> row = jdbc.sql("SELECT * FROM served_ad").query().singleRow();
        assertThat(row).containsEntry("campaign_ref", "cmp-a").containsEntry("creative_ref", "cr-a")
                .containsEntry("cpm_krw", 10_000L).containsEntry("currency", "KRW")
                .containsEntry("billing_policy", "CPM_V1").containsEntry("source", "DIRECT")
                .containsEntry("duration_sec", 30).containsEntry("slot_index", 0);
        assertThat(jdbc.sql("SELECT signing_key_id FROM ad_decision").query(String.class).single()).isEqualTo("k1");
    }

    @Test
    @DisplayName("LIVE 60초에 30초 광고 1개면 PARTIAL이고 남은 30초는 SLATE다")
    void partial() {
        ad("a", 1, 10_000, 30);

        Response response = send(mvc, request("b1"));

        assertThat(response.status()).isEqualTo(200);
        assertThat(response.string("outcome")).isEqualTo("PARTIAL");
        assertThat(response.string("reason")).isEqualTo("INSUFFICIENT_ELIGIBLE_ADS");
        assertThat(response.body().get("remainingDurationSec").asInt()).isEqualTo(30);
        assertThat(response.string("fallback")).isEqualTo("SLATE");
    }

    @Test
    @DisplayName("광고가 없으면 200 NO_FILL이고 ads는 빈 배열이다")
    void noFill() {
        Response response = send(mvc, request("b1"));

        assertThat(response.status()).isEqualTo(200);
        assertThat(response.string("outcome")).isEqualTo("NO_FILL");
        assertThat(response.string("reason")).isEqualTo("NO_ELIGIBLE_AD");
        assertThat(response.ads()).isEmpty();
        assertThat(response.body().get("remainingDurationSec").asInt()).isEqualTo(60);
    }

    @Test
    @DisplayName("지면 상한이 요청 수보다 작으면 지면 상한만큼 채워도 FILLED다")
    void filledByPlacementLimit() {
        jdbc.sql("UPDATE placement SET max_ads = 1").update();
        ad("a", 1, 10_000, 30);

        Response response = send(mvc, request("b1"));

        assertThat(response.string("outcome")).isEqualTo("FILLED");
        assertThat(response.body().get("remainingDurationSec").asInt()).isEqualTo(30);
        assertThat(response.string("fallback")).isEqualTo("SLATE");
    }

    @Test
    @DisplayName("같은 요청을 다시 보내면 그사이 조건이 바뀌어도 응답 본문이 완전히 같다")
    void retryReturnsSameBody() {
        ad("a", 1, 10_000, 30);
        Response first = send(mvc, request("b1"));
        jdbc.sql("UPDATE campaign SET status = 'PAUSED'").update();
        jdbc.sql("UPDATE placement SET device_types = '{MOBILE}', max_ads = 1").update();

        Response retry = send(mvc, request("b1"));

        assertThat(retry.status()).isEqualTo(200);
        assertThat(retry.text()).isEqualTo(first.text());
        assertThat(count("ad_decision")).isOne();
    }

    @Test
    @DisplayName("활성 키를 바꿔도 이전 결정의 재시도 응답은 토큰까지 같고 새 결정만 새 키를 쓴다")
    void retryUsesOriginalSigningKey() {
        ad("a", 1, 10_000, 30);
        Response first = send(mvc, request("b1"));
        doReturn("k2").when(codec).activeKeyId();

        Response retry = send(mvc, request("b1"));
        Response next = send(mvc, request("b2"));

        assertThat(retry.text()).isEqualTo(first.text());
        assertThat(next.ads().get(0).get("trackingToken").asString()).startsWith("v1.k2.");
    }

    @Test
    @DisplayName("같은 키에 다른 내용을 보내면 409이며 만료 뒤에도 410보다 409가 먼저다")
    void conflict() {
        send(mvc, request("b1"));
        Map<String, Object> other = request("b1");
        other.put("deviceType", "MOBILE");

        assertError(send(mvc, other), 409, "DECISION_CONFLICT", false);
        ((MutableClock) clock).advance(Duration.ofMinutes(15));
        assertError(send(mvc, other), 409, "DECISION_CONFLICT", false);
    }

    @Test
    @DisplayName("fingerprint는 요청의 각 값이 달라지면 409가 된다")
    void conflictForEveryField() {
        send(mvc, request("b1"));
        Map<String, Object> changes = Map.of("placementId", "other", "contentType", "VOD",
                "viewerKey", "synthetic-profile-02", "requestedAds", 1, "breakDurationSec", 30);

        changes.forEach((field, value) -> {
            Map<String, Object> other = request("b1");
            other.put(field, value);
            assertError(send(mvc, other), 409, "DECISION_CONFLICT", false);
        });
    }

    @Test
    @DisplayName("재생 허용 15분이 지난 뒤의 재시도는 410이다")
    void expired() {
        send(mvc, request("b1"));
        ((MutableClock) clock).advance(Duration.ofMinutes(15));

        assertError(send(mvc, request("b1")), 410, "DECISION_EXPIRED", false);
    }

    @Test
    @DisplayName("viewerKey는 어디에도 저장하지 않는다")
    void doesNotStoreViewerKey() {
        ad("a", 1, 10_000, 30);
        send(mvc, request("b1"));

        List<String> rows = jdbc.sql("""
                        SELECT row_to_json(d)::text FROM ad_decision d
                        UNION ALL SELECT row_to_json(a)::text FROM served_ad a
                        """).query(String.class).list();

        assertThat(rows).hasSize(2).noneMatch(row -> row.contains("synthetic-profile-01"));
    }

    @Test
    @DisplayName("토큰이 없거나 틀리면 401이며 본문이 깨져 있어도 401이 먼저다")
    void unauthorized() {
        assertError(send(mvc, null, "{}"), 401, "UNAUTHORIZED", false);
        assertError(send(mvc, "wrong", "{}"), 401, "UNAUTHORIZED", false);
        assertError(send(mvc, "", "{"), 401, "UNAUTHORIZED", false);
        assertThat(count("ad_decision")).isZero();
    }

    @Test
    @DisplayName("모르는 지면은 UNKNOWN_PLACEMENT, 지면과 맞지 않는 기기와 contentType은 PLACEMENT_MISMATCH다")
    void placementErrors() {
        assertError(sendWith(body -> body.put("placementId", "nope")), 400, "UNKNOWN_PLACEMENT", false);
        assertError(sendWith(body -> body.put("contentType", "VOD")), 400, "PLACEMENT_MISMATCH", false);
        jdbc.sql("UPDATE placement SET device_types = '{MOBILE}'").update();
        assertError(send(mvc, request("b1")), 400, "PLACEMENT_MISMATCH", false);
        assertThat(count("ad_decision")).isZero();
    }

    @Test
    @DisplayName("범위를 벗어난 값, 모르는 enum, 형식이 틀린 ID, 빠진 값은 400이다")
    void invalidRequests() {
        List<Consumer<Map<String, Object>>> changes = List.of(
                body -> body.put("requestedAds", 0),
                body -> body.put("requestedAds", 3),
                body -> body.put("breakDurationSec", 0),
                body -> body.put("breakDurationSec", 61),
                body -> body.put("deviceType", "TOASTER"),
                body -> body.put("contentType", "RADIO"),
                body -> body.put("playbackSessionId", "has space"),
                body -> body.put("breakId", "a".repeat(65)),
                body -> body.put("placementId", "한글"),
                body -> body.put("viewerKey", ""),
                body -> body.remove("viewerKey"),
                body -> body.remove("requestedAds"),
                body -> body.remove("deviceType"));

        changes.forEach(change -> assertError(sendWith(change), 400, "INVALID_REQUEST", false));
        assertError(send(mvc, TOKEN, "{\"breakId\":"), 400, "INVALID_REQUEST", false);
        assertError(send(mvc, TOKEN, "null"), 400, "INVALID_REQUEST", false);
        assertThat(count("ad_decision")).isZero();
    }

    @Test
    @DisplayName("소수 정수, 숫자 enum, 중복 키는 400이다")
    void rejectsLenientJson() {
        assertError(sendWith(body -> body.put("requestedAds", 1.5)), 400, "INVALID_REQUEST", false);
        assertError(sendWith(body -> body.put("deviceType", 0)), 400, "INVALID_REQUEST", false);
        assertError(sendWith(body -> body.put("contentType", "0")), 400, "INVALID_REQUEST", false);
        String duplicated = """
                {"playbackSessionId":"ps-1","breakId":"b1","placementId":"live-midroll","deviceType":"CTV",
                 "contentType":"LIVE","viewerKey":"v","requestedAds":1,"requestedAds":2,"breakDurationSec":60}
                """;
        assertError(send(mvc, TOKEN, duplicated), 400, "INVALID_REQUEST", false);
        assertThat(count("ad_decision")).isZero();
    }

    private Response sendWith(Consumer<Map<String, Object>> change) {
        Map<String, Object> body = request("b1");
        change.accept(body);
        return send(mvc, body);
    }

    private static void assertError(Response response, int status, String code, boolean retryable) {
        assertThat(response.status()).as(response.text()).isEqualTo(status);
        assertThat(response.string("code")).isEqualTo(code);
        assertThat(response.string("message")).isNotBlank();
        assertThat(response.string("requestId")).startsWith("req-");
        assertThat(response.body().get("retryable").asBoolean()).isEqualTo(retryable);
    }

    private void ad(String name, int priority, long cpmKrw, int durationSec) {
        fixtures.campaign("cmp-" + name, priority, cpmKrw);
        fixtures.creative("cr-" + name, "cmp-" + name, durationSec);
    }

    private long count(String table) {
        return jdbc.sql("SELECT count(*) FROM " + table).query(Long.class).single();
    }
}
