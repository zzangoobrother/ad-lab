package com.adlab.ops;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

import com.adlab.support.Fixtures;
import com.adlab.support.IntegrationTest;
import com.adlab.tracking.application.EventProcessor;
import com.adlab.tracking.domain.AcceptedEvent;
import com.adlab.tracking.domain.AdEventType;
import com.adlab.tracking.domain.ReceiptPosition;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@IntegrationTest
@AutoConfigureMockMvc
@TestPropertySource(properties = "adlab.ops.token=test-ops-token")
class OpsApiTest {

    private static final String OPS = "test-ops-token";
    private static final JsonMapper JSON = JsonMapper.builder().build();

    private final AtomicLong offset = new AtomicLong();

    @Autowired
    MockMvc mvc;

    @Autowired
    Fixtures fixtures;

    @Autowired
    EventProcessor processor;

    @Test
    @DisplayName("과금된 이벤트를 조회하고 source는 대소문자를 구분하지 않는다")
    void chargedEvent() {
        Ad ad = decide();
        process("e-1", ad.impressionId(), AdEventType.IMPRESSION);

        for (String source : new String[] {"player", "PLAYER"}) {
            Response response = ops(get("/v1/ad-events/{source}/{eventId}", source, "e-1"));

            assertThat(response.status()).as(response.text()).isEqualTo(200);
            assertThat(response.text()).isEqualTo("{\"eventId\":\"e-1\",\"status\":\"PROCESSED\","
                    + "\"billingOutcome\":\"CHARGED\",\"impressionId\":\"" + ad.impressionId() + "\",\"reason\":null}");
        }
    }

    @Test
    @DisplayName("설정에 없는 발행자는 받은 값 그대로 조회한다")
    void unknownPublisher() {
        processor.process(new AcceptedEvent(1, "Legacy", "e-1", "imp-1", AdEventType.IMPRESSION,
                Instant.now(), Instant.now()), position());

        assertThat(ops(get("/v1/ad-events/Legacy/e-1")).status()).isEqualTo(200);
        assertError(ops(get("/v1/ad-events/legacy/e-1")), 404, "NOT_FOUND");
    }

    @Test
    @DisplayName("상태별로 status와 billingOutcome을 정한다")
    void statusMapping() {
        Ad ad = decide();
        process("metric", ad.impressionId(), AdEventType.START);
        process("charged", ad.impressionId(), AdEventType.IMPRESSION);
        process("duplicate", ad.impressionId(), AdEventType.IMPRESSION);
        process("pending", "imp-unknown", AdEventType.IMPRESSION);
        processor.process(event("quarantined", ad.impressionId(), AdEventType.IMPRESSION,
                Instant.now().plusSeconds(3600)), position());

        assertEvent("metric", "PROCESSED", "NOT_CHARGED", null);
        assertEvent("charged", "PROCESSED", "CHARGED", null);
        assertEvent("duplicate", "PROCESSED", "DUPLICATE", null);
        assertEvent("pending", "PENDING_MATCH", "PENDING", null);
        assertEvent("quarantined", "QUARANTINED", "REJECTED", "FUTURE_OCCURRED_AT");
    }

    @Test
    @DisplayName("없는 이벤트와 결정은 404다")
    void notFound() {
        assertError(ops(get("/v1/ad-events/player/none")), 404, "NOT_FOUND");
        assertError(ops(get("/v1/decisions/dec-none")), 404, "NOT_FOUND");
    }

    @Test
    @DisplayName("결정은 광고의 단가까지 보여 주고 추적 토큰과 서명 키는 넣지 않는다")
    void decisionWithAds() {
        Ad ad = decide();

        Response response = ops(get("/v1/decisions/{id}", ad.decisionId()));

        assertThat(response.status()).as(response.text()).isEqualTo(200);
        assertThat(response.body().get("decisionId").asString()).isEqualTo(ad.decisionId());
        assertThat(response.body().get("outcome").asString()).isEqualTo("PARTIAL");
        assertThat(response.body().get("sessionId").asString()).isEqualTo("ps-1");
        JsonNode first = response.body().get("ads").get(0);
        assertThat(first.get("impressionId").asString()).isEqualTo(ad.impressionId());
        assertThat(first.get("cpmKrw").asLong()).isEqualTo(10_000);
        assertThat(first.get("campaignRef").asString()).isEqualTo("cmp-a");
        assertThat(response.text()).doesNotContain("trackingToken", "v1.k1", "signingKey", "viewer");
    }

    @Test
    @DisplayName("원장은 노출별 목록이고 없으면 빈 배열이다")
    void ledger() {
        Ad ad = decide();
        assertThat(ops(get("/v1/billing/ledger").param("impressionId", ad.impressionId())).text()).isEqualTo("[]");
        process("e-1", ad.impressionId(), AdEventType.IMPRESSION);

        JsonNode entries = ops(get("/v1/billing/ledger").param("impressionId", ad.impressionId())).body();

        assertThat(entries).hasSize(1);
        assertThat(entries.get(0).get("entryType").asString()).isEqualTo("CHARGE");
        assertThat(entries.get(0).get("amountMilliKrw").asLong()).isEqualTo(10_000);
        assertThat(entries.get(0).get("currency").asString()).isEqualTo("KRW");
        assertThat(entries.get(0).get("billingPolicy").asString()).isEqualTo("CPM_V1");
        assertThat(entries.get(0).get("businessDate").asString()).hasSize(10);
    }

    @Test
    @DisplayName("재처리는 미매칭에서 벗어난 건수를 돌려준다")
    void replay() {
        Ad ad = decide();
        assertThat(ops(post("/v1/ops/events/replay")).text()).isEqualTo("{\"replayed\":0}");
        assertThat(ops(post("/v1/ops/events/replay").param("limit", "1000")).status()).isEqualTo(200);
        assertThat(ops(post("/v1/ops/events/replay").param("limit", "1")).status()).isEqualTo(200);
        assertThat(ad.impressionId()).isNotBlank();
    }

    @Test
    @DisplayName("limit이 범위를 벗어나거나 ID 형식이 틀리면 400이다")
    void invalidParameters() {
        for (String limit : new String[] {"0", "1001", "-1", "abc"}) {
            assertError(ops(post("/v1/ops/events/replay").param("limit", limit)), 400, "INVALID_REQUEST");
        }
        assertError(ops(get("/v1/ad-events/player/{id}", "e".repeat(65))), 400, "INVALID_REQUEST");
        assertError(ops(get("/v1/ad-events/{source}/e-1", "한글")), 400, "INVALID_REQUEST");
        assertError(ops(get("/v1/decisions/{id}", "a b")), 400, "INVALID_REQUEST");
        assertError(ops(get("/v1/billing/ledger")), 400, "INVALID_REQUEST");
        assertError(ops(get("/v1/billing/ledger").param("impressionId", "x'y")), 400, "INVALID_REQUEST");
    }

    @Test
    @DisplayName("토큰이 없거나 틀리거나 클라이언트 토큰이면 모든 운영 API가 401이다")
    void unauthorized() {
        List<String> paths = List.of("/v1/ad-events/player/e-1", "/v1/decisions/dec-1",
                "/v1/billing/ledger?impressionId=imp-1");
        for (String token : new String[] {null, "", "wrong", "test-player-token"}) {
            paths.forEach(path -> assertError(send(get(path), token), 401, "UNAUTHORIZED"));
            assertError(send(post("/v1/ops/events/replay").param("limit", "0"), token), 401, "UNAUTHORIZED");
        }
    }

    private void assertEvent(String eventId, String status, String billingOutcome, String reason) {
        JsonNode body = ops(get("/v1/ad-events/player/{id}", eventId)).body();
        assertThat(body.get("status").asString()).as(eventId).isEqualTo(status);
        assertThat(body.get("billingOutcome").asString()).as(eventId).isEqualTo(billingOutcome);
        assertThat(body.get("reason").isNull() ? null : body.get("reason").asString()).as(eventId).isEqualTo(reason);
    }

    private static void assertError(Response response, int status, String code) {
        assertThat(response.status()).as(response.text()).isEqualTo(status);
        assertThat(response.body().get("code").asString()).isEqualTo(code);
        assertThat(response.body().get("requestId").asString()).startsWith("req-");
        assertThat(response.body().get("retryable").asBoolean()).isFalse();
        assertThat(response.body().get("message").asString()).isNotBlank();
    }

    // 결정 API로 직접 광고 1개짜리 결정을 만든다
    private Ad decide() {
        fixtures.placement("live-midroll", "LIVE", 2, 60, "SLATE");
        fixtures.campaign("cmp-a", 1, 10_000);
        fixtures.creative("cr-a", "cmp-a", 30);
        Response response = send(post("/v1/ad-decisions").contentType(MediaType.APPLICATION_JSON)
                .header("X-Client-Token", "test-player-token")
                .content(JSON.writeValueAsString(Map.of("playbackSessionId", "ps-1", "breakId", "b1",
                        "placementId", "live-midroll", "deviceType", "CTV", "contentType", "LIVE",
                        "viewerKey", "viewer-1", "requestedAds", 2, "breakDurationSec", 60))), null);
        assertThat(response.status()).as(response.text()).isEqualTo(200);
        return new Ad(response.body().get("decisionId").asString(),
                response.body().get("ads").get(0).get("impressionId").asString());
    }

    private void process(String eventId, String impressionId, AdEventType type) {
        processor.process(event(eventId, impressionId, type, Instant.now()), position());
    }

    private static AcceptedEvent event(String eventId, String impressionId, AdEventType type, Instant occurredAt) {
        Instant received = Instant.now().truncatedTo(ChronoUnit.MICROS);
        return new AcceptedEvent(1, "player", eventId, impressionId, type, occurredAt, received);
    }

    private ReceiptPosition position() {
        return new ReceiptPosition("ops-test", 0, offset.getAndIncrement());
    }

    private Response ops(MockHttpServletRequestBuilder request) {
        return send(request, OPS);
    }

    private Response send(MockHttpServletRequestBuilder request, String opsToken) {
        try {
            if (opsToken != null) {
                request.header("X-Ops-Token", opsToken);
            }
            var response = mvc.perform(request).andReturn().getResponse();
            String text = response.getContentAsString();
            return new Response(response.getStatus(), text, text.isEmpty() ? null : JSON.readTree(text));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private record Ad(String decisionId, String impressionId) {
    }

    private record Response(int status, String text, JsonNode body) {
    }
}
