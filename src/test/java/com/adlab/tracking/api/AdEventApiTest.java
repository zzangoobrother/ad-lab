package com.adlab.tracking.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

import com.adlab.shared.token.TrackingToken;
import com.adlab.shared.token.TrackingTokenCodec;
import com.adlab.support.Fixtures;
import com.adlab.support.IntegrationTest;
import com.adlab.tracking.application.EventIntake;
import com.adlab.tracking.application.IntakeOverloadedException;
import com.adlab.tracking.application.IntakeUnavailableException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.convention.TestBean;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.test.web.servlet.MockMvc;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@IntegrationTest
@TestPropertySource(properties = "adlab.intake=sync")
@AutoConfigureMockMvc
@ExtendWith(OutputCaptureExtension.class)
class AdEventApiTest {

    private static final String CLIENT_TOKEN = "test-player-token";
    private static final JsonMapper JSON = JsonMapper.builder().build();
    private static final SettableClock CLOCK = new SettableClock();

    @TestBean
    Clock clock;

    static Clock clock() {
        return CLOCK;
    }

    @MockitoSpyBean
    EventIntake intake;

    @Autowired
    MockMvc mvc;

    @Autowired
    TrackingTokenCodec codec;

    @Autowired
    Fixtures fixtures;

    @Autowired
    JdbcClient jdbc;

    private Instant now;

    @BeforeEach
    void setUp() {
        now = Instant.now().truncatedTo(ChronoUnit.MICROS);
        CLOCK.now = now;
    }

    @Test
    @DisplayName("결정 API가 준 토큰으로 IMPRESSION을 보내면 202이고 원장 1건이 생긴다")
    void chargesImpressionOfRealDecision() {
        fixtures.placement("live-midroll", "LIVE", 2, 60, "SLATE");
        fixtures.campaign("cmp-a", 1, 10_000);
        fixtures.creative("cr-a", "cmp-a", 30);
        Response decision = send("/v1/ad-decisions", CLIENT_TOKEN, JSON.writeValueAsString(Map.of(
                "playbackSessionId", "ps-1", "breakId", "b1", "placementId", "live-midroll", "deviceType", "CTV",
                "contentType", "LIVE", "viewerKey", "viewer-1", "requestedAds", 2, "breakDurationSec", 60)));
        assertThat(decision.status()).as(decision.text()).isEqualTo(200);
        JsonNode ad = decision.body().get("ads").get(0);
        Map<String, Object> event = event(ad.get("impressionId").asString(), ad.get("trackingToken").asString());

        Response response = send(event);

        assertThat(response.status()).as(response.text()).isEqualTo(202);
        assertThat(response.text()).isEqualTo("{\"eventId\":\"event-1\",\"status\":\"ACCEPTED\"}");
        assertProcessed("event-1", "CHARGED");
        assertThat(jdbc.sql("SELECT amount_milli_krw FROM ledger").query(Long.class).list()).containsExactly(10_000L);
    }

    @Test
    @DisplayName("source는 대소문자를 구분하지 않고 저장은 인증된 clientId로 하며 receivedAt은 서버 시각이다")
    void storesAuthenticatedPublisher() {
        Map<String, Object> event = signedEvent();
        event.put("source", "PLAYER");

        assertThat(send(event).status()).isEqualTo(202);

        assertProcessed("event-1", "PENDING_MATCH");
        Map<String, Object> row = jdbc.sql("""
                        SELECT publisher_id, extract(epoch FROM received_at) * 1000000 AS received_micros
                        FROM event_identity
                        """).query().singleRow();
        assertThat(row.get("publisher_id")).isEqualTo("player");
        assertThat(((Number) row.get("received_micros")).longValue())
                .isEqualTo(ChronoUnit.MICROS.between(Instant.EPOCH, now));
    }

    @Test
    @DisplayName("토큰이 없거나 틀리면 401이며 본문이 깨졌거나 커도 401이 먼저다")
    void unauthorized() {
        for (String token : new String[] {null, "wrong"}) {
            assertError(send("/v1/ad-events", token, "{"), 401, "UNAUTHORIZED", false);
            assertError(send("/v1/ad-events", token, "x".repeat(10_000)), 401, "UNAUTHORIZED", false);
        }
        assertNeverAccepted();
    }

    @Test
    @DisplayName("source가 인증된 clientId와 다르면 403 SOURCE_MISMATCH다")
    void sourceMismatch() {
        Map<String, Object> event = signedEvent();
        event.put("source", "ssai");

        assertError(send(event), 403, "SOURCE_MISMATCH", false);
        assertNeverAccepted();
    }

    @Test
    @DisplayName("변조, 만료, 다른 impressionId는 모두 같은 403 INVALID_TOKEN이고 토큰을 남기지 않는다")
    void invalidTokens(CapturedOutput output) {
        String valid = token("imp-1", now.plus(Duration.ofDays(7)));
        List<Response> responses = List.of(
                send(event("imp-1", valid.substring(0, valid.length() - 2) + "__")),
                send(event("imp-1", "not-a-token")),
                send(event("imp-1", "v1.k1." + "a".repeat(3_000))),
                send(event("imp-1", token("imp-1", now))),
                send(event("imp-1", token("imp-1", now.minusSeconds(1)))),
                send(event("imp-2", valid)));

        responses.forEach(response -> {
            assertError(response, 403, "INVALID_TOKEN", false);
            assertThat(response.string("message")).isEqualTo(responses.getFirst().string("message"));
            assertThat(response.text()).doesNotContain("v1.k1");
        });
        assertThat(output).doesNotContain(valid, "v1.k1.");
        assertNeverAccepted();
    }

    @Test
    @DisplayName("receiveUntil 직전까지는 받는다")
    void acceptsJustBeforeReceiveUntil() {
        Response response = send(event("imp-1", token("imp-1", now.plus(1, ChronoUnit.MICROS))));

        assertThat(response.status()).as(response.text()).isEqualTo(202);
    }

    @Test
    @DisplayName("형식이 틀리거나 빠진 값, 모르는 type과 schemaVersion, 시간대 없는 시각은 400이다")
    void invalidRequests(CapturedOutput output) {
        List<Consumer<Map<String, Object>>> changes = List.of(
                body -> body.put("type", "CLICK"),
                body -> body.put("type", "impression"),
                body -> body.put("type", 0),
                body -> body.put("schemaVersion", 2),
                body -> body.put("schemaVersion", 1.5),
                body -> body.remove("schemaVersion"),
                body -> body.put("eventId", "has space"),
                body -> body.put("eventId", "e".repeat(65)),
                body -> body.remove("eventId"),
                body -> body.put("impressionId", "한글"),
                body -> body.remove("source"),
                body -> body.remove("trackingToken"),
                body -> body.remove("occurredAt"),
                body -> body.put("occurredAt", "2026-12-27T12:00:03"),
                body -> body.put("occurredAt", "2026-12-27"),
                body -> body.put("occurredAt", 1_800_000_000),
                body -> body.put("occurredAt", "1999-12-31T23:59:59Z"),
                body -> body.put("occurredAt", "2100-01-01T00:00:00Z"));
        String token = token("imp-1", now.plus(Duration.ofDays(7)));

        changes.forEach(change -> {
            Map<String, Object> body = event("imp-1", token);
            change.accept(body);
            assertError(send(body), 400, "INVALID_REQUEST", false);
        });
        String valid = JSON.writeValueAsString(event("imp-1", token));
        String duplicated = valid.substring(0, valid.length() - 1) + ",\"eventId\":\"event-2\"}";
        for (String body : new String[] {duplicated, valid.substring(0, valid.length() - 1), "null", ""}) {
            assertError(send("/v1/ad-events", CLIENT_TOKEN, body), 400, "INVALID_REQUEST", false);
        }
        assertThat(output).doesNotContain(token);
        assertNeverAccepted();
    }

    @Test
    @DisplayName("본문 8,192바이트까지는 받고 넘으면 413이다")
    void limitsBodySize() {
        String body = JSON.writeValueAsString(signedEvent());

        assertError(send("/v1/ad-events", CLIENT_TOKEN, pad(body, 8_193)), 413, "PAYLOAD_TOO_LARGE", false);
        assertNeverAccepted();
        assertThat(send("/v1/ad-events", CLIENT_TOKEN, pad(body, 8_192)).status()).isEqualTo(202);
    }

    @Test
    @DisplayName("광고 결정 API에도 같은 본문 상한을 건다")
    void limitsDecisionBodySize() {
        assertError(send("/v1/ad-decisions", CLIENT_TOKEN, pad("{}", 8_193)), 413, "PAYLOAD_TOO_LARGE", false);
        assertError(send("/v1/ad-decisions", CLIENT_TOKEN, pad("{}", 8_192)), 400, "INVALID_REQUEST", false);
    }

    @Test
    @DisplayName("저장을 확인할 수 없으면 503, 한도를 넘으면 429이고 재시도할 수 있다")
    void intakeFailures() {
        doThrow(new IntakeUnavailableException("실패")).when(intake).accept(any());
        assertError(send(signedEvent()), 503, "INTAKE_UNAVAILABLE", true);

        doThrow(new IntakeOverloadedException("과부하")).when(intake).accept(any());
        assertError(send(signedEvent()), 429, "INTAKE_OVERLOADED", true);
        assertNothingStored();
    }

    // 처리 방식에 기대는 확인은 아래 두 곳에 모은다. 수락이 비동기인 방식에서도 쓸 수 있게 기다린다
    private void assertProcessed(String eventId, String state) {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        List<String> states = states(eventId);
        while (!states.equals(List.of(state)) && System.nanoTime() < deadline) {
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
            states = states(eventId);
        }
        assertThat(states).containsExactly(state);
    }

    // 비동기로 처리하는 방식에서는 표가 늦게 채워지므로, 수락을 부르지 않았는지도 본다
    private void assertNeverAccepted() {
        verify(intake, never()).accept(any());
        assertNothingStored();
    }

    private void assertNothingStored() {
        assertThat(count("event_receipt")).isZero();
        assertThat(count("event_identity")).isZero();
    }

    private List<String> states(String eventId) {
        return jdbc.sql("SELECT state FROM event_identity WHERE event_id = :eventId")
                .param("eventId", eventId)
                .query(String.class)
                .list();
    }

    private long count(String table) {
        return jdbc.sql("SELECT count(*) FROM " + table).query(Long.class).single();
    }

    private String token(String impressionId, Instant receiveUntil) {
        return codec.sign(new TrackingToken(impressionId, "ps-1", now.minusSeconds(10),
                now.plusSeconds(890), receiveUntil), "k1");
    }

    private Map<String, Object> signedEvent() {
        return event("imp-1", token("imp-1", now.plus(Duration.ofDays(7))));
    }

    private Map<String, Object> event(String impressionId, String trackingToken) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("schemaVersion", 1);
        body.put("eventId", "event-1");
        body.put("source", "player");
        body.put("impressionId", impressionId);
        body.put("type", "IMPRESSION");
        body.put("occurredAt", now.atOffset(ZoneOffset.ofHours(9)).toString());
        body.put("trackingToken", trackingToken);
        return body;
    }

    // ASCII 본문을 공백으로 늘린다
    private static String pad(String body, int bytes) {
        return body + " ".repeat(bytes - body.length());
    }

    private Response send(Map<String, Object> body) {
        return send("/v1/ad-events", CLIENT_TOKEN, JSON.writeValueAsString(body));
    }

    private Response send(String path, String clientToken, String body) {
        try {
            var builder = post(path).contentType(MediaType.APPLICATION_JSON).content(body);
            if (clientToken != null) {
                builder.header("X-Client-Token", clientToken);
            }
            var response = mvc.perform(builder).andReturn().getResponse();
            String text = response.getContentAsString();
            return new Response(response.getStatus(), text, text.isEmpty() ? null : JSON.readTree(text));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static void assertError(Response response, int status, String code, boolean retryable) {
        assertThat(response.status()).as(response.text()).isEqualTo(status);
        assertThat(response.string("code")).isEqualTo(code);
        assertThat(response.string("requestId")).startsWith("req-");
        assertThat(response.body().get("retryable").asBoolean()).isEqualTo(retryable);
    }

    private record Response(int status, String text, JsonNode body) {

        String string(String field) {
            return body.get(field).asString();
        }
    }

    private static final class SettableClock extends Clock {

        private volatile Instant now = Instant.now();

        @Override
        public Instant instant() {
            return now;
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            throw new UnsupportedOperationException();
        }
    }
}
