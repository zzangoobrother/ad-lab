package com.adlab.shared;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.head;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.options;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

import com.adlab.billing.LedgerRepository;
import com.adlab.shared.token.TrackingToken;
import com.adlab.shared.token.TrackingTokenCodec;
import com.adlab.support.Fixtures;
import com.adlab.support.IntegrationTest;
import com.adlab.tracking.application.EventIntake;
import com.adlab.tracking.application.EventProcessor;
import com.adlab.tracking.application.IntakeOverloadedException;
import com.adlab.tracking.application.IntakeUnavailableException;
import com.adlab.tracking.application.PendingReplayer;
import com.adlab.tracking.domain.AcceptedEvent;
import com.adlab.tracking.domain.AdEventType;
import com.adlab.tracking.domain.ReceiptPosition;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Instant;
import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.test.web.servlet.MockMvc;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@IntegrationTest
@AutoConfigureMockMvc
@TestPropertySource(properties = {"adlab.intake=sync", "management.prometheus.metrics.export.enabled=true"})
class AdMetricsTest {

    private static final JsonMapper JSON = JsonMapper.builder().build();

    @Autowired
    MockMvc mvc;

    @Autowired
    MeterRegistry registry;

    @Autowired
    Fixtures fixtures;

    @Autowired
    TrackingTokenCodec codec;

    @Autowired
    EventProcessor processor;

    @Autowired
    PendingReplayer replayer;

    @MockitoSpyBean
    EventIntake intake;

    @MockitoSpyBean
    LedgerRepository ledger;

    @Test
    @DisplayName("PARTIAL 결정과 CHARGED 처리 뒤 해당 태그가 1씩 늘고 Prometheus에 나온다")
    void recordsDecisionAndCharge() throws Exception {
        fixtures.placement("live-midroll", "LIVE", 2, 60, "SLATE");
        fixtures.campaign("cmp-a", 1, 10_000);
        fixtures.creative("cr-a", "cmp-a", 30);
        long decisions = timer("adlab.decision", "outcome", "PARTIAL", "reason", "INSUFFICIENT_ELIGIBLE_ADS");
        long accepted = timer("adlab.event.intake", "result", "accepted");
        double charged = processed("CHARGED");

        JsonNode ad = decide("b1", 200).get("ads").get(0);
        sendEvent("e-1", ad.get("impressionId").asString(), ad.get("trackingToken").asString(), 202);

        assertThat(timer("adlab.decision", "outcome", "PARTIAL", "reason", "INSUFFICIENT_ELIGIBLE_ADS"))
                .isEqualTo(decisions + 1);
        assertThat(timer("adlab.event.intake", "result", "accepted")).isEqualTo(accepted + 1);
        assertThat(processed("CHARGED")).isEqualTo(charged + 1);

        var response = mvc.perform(get("/actuator/prometheus")).andReturn().getResponse();
        assertThat(response.getStatus()).isEqualTo(200);
        String scrape = response.getContentAsString();
        assertThat(scrape).contains(
                "adlab_decision_seconds_bucket{", "adlab_event_intake_seconds_bucket{",
                "adlab_event_processed_total{", "outcome=\"PARTIAL\"", "disposition=\"CHARGED\"");
        assertThat(scrape).doesNotContain(ad.get("impressionId").asString(), "cmp-a", "live-midroll");
    }

    @Test
    @DisplayName("FILLED의 reason은 none이고 실패한 결정은 outcome=error와 오류 코드다")
    void recordsFilledAndErrors() {
        fixtures.placement("live-midroll", "LIVE", 1, 60, "SLATE");
        fixtures.campaign("cmp-a", 1, 10_000);
        fixtures.creative("cr-a", "cmp-a", 30);
        long filled = timer("adlab.decision", "outcome", "FILLED", "reason", "none");
        long conflict = timer("adlab.decision", "outcome", "error", "reason", "DECISION_CONFLICT");

        decide("b1", 200);
        decide("b1", 409, "viewer-2");

        assertThat(timer("adlab.decision", "outcome", "FILLED", "reason", "none")).isEqualTo(filled + 1);
        assertThat(timer("adlab.decision", "outcome", "error", "reason", "DECISION_CONFLICT"))
                .isEqualTo(conflict + 1);
    }

    @Test
    @DisplayName("수락 실패와 거절을 result로 구분한다")
    void recordsIntakeResults() {
        long unavailable = timer("adlab.event.intake", "result", "unavailable");
        long overloaded = timer("adlab.event.intake", "result", "overloaded");
        long rejected = timer("adlab.event.intake", "result", "rejected");
        String token = codec.sign(new TrackingToken("imp-1", "ps-1", Instant.now(), Instant.now().plusSeconds(900),
                Instant.now().plusSeconds(3600)), "k1");

        sendEvent("e-1", "imp-1", "not-a-token", 403);
        doThrow(new IntakeUnavailableException("실패")).when(intake).accept(any());
        sendEvent("e-1", "imp-1", token, 503);
        doThrow(new IntakeOverloadedException("과부하")).when(intake).accept(any());
        sendEvent("e-1", "imp-1", token, 429);

        assertThat(timer("adlab.event.intake", "result", "rejected")).isEqualTo(rejected + 1);
        assertThat(timer("adlab.event.intake", "result", "unavailable")).isEqualTo(unavailable + 1);
        assertThat(timer("adlab.event.intake", "result", "overloaded")).isEqualTo(overloaded + 1);
    }

    @Test
    @DisplayName("POST가 아닌 요청은 수락 지표에 세지 않는다")
    void countsOnlyPost() throws Exception {
        long before = intakeTotal();

        mvc.perform(options("/v1/ad-events"));
        mvc.perform(get("/v1/ad-events"));
        mvc.perform(head("/v1/ad-events"));

        assertThat(intakeTotal()).isEqualTo(before);
    }

    private long intakeTotal() {
        return registry.find("adlab.event.intake").timers().stream().mapToLong(Timer::count).sum();
    }

    @Test
    @DisplayName("롤백된 처리는 세지 않고, 재처리 결과와 깨진 메시지의 격리는 센다")
    void countsOnlyCommitted() {
        fixtures.placement("live-midroll", "LIVE", 2, 60, "SLATE");
        fixtures.campaign("cmp-a", 1, 10_000);
        fixtures.creative("cr-a", "cmp-a", 30);
        String impressionId = decide("b1", 200).get("ads").get(0).get("impressionId").asString();
        double charged = processed("CHARGED");
        double pending = processed("PENDING_MATCH");
        double quarantined = processed("QUARANTINED");
        double replayed = processed("REPLAYED");
        AcceptedEvent event = event("e-1", impressionId);
        doThrow(new IllegalStateException("원장 실패"))
                .when(ledger).insertCharge(anyString(), anyLong(), any(LocalDate.class), anyString(), any());

        assertThatThrownBy(() -> processor.process(event, new ReceiptPosition("m", 0, 1)))
                .isInstanceOf(IllegalStateException.class);
        assertThat(processed("CHARGED")).isEqualTo(charged);

        org.mockito.Mockito.reset(ledger);
        processor.quarantineRaw(new byte[] {0}, "broken", new ReceiptPosition("m", 0, 2));
        processor.quarantineRaw(new byte[] {0}, "broken", new ReceiptPosition("m", 0, 2));
        processor.process(event("e-2", "imp-later"), new ReceiptPosition("m", 0, 3));

        assertThat(processed("QUARANTINED")).isEqualTo(quarantined + 1);
        assertThat(processed("REPLAYED")).isEqualTo(replayed + 1);
        assertThat(processed("PENDING_MATCH")).isEqualTo(pending + 1);
        assertThat(replayer.replay(10)).isZero();
        assertThat(processed("PENDING_MATCH")).isEqualTo(pending + 1);
    }

    @Test
    @DisplayName("재처리로 과금한 것도 처리 결과로 센다")
    void countsReplayedPending() {
        fixtures.placement("live-midroll", "LIVE", 2, 60, "SLATE");
        fixtures.campaign("cmp-a", 1, 10_000);
        fixtures.creative("cr-a", "cmp-a", 30);
        String impressionId = decide("b1", 200).get("ads").get(0).get("impressionId").asString();
        // 결정보다 먼저 도착한 것처럼 미매칭 행을 만든다
        jdbcInsertPending("e-9", impressionId);
        double charged = processed("CHARGED");

        assertThat(replayer.replay(10)).isOne();

        assertThat(processed("CHARGED")).isEqualTo(charged + 1);
    }

    @Autowired
    org.springframework.jdbc.core.simple.JdbcClient jdbc;

    private void jdbcInsertPending(String eventId, String impressionId) {
        jdbc.sql("""
                        INSERT INTO event_identity (publisher_id, event_id, payload_hash, impression_id, type,
                                                    occurred_at, received_at, schema_version, state)
                        VALUES ('player', :eventId, 'hash', :impressionId, 'IMPRESSION', now(), now(), 1,
                                'PENDING_MATCH')
                        """)
                .param("eventId", eventId)
                .param("impressionId", impressionId)
                .update();
    }

    private static AcceptedEvent event(String eventId, String impressionId) {
        Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
        return new AcceptedEvent(1, "player", eventId, impressionId, AdEventType.IMPRESSION, now, now);
    }

    private long timer(String name, String... tags) {
        Timer timer = registry.find(name).tags(tags).timer();
        return timer == null ? 0 : timer.count();
    }

    private double processed(String disposition) {
        Counter counter = registry.find("adlab.event.processed").tags("disposition", disposition).counter();
        return counter == null ? 0 : counter.count();
    }

    private JsonNode decide(String breakId, int status) {
        return decide(breakId, status, "viewer-1");
    }

    private JsonNode decide(String breakId, int status, String viewerKey) {
        return send("/v1/ad-decisions", Map.of("playbackSessionId", "ps-1", "breakId", breakId,
                "placementId", "live-midroll", "deviceType", "CTV", "contentType", "LIVE", "viewerKey", viewerKey,
                "requestedAds", 2, "breakDurationSec", 60), status);
    }

    private void sendEvent(String eventId, String impressionId, String token, int status) {
        send("/v1/ad-events", Map.of("schemaVersion", 1, "eventId", eventId, "source", "player",
                "impressionId", impressionId, "type", "IMPRESSION", "occurredAt", Instant.now().toString(),
                "trackingToken", token), status);
    }

    private JsonNode send(String path, Map<String, Object> body, int status) {
        try {
            var response = mvc.perform(post(path).contentType(MediaType.APPLICATION_JSON)
                            .header("X-Client-Token", "test-player-token")
                            .content(JSON.writeValueAsString(body)))
                    .andReturn().getResponse();
            assertThat(response.getStatus()).as(response.getContentAsString()).isEqualTo(status);
            return JSON.readTree(response.getContentAsString());
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}
