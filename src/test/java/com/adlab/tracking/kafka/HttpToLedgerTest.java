package com.adlab.tracking.kafka;

import static com.adlab.tracking.kafka.KafkaTestSupport.TIMEOUT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

import com.adlab.support.Fixtures;
import com.adlab.support.IntegrationTest;
import com.adlab.tracking.TrackingTestData;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** 광고 요청, 이벤트 수락, Kafka, worker, 원장을 한 번에 잇는다. */
@IntegrationTest
@AutoConfigureMockMvc
@TestPropertySource(properties = {"adlab.kafka.topic=http-topic", "adlab.kafka.group-id=http-group"})
class HttpToLedgerTest {

    private static final JsonMapper JSON = JsonMapper.builder().build();

    @Autowired
    MockMvc mvc;

    @Autowired
    Fixtures fixtures;

    @Autowired
    KafkaListenerEndpointRegistry registry;

    @Autowired
    JdbcClient jdbc;

    @BeforeEach
    void start() {
        KafkaTestSupport.start(registry);
    }

    @AfterEach
    void stop() {
        KafkaTestSupport.stop(registry);
    }

    @Test
    @DisplayName("결정한 광고 2개의 노출을 각각 10번 보내도 광고마다 결정 단가로 한 번만 과금한다")
    void chargesEachAdOnce() throws Exception {
        fixtures.placement("live-midroll", "LIVE", 2, 60, "SLATE");
        fixtures.campaign("cmp-a", 2, 10_000);
        fixtures.creative("cr-a", "cmp-a", 30);
        fixtures.campaign("cmp-b", 1, 9_999);
        fixtures.creative("cr-b", "cmp-b", 30);
        MockHttpServletResponse decision = send("/v1/ad-decisions", Map.of(
                "playbackSessionId", "ps-1", "breakId", "b1", "placementId", "live-midroll", "deviceType", "CTV",
                "contentType", "LIVE", "viewerKey", "viewer-1", "requestedAds", 2, "breakDurationSec", 60));
        assertThat(decision.getStatus()).as(decision.getContentAsString()).isEqualTo(200);
        JsonNode ads = JSON.readTree(decision.getContentAsString()).get("ads");
        assertThat(ads).hasSize(2);

        for (JsonNode ad : ads) {
            String impressionId = ad.get("impressionId").asString();
            Map<String, Object> event = Map.of(
                    "schemaVersion", 1, "eventId", "e-" + ad.get("slotIndex").asInt(), "source", "PLAYER",
                    "impressionId", impressionId, "type", "IMPRESSION", "occurredAt", Instant.now().toString(),
                    "trackingToken", ad.get("trackingToken").asString());
            for (int i = 0; i < 10; i++) {
                // 첫 전송은 500ms를 넘겨 503일 수 있다. 재생기처럼 같은 ID로 다시 보낸다
                await().atMost(TIMEOUT).pollInterval(Duration.ofMillis(50))
                        .until(() -> send("/v1/ad-events", event).getStatus() == 202);
            }
        }

        await().atMost(TIMEOUT).untilAsserted(() ->
                assertThat(TrackingTestData.count(jdbc, "event_receipt")).isGreaterThanOrEqualTo(20));
        await().during(Duration.ofSeconds(1)).atMost(TIMEOUT).untilAsserted(() -> assertThat(
                jdbc.sql("""
                        SELECT s.creative_ref || '=' || l.amount_milli_krw
                        FROM ledger l JOIN served_ad s USING (impression_id) ORDER BY 1
                        """).query(String.class).list()).containsExactly("cr-a=10000", "cr-b=9999"));
    }

    private MockHttpServletResponse send(String path, Map<String, Object> body) throws Exception {
        return mvc.perform(post(path).contentType(MediaType.APPLICATION_JSON)
                .header("X-Client-Token", "test-player-token")
                .content(JSON.writeValueAsString(body))).andReturn().getResponse();
    }
}
