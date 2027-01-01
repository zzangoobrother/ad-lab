package com.adlab.tracking.kafka;

import static com.adlab.tracking.domain.AdEventType.IMPRESSION;
import static com.adlab.tracking.kafka.KafkaTestSupport.PARTITIONS;
import static com.adlab.tracking.kafka.KafkaTestSupport.TIMEOUT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.doThrow;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

import com.adlab.support.IntegrationTest;
import com.adlab.tracking.TrackingTestData;
import com.adlab.tracking.application.EventIntake;
import com.adlab.tracking.application.LogPositions;
import com.adlab.tracking.application.LogPositionsUnavailableException;
import com.adlab.tracking.domain.AcceptedEvent;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** 수락, Kafka, worker, 마감 API를 실제 broker로 잇는다. */
@IntegrationTest
@AutoConfigureMockMvc
@TestPropertySource(properties = {"adlab.kafka.topic=settlement-topic", "adlab.kafka.group-id=settlement-group",
        "adlab.ops.token=test-ops-token", "adlab.settlement.catch-up-timeout=3s"})
class SettlementFlowTest {

    private static final String TOPIC = "settlement-topic";
    private static final JsonMapper JSON = JsonMapper.builder().build();
    // 지난 날짜라 시계를 바꾸지 않고 마감할 수 있다
    private static final Instant DECIDED_AT = Instant.parse("2026-06-15T03:00:00Z");

    // 마지막에 위치 조회만 실패시킨다. 그 전에는 실제 KafkaLogPositions를 쓴다
    @MockitoSpyBean
    LogPositions logPositions;

    @Autowired
    MockMvc mvc;

    @Autowired
    EventIntake intake;

    @Autowired
    KafkaListenerEndpointRegistry registry;

    @Autowired
    KafkaAdmin kafkaAdmin;

    @Autowired
    JdbcClient jdbc;

    @AfterEach
    void stop() {
        KafkaTestSupport.stop(registry);
    }

    @Test
    @DisplayName("처리 전에는 보류하고 처리하면 마감하며, Kafka 없이도 같은 결과를 주고, 지워진 메시지를 드러낸다")
    void settlesThroughKafka() throws Exception {
        accept("e-1", "imp-1", 10_000);
        accept("e-2", "imp-2", 9_999);

        Response held = send(finalizeDay("2026-06-15"));
        assertThat(held.status()).as(held.text()).isEqualTo(409);
        assertThat(held.body().get("code").asString()).isEqualTo("UNPROCESSED_EVENTS");
        long waiting = 0;
        for (JsonNode partition : held.body().get("details").get("partitions")) {
            waiting += partition.get("count").asLong();
        }
        // accept는 느리면 같은 ID로 다시 보내므로 메시지가 2건보다 많을 수 있다
        assertThat(waiting).isEqualTo(endOffsetSum()).isGreaterThanOrEqualTo(2);

        KafkaTestSupport.start(registry);
        await().atMost(TIMEOUT).until(() -> TrackingTestData.count(jdbc, "ledger") == 2);
        Response done = send(finalizeDay("2026-06-15"));
        assertThat(done.status()).as(done.text()).isEqualTo(200);
        assertThat(done.body().get("charges").get("count").asLong()).isEqualTo(2);
        assertThat(done.body().get("totalMilliKrw").asLong()).isEqualTo(19_999);
        assertThat(done.body().get("totalKrw").asLong()).isEqualTo(20);
        assertThat(done.body().get("lostMessages").asLong()).isZero();
        KafkaTestSupport.stop(registry);

        // 처리하기 전에 지운 메시지
        accept("e-3", "imp-3", 5_000);
        accept("e-4", "imp-4", 5_000);
        long processed = jdbc.sql("SELECT sum(next_offset)::bigint FROM billing_statement_cutoff "
                + "WHERE business_date = DATE '2026-06-15'").query(Long.class).single();
        long unprocessed = deleteAllRecords() - processed;
        assertThat(unprocessed).isGreaterThanOrEqualTo(2);

        Response lost = send(finalizeDay("2026-06-16"));
        assertThat(lost.status()).as(lost.text()).isEqualTo(409);
        assertThat(lost.body().get("code").asString()).isEqualTo("REVIEW_REQUIRED");
        long lostCount = 0;
        for (JsonNode partition : lost.body().get("details").get("lostMessages")) {
            lostCount += partition.get("count").asLong();
        }
        assertThat(lostCount).isEqualTo(unprocessed);
        Response confirmed = send(finalizeDay("2026-06-16").contentType(MediaType.APPLICATION_JSON)
                .content("{\"reviewToken\":\"" + lost.body().get("details").get("reviewToken").asString()
                        + "\",\"reviewNote\":\"보존 기간 초과 확인\"}"));
        assertThat(confirmed.status()).as(confirmed.text()).isEqualTo(200);
        assertThat(confirmed.body().get("lostMessages").asLong()).isEqualTo(unprocessed);

        doThrow(new LogPositionsUnavailableException("끊김")).when(logPositions).read();
        assertThat(send(finalizeDay("2026-06-15")).text()).isEqualTo(done.text());
        assertThat(send(finalizeDay("2026-06-17")).status()).isEqualTo(503);
    }

    private void accept(String eventId, String impressionId, long cpmKrw) {
        TrackingTestData.servedAd(jdbc, impressionId, DECIDED_AT, cpmKrw);
        KafkaTestSupport.accept(intake, new AcceptedEvent(1, "pub-1", eventId, impressionId, IMPRESSION,
                DECIDED_AT.plusSeconds(3), DECIDED_AT.plusSeconds(4)));
    }

    private long endOffsetSum() throws Exception {
        try (Admin admin = KafkaTestSupport.admin(kafkaAdmin)) {
            long sum = 0;
            for (int i = 0; i < PARTITIONS; i++) {
                sum += KafkaTestSupport.endOffset(admin, new TopicPartition(TOPIC, i));
            }
            return sum;
        }
    }

    /** @return 지운 끝 offset의 합 */
    private long deleteAllRecords() throws Exception {
        try (Admin admin = KafkaTestSupport.admin(kafkaAdmin)) {
            Map<TopicPartition, RecordsToDelete> request = new HashMap<>();
            long sum = 0;
            for (int i = 0; i < PARTITIONS; i++) {
                TopicPartition partition = new TopicPartition(TOPIC, i);
                long end = KafkaTestSupport.endOffset(admin, partition);
                sum += end;
                request.put(partition, RecordsToDelete.beforeOffset(end));
            }
            admin.deleteRecords(request).all().get(20, TimeUnit.SECONDS);
            return sum;
        }
    }

    private static MockHttpServletRequestBuilder finalizeDay(String date) {
        return post("/v1/billing/daily/{date}/finalize", date);
    }

    private Response send(MockHttpServletRequestBuilder request) throws Exception {
        var response = mvc.perform(request.header("X-Ops-Token", "test-ops-token")).andReturn().getResponse();
        String text = response.getContentAsString(StandardCharsets.UTF_8);
        return new Response(response.getStatus(), text, JSON.readTree(text));
    }

    private record Response(int status, String text, JsonNode body) {
    }
}
