package com.adlab.tracking.kafka;

import static com.adlab.tracking.domain.AdEventType.IMPRESSION;
import static com.adlab.tracking.kafka.KafkaTestSupport.PARTITIONS;
import static com.adlab.tracking.kafka.KafkaTestSupport.TIMEOUT;
import static com.adlab.tracking.kafka.KafkaTestSupport.event;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.adlab.support.IntegrationTest;
import com.adlab.tracking.TrackingTestData;
import com.adlab.tracking.application.EventIntake;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.utils.Utils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.test.context.TestPropertySource;

/** 토픽을 다시 만들면 offset이 0부터 시작한다. 옛 수신 기록과 같은 위치여도 새 메시지를 처리해야 한다. */
@IntegrationTest
@TestPropertySource(properties = {"adlab.kafka.topic=recreate-topic", "adlab.kafka.group-id=recreate-group"})
class TopicRecreationTest {

    private static final String TOPIC = "recreate-topic";
    private static final String GROUP = "recreate-group";

    @Autowired
    EventIntake intake;

    @Autowired
    KafkaListenerEndpointRegistry registry;

    @Autowired
    KafkaAdmin kafkaAdmin;

    @Autowired
    JdbcClient jdbc;

    // 테스트마다 새 토픽에서 시작해야 첫 메시지가 offset 0이 된다
    @BeforeEach
    void createFreshTopic() throws Exception {
        recreateTopic();
    }

    @AfterEach
    void stop() {
        KafkaTestSupport.stop(registry);
    }

    @Test
    @DisplayName("리스너를 멈춘 사이에 토픽을 다시 만들면 같은 위치의 새 노출은 REPLAYED가 아니라 CHARGED다")
    void chargesAfterRecreatedWhileStopped() throws Exception {
        chargesAfterRecreation(false);
    }

    @Test
    @DisplayName("리스너를 켠 채 토픽을 다시 만들어도 같은 위치의 새 노출은 CHARGED다")
    void chargesAfterRecreatedWhileRunning() throws Exception {
        chargesAfterRecreation(true);
    }

    private void chargesAfterRecreation(boolean keepRunning) throws Exception {
        String before = "imp-before";
        String after = impressionInSamePartition(before);
        for (String impressionId : List.of(before, after)) {
            TrackingTestData.servedAd(jdbc, impressionId, Instant.parse("2027-01-05T03:00:00Z"), 10_000);
        }
        KafkaTestSupport.start(registry);
        KafkaTestSupport.accept(intake, event("e-before", before, IMPRESSION));
        awaitLedger(1);
        KafkaTestSupport.awaitNoLag(kafkaAdmin, TOPIC, GROUP);
        if (!keepRunning) {
            KafkaTestSupport.stop(registry);
        }

        recreateTopic();
        KafkaTestSupport.accept(intake, event("e-after", after, IMPRESSION));
        if (!keepRunning) {
            KafkaTestSupport.start(registry);
        }

        awaitLedger(2);
        assertThat(TrackingTestData.state(jdbc, "e-after")).isEqualTo("CHARGED");
        // 두 이벤트가 같은 파티션의 offset 0에 저장됐고, 토픽 ID만 다르다
        List<String> positions = jdbc.sql("""
                        SELECT partition_no || ':' || log_offset FROM event_receipt
                        WHERE disposition = 'CHARGED'
                        """)
                .query(String.class)
                .list();
        assertThat(positions).containsExactly(partitionOf(before) + ":0", partitionOf(before) + ":0");
        assertThat(jdbc.sql("SELECT count(DISTINCT source_log) FROM event_receipt WHERE disposition = 'CHARGED'")
                .query(Long.class).single()).isEqualTo(2);
    }

    private void recreateTopic() throws Exception {
        try (Admin admin = KafkaTestSupport.admin(kafkaAdmin)) {
            Uuid old = topicId();
            admin.deleteTopics(List.of(TOPIC)).all().get(20, TimeUnit.SECONDS);
            await().atMost(TIMEOUT).ignoreExceptions().until(() -> {
                admin.createTopics(List.of(new NewTopic(TOPIC, PARTITIONS, (short) 1))).all()
                        .get(10, TimeUnit.SECONDS);
                return true;
            });
            await().atMost(TIMEOUT).ignoreExceptions().until(() -> !topicId().equals(old));
        }
    }

    private Uuid topicId() {
        return kafkaAdmin.describeTopics(TOPIC).get(TOPIC).topicId();
    }

    // Kafka 기본 분배 방식과 같은 계산이다
    private static int partitionOf(String key) {
        return Utils.toPositive(Utils.murmur2(key.getBytes(UTF_8))) % PARTITIONS;
    }

    private static String impressionInSamePartition(String other) {
        return IntStream.range(0, 1_000)
                .mapToObj(i -> "imp-after-" + i)
                .filter(id -> partitionOf(id) == partitionOf(other))
                .findFirst()
                .orElseThrow();
    }

    private void awaitLedger(long expected) {
        await().atMost(TIMEOUT).untilAsserted(() ->
                assertThat(TrackingTestData.count(jdbc, "ledger")).isEqualTo(expected));
    }
}
