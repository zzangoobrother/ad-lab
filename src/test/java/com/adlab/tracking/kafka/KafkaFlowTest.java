package com.adlab.tracking.kafka;

import static com.adlab.tracking.domain.AdEventType.IMPRESSION;
import static com.adlab.tracking.kafka.KafkaTestSupport.TIMEOUT;
import static com.adlab.tracking.kafka.KafkaTestSupport.event;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.adlab.support.IntegrationTest;
import com.adlab.tracking.TrackingTestData;
import com.adlab.tracking.application.EventIntake;
import java.time.Duration;
import java.util.List;
import org.apache.kafka.clients.admin.TopicDescription;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.test.context.TestPropertySource;

@IntegrationTest
@TestPropertySource(properties = {"adlab.kafka.topic=flow-topic", "adlab.kafka.group-id=flow-group"})
class KafkaFlowTest {

    @Autowired
    List<EventIntake> intakes;

    @Autowired
    KafkaListenerEndpointRegistry registry;

    @Autowired
    KafkaAdmin admin;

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
    @DisplayName("같은 이벤트를 10번 수락해도 원장은 1건이고 수신 위치에는 토픽 ID가 남는다")
    void chargesOnce() {
        TrackingTestData.servedAd(jdbc, "imp-1", java.time.Instant.parse("2027-01-05T03:00:00Z"), 10_000);
        assertThat(intakes).singleElement().isInstanceOf(KafkaEventIntake.class);
        TopicDescription topic = admin.describeTopics("flow-topic").get("flow-topic");
        assertThat(topic.partitions()).hasSize(6);

        for (int i = 0; i < 10; i++) {
            KafkaTestSupport.accept(intakes.get(0), event("e-1", "imp-1", IMPRESSION));
        }

        await().atMost(TIMEOUT).untilAsserted(() ->
                assertThat(TrackingTestData.count(jdbc, "event_receipt")).isGreaterThanOrEqualTo(10));
        await().during(Duration.ofSeconds(1)).atMost(TIMEOUT).untilAsserted(() ->
                assertThat(TrackingTestData.count(jdbc, "ledger")).isOne());
        assertThat(jdbc.sql("SELECT DISTINCT source_log FROM event_receipt").query(String.class).list())
                .containsExactly("flow-topic@" + topic.topicId());
    }
}
