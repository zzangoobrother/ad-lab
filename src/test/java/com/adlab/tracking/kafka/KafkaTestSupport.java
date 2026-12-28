package com.adlab.tracking.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.adlab.tracking.application.EventIntake;
import com.adlab.tracking.application.IntakeUnavailableException;
import com.adlab.tracking.domain.AcceptedEvent;
import com.adlab.tracking.domain.AdEventType;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.test.utils.ContainerTestUtils;

/** Kafka 테스트가 함께 쓰는 도구. 리스너는 테스트마다 직접 켜고 끈다. */
final class KafkaTestSupport {

    static final int PARTITIONS = 6;
    static final Duration TIMEOUT = Duration.ofSeconds(30);

    private KafkaTestSupport() {
    }

    static MessageListenerContainer start(KafkaListenerEndpointRegistry registry) {
        MessageListenerContainer container = registry.getListenerContainer(RawEventListener.ID);
        container.start();
        ContainerTestUtils.waitForAssignment(container, PARTITIONS);
        return container;
    }

    static void stop(KafkaListenerEndpointRegistry registry) {
        registry.getListenerContainer(RawEventListener.ID).stop();
    }

    static AcceptedEvent event(String eventId, String impressionId, AdEventType type) {
        Instant decidedAt = Instant.parse("2027-01-05T03:00:00Z");
        return new AcceptedEvent(1, "pub-1", eventId, impressionId, type,
                decidedAt.plusSeconds(3), decidedAt.plusSeconds(4));
    }

    /** 처음 보낼 때와 토픽을 다시 만든 직후에는 500ms를 넘길 수 있다. 호출자처럼 같은 ID로 다시 보낸다. */
    static void accept(EventIntake intake, AcceptedEvent event) {
        await().atMost(TIMEOUT).pollInterval(Duration.ofMillis(50)).ignoreException(IntakeUnavailableException.class)
                .until(() -> {
                    intake.accept(event);
                    return true;
                });
    }

    static Admin admin(KafkaAdmin kafkaAdmin) {
        return Admin.create(kafkaAdmin.getConfigurationProperties());
    }

    /** 그룹이 커밋한 offset. 커밋한 적이 없으면 0이다. */
    static long committed(Admin admin, String group, TopicPartition partition) throws Exception {
        OffsetAndMetadata offset = admin.listConsumerGroupOffsets(group)
                .partitionsToOffsetAndMetadata().get(10, TimeUnit.SECONDS).get(partition);
        return offset == null ? 0 : offset.offset();
    }

    static long endOffset(Admin admin, TopicPartition partition) throws Exception {
        return admin.listOffsets(Map.of(partition, OffsetSpec.latest()))
                .partitionResult(partition).get(10, TimeUnit.SECONDS).offset();
    }

    /** 모든 파티션의 끝까지 offset을 커밋할 때까지 기다린다. */
    static void awaitNoLag(KafkaAdmin kafkaAdmin, String topic, String group) {
        try (Admin admin = admin(kafkaAdmin)) {
            await().atMost(TIMEOUT).ignoreExceptions().untilAsserted(() -> {
                for (int i = 0; i < PARTITIONS; i++) {
                    TopicPartition partition = new TopicPartition(topic, i);
                    assertThat(committed(admin, group, partition)).isEqualTo(endOffset(admin, partition));
                }
            });
        }
    }
}
