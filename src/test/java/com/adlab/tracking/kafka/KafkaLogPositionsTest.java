package com.adlab.tracking.kafka;

import static com.adlab.tracking.domain.AdEventType.IMPRESSION;
import static com.adlab.tracking.kafka.KafkaTestSupport.PARTITIONS;
import static com.adlab.tracking.kafka.KafkaTestSupport.TIMEOUT;
import static com.adlab.tracking.kafka.KafkaTestSupport.event;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.adlab.support.IntegrationTest;
import com.adlab.tracking.TrackingTestData;
import com.adlab.tracking.application.EventIntake;
import com.adlab.tracking.application.LogPositions;
import com.adlab.tracking.application.LogPositions.PartitionRange;
import com.adlab.tracking.application.LogPositions.Snapshot;
import com.adlab.tracking.application.LogPositionsUnavailableException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.DescribeTopicsOptions;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.Uuid;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.AdditionalAnswers;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.test.context.TestPropertySource;

@IntegrationTest
@TestPropertySource(properties = {"adlab.kafka.topic=positions-topic", "adlab.kafka.group-id=positions-group"})
class KafkaLogPositionsTest {

    private static final String TOPIC = "positions-topic";

    @Autowired
    LogPositions logPositions;

    @Autowired
    EventIntake intake;

    @Autowired
    KafkaListenerEndpointRegistry registry;

    @Autowired
    KafkaAdmin kafkaAdmin;

    @Autowired
    KafkaSettings settings;

    @Autowired
    JdbcClient jdbc;

    // offset을 단언하므로 테스트마다 빈 토픽에서 시작한다
    @BeforeEach
    void createFreshTopic() throws Exception {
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

    @AfterEach
    void stop() {
        KafkaTestSupport.stop(registry);
    }

    @Test
    @DisplayName("새 토픽은 모든 파티션의 시작과 끝이 0이다")
    void readsEmptyTopic() {
        Snapshot snapshot = logPositions.read();

        assertThat(snapshot.sourceLog()).isEqualTo(TOPIC + "@" + topicId());
        assertThat(snapshot.partitions()).containsExactly(
                new PartitionRange(0, 0, 0), new PartitionRange(1, 0, 0), new PartitionRange(2, 0, 0),
                new PartitionRange(3, 0, 0), new PartitionRange(4, 0, 0), new PartitionRange(5, 0, 0));
    }

    @Test
    @DisplayName("보낸 만큼 끝이 늘고, 앞의 메시지를 지우면 시작이 올라간다")
    void followsSentAndDeletedRecords() throws Exception {
        for (int i = 0; i < 3; i++) {
            KafkaTestSupport.accept(intake, event("e-" + i, "imp-1", IMPRESSION));
        }

        List<PartitionRange> sent = nonEmpty(logPositions.read());
        assertThat(sent).hasSize(1);
        assertThat(sent.getFirst().start()).isZero();
        assertThat(sent.getFirst().end()).isEqualTo(3);

        TopicPartition partition = new TopicPartition(TOPIC, sent.getFirst().partition());
        try (Admin admin = KafkaTestSupport.admin(kafkaAdmin)) {
            admin.deleteRecords(Map.of(partition, RecordsToDelete.beforeOffset(2))).all().get(10, TimeUnit.SECONDS);
        }

        assertThat(nonEmpty(logPositions.read()))
                .containsExactly(new PartitionRange(partition.partition(), 2, 3));
    }

    @Test
    @DisplayName("sourceLog는 리스너가 수신 기록에 남기는 것과 같다")
    void matchesSourceLogOfReceipt() {
        KafkaTestSupport.start(registry);
        KafkaTestSupport.accept(intake, event("e-1", "imp-1", IMPRESSION));
        await().atMost(TIMEOUT).until(() -> TrackingTestData.count(jdbc, "event_receipt") > 0);

        assertThat(jdbc.sql("SELECT DISTINCT source_log FROM event_receipt").query(String.class).single())
                .isEqualTo(logPositions.read().sourceLog());
    }

    @Test
    @DisplayName("없는 토픽은 10초 안에 실패한다")
    void failsForMissingTopic() {
        var missing = new KafkaLogPositions(kafkaAdmin, settingsFor("no-such-topic"));

        assertFailsWithinLimit(missing);
    }

    @Test
    @DisplayName("broker가 답하지 않아도 10초 안에 실패한다")
    void failsWhenBrokerDoesNotAnswer() {
        var unreachable = new KafkaAdmin(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:1"));

        assertFailsWithinLimit(new KafkaLogPositions(unreachable, settings));
    }

    @Test
    @DisplayName("offset을 읽는 사이 토픽 ID가 바뀌면 실패한다")
    void failsWhenTopicIsRecreatedDuringRead() {
        assertFailsWhenSecondDescriptionIs(description ->
                new TopicDescription(TOPIC, false, description.partitions(), null, new Uuid(1, 1)));
    }

    @Test
    @DisplayName("offset을 읽는 사이 파티션이 늘면 실패한다")
    void failsWhenPartitionIsAddedDuringRead() {
        assertFailsWhenSecondDescriptionIs(description -> {
            List<TopicPartitionInfo> partitions = new ArrayList<>(description.partitions());
            partitions.add(new TopicPartitionInfo(PARTITIONS, null, List.of(), List.of()));
            return new TopicDescription(TOPIC, false, partitions, null, description.topicId());
        });
    }

    private void assertFailsWhenSecondDescriptionIs(UnaryOperator<TopicDescription> changed) {
        AtomicInteger describes = new AtomicInteger();
        var intercepted = new KafkaLogPositions(kafkaAdmin, settings, config -> {
            Admin real = Admin.create(config);
            Admin admin = mock(Admin.class, AdditionalAnswers.delegatesTo(real));
            doAnswer(call -> {
                DescribeTopicsResult result = real.describeTopics(
                        call.<java.util.Collection<String>>getArgument(0), call.getArgument(1));
                return describes.incrementAndGet() == 1 ? result : changed(result, changed);
            }).when(admin).describeTopics(anyCollection(), any(DescribeTopicsOptions.class));
            return admin;
        });

        assertThatThrownBy(intercepted::read)
                .isInstanceOf(LogPositionsUnavailableException.class)
                .hasMessageContaining("토픽이 바뀌었습니다");
        assertThat(describes).hasValue(2);
    }

    private static DescribeTopicsResult changed(DescribeTopicsResult real, UnaryOperator<TopicDescription> change)
            throws Exception {
        TopicDescription other = change.apply(real.allTopicNames().get(10, TimeUnit.SECONDS).get(TOPIC));
        DescribeTopicsResult result = mock(DescribeTopicsResult.class);
        when(result.allTopicNames()).thenReturn(KafkaFuture.completedFuture(Map.of(TOPIC, other)));
        return result;
    }

    private static void assertFailsWithinLimit(KafkaLogPositions positions) {
        long started = System.nanoTime();
        assertThatThrownBy(positions::read).isInstanceOf(LogPositionsUnavailableException.class);
        assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofSeconds(10));
    }

    private KafkaSettings settingsFor(String topic) {
        return new KafkaSettings(topic, settings.groupId(), settings.partitions(), settings.replicas(),
                settings.concurrency(), settings.retryInterval(), settings.maxPending(), settings.maxBatch());
    }

    private static List<PartitionRange> nonEmpty(Snapshot snapshot) {
        return snapshot.partitions().stream().filter(range -> range.end() > 0).toList();
    }

    private Uuid topicId() {
        return kafkaAdmin.describeTopics(TOPIC).get(TOPIC).topicId();
    }
}
