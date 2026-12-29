package com.adlab.tracking.kafka;

import static com.adlab.tracking.domain.AdEventType.IMPRESSION;
import static com.adlab.tracking.domain.AdEventType.START;
import static com.adlab.tracking.kafka.KafkaTestSupport.PARTITIONS;
import static com.adlab.tracking.kafka.KafkaTestSupport.TIMEOUT;
import static com.adlab.tracking.kafka.KafkaTestSupport.event;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;

import com.adlab.billing.LedgerRepository;
import com.adlab.support.IntegrationTest;
import com.adlab.tracking.TrackingTestData;
import com.adlab.tracking.application.EventBatchProcessor;
import com.adlab.tracking.application.EventIntake;
import com.adlab.tracking.domain.AcceptedEvent;
import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.listener.BatchMessageListener;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.test.utils.ContainerTestUtils;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

/** 재처리와 DB 오류(T09). 토픽 재생성은 {@link TopicRecreationTest}에서 본다. */
@IntegrationTest
@TestPropertySource(properties = {
        "adlab.kafka.topic=replay-topic",
        "adlab.kafka.group-id=replay-group",
        "adlab.kafka.retry-interval=100ms"})
class RawEventListenerReplayTest {

    private static final String TOPIC = "replay-topic";
    private static final String GROUP = "replay-group";
    private static final TopicPartition SAME_PARTITION = new TopicPartition(TOPIC, 0);

    @Autowired
    RawEventListener listener;

    @Autowired
    AcceptedEventCodec codec;

    @Autowired
    @Qualifier(KafkaConfig.CONTAINER_FACTORY)
    ConcurrentKafkaListenerContainerFactory<String, byte[]> factory;

    @Autowired
    EventIntake intake;

    @Autowired
    KafkaListenerEndpointRegistry registry;

    @Autowired
    KafkaAdmin kafkaAdmin;

    @Autowired
    JdbcClient jdbc;

    @MockitoSpyBean
    LedgerRepository ledger;

    @MockitoSpyBean
    EventBatchProcessor batchProcessor;

    // 앞 테스트가 남긴 메시지는 수신 기록이 비워졌으므로, 되감으면 새 메시지처럼 처리된다. 먼저 지운다
    @BeforeEach
    void deleteOldRecords() throws Exception {
        try (Admin admin = admin()) {
            Map<TopicPartition, RecordsToDelete> all = new HashMap<>();
            for (int partition = 0; partition < PARTITIONS; partition++) {
                // -1은 파티션의 끝이다
                all.put(new TopicPartition(TOPIC, partition), RecordsToDelete.beforeOffset(-1));
            }
            admin.deleteRecords(all).all().get(10, TimeUnit.SECONDS);
        }
    }

    @AfterEach
    void stop() {
        KafkaTestSupport.stop(registry);
    }

    @Test
    @DisplayName("그룹 offset을 처음으로 되돌려 다시 읽어도 원장 건수와 합계가 같다")
    void keepsLedgerAfterRewind() throws Exception {
        served("imp-1", "imp-2", "imp-3");
        KafkaTestSupport.start(registry);
        for (int i = 1; i <= 3; i++) {
            KafkaTestSupport.accept(intake, event("e-" + i, "imp-" + i, IMPRESSION));
        }
        awaitCount("ledger", 3);
        awaitNoLag();
        long receipts = TrackingTestData.count(jdbc, "event_receipt");
        KafkaTestSupport.stop(registry);

        try (Admin admin = admin()) {
            Map<TopicPartition, OffsetAndMetadata> zero = new HashMap<>();
            for (int partition = 0; partition < PARTITIONS; partition++) {
                zero.put(new TopicPartition(TOPIC, partition), new OffsetAndMetadata(0));
            }
            admin.alterConsumerGroupOffsets(GROUP, zero).all().get(10, TimeUnit.SECONDS);
        }
        KafkaTestSupport.start(registry);
        awaitNoLag();

        assertThat(TrackingTestData.count(jdbc, "ledger")).isEqualTo(3);
        assertThat(jdbc.sql("SELECT sum(amount_milli_krw) FROM ledger").query(Long.class).single()).isEqualTo(30_000);
        assertThat(TrackingTestData.count(jdbc, "event_receipt")).isEqualTo(receipts);
    }

    @Test
    @DisplayName("DB 실패가 이어지는 동안 offset은 실패한 메시지를 넘지 않고, 재시작 뒤 복구하면 모두 한 번씩 과금한다")
    void holdsOffsetAcrossRestart() throws Exception {
        served("imp-a", "imp-b");
        AtomicBoolean broken = new AtomicBoolean(true);
        List<String> attempts = failChargesOfFirstWhile(broken);
        List<Integer> rolledBack = recordRolledBackBatches();
        try (Admin admin = admin()) {
            long first = KafkaTestSupport.endOffset(admin, SAME_PARTITION);
            sendToSamePartition(charge("a"), charge("b"));
            KafkaTestSupport.start(registry);

            assertStuck(admin, first, attempts);
            KafkaTestSupport.stop(registry);
            assertThat(KafkaTestSupport.committed(admin, GROUP, SAME_PARTITION)).isLessThanOrEqualTo(first);

            attempts.clear();
            KafkaTestSupport.start(registry);
            assertStuck(admin, first, attempts);
            broken.set(false);

            assertBothChargedOnce(first);
            // 한 건만 전달된 poll로 우연히 통과한 것이 아니다
            assertThat(rolledBack).contains(2);
        }
    }

    @Test
    @DisplayName("DB 실패 중에 리밸런스로 파티션이 다른 consumer에게 넘어가도 건너뛰지 않는다")
    void holdsOffsetAcrossRebalance() throws Exception {
        served("imp-a", "imp-b");
        AtomicBoolean broken = new AtomicBoolean(true);
        List<String> attempts = failChargesOfFirstWhile(broken);
        List<Integer> rolledBack = recordRolledBackBatches();
        // 같은 그룹의 두 번째 컨테이너. 첫 번째가 빠지면 모든 파티션을 넘겨받는다
        ConcurrentMessageListenerContainer<String, byte[]> second = factory.createContainer(TOPIC);
        second.setBeanName("second");
        second.getContainerProperties().setGroupId(GROUP);
        second.getContainerProperties().setMessageListener((BatchMessageListener<String, byte[]>) listener::onMessages);
        try (Admin admin = admin()) {
            long first = KafkaTestSupport.endOffset(admin, SAME_PARTITION);
            // 두 건이 한 poll에 함께 오도록 켜기 전에 보낸다
            sendToSamePartition(charge("a"), charge("b"));
            KafkaTestSupport.start(registry);
            // 두 번째가 들어오기 전에 첫 번째 컨테이너가 이 메시지에서 실패했음을 먼저 확인한다
            await().atMost(TIMEOUT).until(() -> !attempts.isEmpty());
            assertThat(attempts).noneMatch(thread -> thread.startsWith("second-"));
            second.start();
            await().atMost(TIMEOUT).until(() -> !second.getAssignedPartitions().isEmpty());

            KafkaTestSupport.stop(registry);
            ContainerTestUtils.waitForAssignment(second, PARTITIONS);
            attempts.clear();
            assertStuck(admin, first, attempts);
            assertThat(attempts).allMatch(thread -> thread.startsWith("second-"));
            broken.set(false);

            assertBothChargedOnce(first);
            assertThat(rolledBack).contains(2);
        } finally {
            second.stop();
        }
    }

    /** 첫 메시지의 과금만 실패시키고, 시도한 스레드 이름을 모은다. */
    private List<String> failChargesOfFirstWhile(AtomicBoolean broken) {
        List<String> attempts = new CopyOnWriteArrayList<>();
        doAnswer(call -> {
            if (broken.get() && "imp-a".equals(call.getArgument(0))) {
                attempts.add(Thread.currentThread().getName());
                throw new DataAccessResourceFailureException("DB 연결 실패(테스트)");
            }
            return call.callRealMethod();
        }).when(ledger).insertCharge(anyString(), anyLong(), any(), anyString(), any());
        // 묶음 저장도 실패해야 한다
        doAnswer(call -> {
            Collection<LedgerRepository.NewCharge> charges = call.getArgument(0);
            if (broken.get() && charges.stream().anyMatch(charge -> "imp-a".equals(charge.impressionId()))) {
                throw new DataAccessResourceFailureException("DB 연결 실패(테스트)");
            }
            return call.callRealMethod();
        }).when(ledger).insertCharges(any(), any());
        return attempts;
    }

    /** 롤백된 묶음의 크기를 모은다. */
    private List<Integer> recordRolledBackBatches() {
        List<Integer> sizes = new CopyOnWriteArrayList<>();
        doAnswer(call -> {
            try {
                return call.callRealMethod();
            } catch (RuntimeException e) {
                sizes.add(call.<List<?>>getArgument(0).size());
                throw e;
            }
        }).when(batchProcessor).process(anyList());
        return sizes;
    }

    private static AcceptedEvent charge(String name) {
        return event("e-" + name, "imp-" + name, IMPRESSION);
    }

    // key가 다르면 파티션이 갈릴 수 있으므로 파티션을 지정해 보낸다. 다시 보내지 않으므로 건수가 정확하다
    private void sendToSamePartition(AcceptedEvent... events) throws Exception {
        try (Producer<String, byte[]> producer = new KafkaProducer<>(
                Map.of("bootstrap.servers", kafkaAdmin.getConfigurationProperties().get("bootstrap.servers")),
                new StringSerializer(), new ByteArraySerializer())) {
            for (AcceptedEvent event : events) {
                producer.send(new ProducerRecord<>(TOPIC, SAME_PARTITION.partition(), event.impressionId(),
                        codec.encode(event))).get(10, TimeUnit.SECONDS);
            }
        }
    }

    // 여러 번 재시도한 뒤에도 커밋한 offset과 DB가 그대로인지 잠시 지켜본다
    private void assertStuck(Admin admin, long first, List<String> attempts) {
        await().atMost(TIMEOUT).until(() -> attempts.size() >= 3);
        await().during(Duration.ofSeconds(1)).atMost(TIMEOUT).untilAsserted(() -> {
            assertThat(KafkaTestSupport.committed(admin, GROUP, SAME_PARTITION)).isLessThanOrEqualTo(first);
            assertThat(TrackingTestData.count(jdbc, "ledger")).isZero();
            assertThat(TrackingTestData.count(jdbc, "event_receipt")).isZero();
        });
    }

    private void assertBothChargedOnce(long first) {
        awaitCount("ledger", 2);
        awaitNoLag();
        assertThat(jdbc.sql("SELECT impression_id FROM ledger").query(String.class).list())
                .containsExactlyInAnyOrder("imp-a", "imp-b");
        assertThat(jdbc.sql("SELECT log_offset FROM event_receipt WHERE disposition = 'CHARGED' ORDER BY log_offset")
                .query(Long.class).list()).containsExactly(first, first + 1);
        assertThat(TrackingTestData.count(jdbc, "event_receipt")).isEqualTo(2);
    }

    @Test
    @DisplayName("DB 오류가 두 번 나도 같은 메시지를 다시 처리하고 건너뛰지 않는다")
    void retriesDatabaseErrors() throws Exception {
        served("imp-1");
        DataAccessResourceFailureException failure = new DataAccessResourceFailureException("DB 연결 실패(테스트)");
        doThrow(failure).doThrow(failure).doCallRealMethod()
                .when(ledger).insertCharge(anyString(), anyLong(), any(), anyString(), any());
        doThrow(failure).doThrow(failure).doCallRealMethod()
                .when(ledger).insertCharges(any(), any());
        List<Integer> rolledBack = recordRolledBackBatches();

        // 같은 key이므로 같은 파티션이다. 뒤의 메시지가 앞의 실패를 앞지를 수 없다.
        // 두 건이 한 poll에 함께 오도록 켜기 전에 보낸다
        sendToSamePartition(event("e-1", "imp-1", IMPRESSION), event("e-2", "imp-1", START));
        KafkaTestSupport.start(registry);

        await().atMost(TIMEOUT).untilAsserted(() -> {
            assertThat(TrackingTestData.count(jdbc, "impression_event")).isEqualTo(2);
            assertThat(TrackingTestData.count(jdbc, "ledger")).isOne();
        });
        assertThat(TrackingTestData.state(jdbc, "e-1")).isEqualTo("CHARGED");
        assertThat(TrackingTestData.count(jdbc, "event_receipt")).isEqualTo(2);
        assertThat(jdbc.sql("SELECT count(*) FROM event_receipt WHERE disposition = 'QUARANTINED'")
                .query(Long.class).single()).isZero();
        // 두 번의 실패는 각각 묶음과 한 건 처리에서 일어나고, 세 번째 묶음이 성공한다
        verify(ledger, atLeast(2)).insertCharge(anyString(), anyLong(), any(), anyString(), any());
        verify(ledger, atLeast(3)).insertCharges(any(), any());
        assertThat(rolledBack).containsExactly(2, 2);
    }

    private void served(String... impressionIds) {
        for (String id : impressionIds) {
            TrackingTestData.servedAd(jdbc, id, Instant.parse("2027-01-05T03:00:00Z"), 10_000);
        }
    }

    private void awaitCount(String table, long expected) {
        await().atMost(TIMEOUT).untilAsserted(() ->
                assertThat(TrackingTestData.count(jdbc, table)).isEqualTo(expected));
    }

    private void awaitNoLag() {
        KafkaTestSupport.awaitNoLag(kafkaAdmin, TOPIC, GROUP);
    }

    private Admin admin() {
        return KafkaTestSupport.admin(kafkaAdmin);
    }
}
