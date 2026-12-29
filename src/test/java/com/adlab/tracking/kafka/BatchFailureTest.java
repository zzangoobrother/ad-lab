package com.adlab.tracking.kafka;

import static com.adlab.tracking.domain.AdEventType.IMPRESSION;
import static com.adlab.tracking.kafka.KafkaTestSupport.TIMEOUT;
import static com.adlab.tracking.kafka.KafkaTestSupport.event;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;

import com.adlab.billing.LedgerRepository;
import com.adlab.support.IntegrationTest;
import com.adlab.tracking.TrackingTestData;
import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

/**
 * 두 파티션에 걸친 메시지 가운데 하나가 DB 오류를 내는 경우. poll이 어떻게 나뉘는지는 정해지지 않으므로
 * 어떻게 나뉘어도 맞는 것만 본다. 섞인 목록 하나의 실패 처리는 {@link RawEventListenerTest}에서 본다.
 */
@IntegrationTest
@TestPropertySource(properties = {
        "adlab.kafka.topic=batch-failure-topic",
        "adlab.kafka.group-id=batch-failure-group",
        "adlab.kafka.concurrency=1",
        "adlab.kafka.retry-interval=100ms"})
class BatchFailureTest {

    private static final String TOPIC = "batch-failure-topic";
    private static final String GROUP = "batch-failure-group";

    @Autowired
    KafkaListenerEndpointRegistry registry;

    @Autowired
    KafkaAdmin kafkaAdmin;

    @Autowired
    AcceptedEventCodec codec;

    @Autowired
    JdbcClient jdbc;

    @MockitoSpyBean
    LedgerRepository ledger;

    @AfterEach
    void stop() {
        KafkaTestSupport.stop(registry);
    }

    @Test
    @DisplayName("묶음 가운데 하나가 DB 오류를 내면 앞의 것은 커밋되고 그 메시지부터 다시 처리해 빠짐없이 과금한다")
    void commitsBeforeFailedRecord() throws Exception {
        List<String> names = List.of("a0", "bad", "a2", "b0", "b1");
        names.forEach(name -> TrackingTestData.servedAd(
                jdbc, "imp-" + name, Instant.parse("2027-01-05T03:00:00Z"), 10_000));
        AtomicBoolean broken = new AtomicBoolean(true);
        AtomicInteger attempts = new AtomicInteger();
        doAnswer(call -> {
            if (broken.get() && "imp-bad".equals(call.getArgument(0))) {
                attempts.incrementAndGet();
                throw new DataAccessResourceFailureException("DB 연결 실패(테스트)");
            }
            return call.callRealMethod();
        }).when(ledger).insertCharge(anyString(), anyLong(), any(), anyString(), any());
        doAnswer(call -> {
            Collection<LedgerRepository.NewCharge> charges = call.getArgument(0);
            if (broken.get() && charges.stream().anyMatch(charge -> "imp-bad".equals(charge.impressionId()))) {
                throw new DataAccessResourceFailureException("DB 연결 실패(테스트)");
            }
            return call.callRealMethod();
        }).when(ledger).insertCharges(any(), any());

        try (Admin admin = KafkaTestSupport.admin(kafkaAdmin)) {
            TopicPartition first = new TopicPartition(TOPIC, 0);
            TopicPartition second = new TopicPartition(TOPIC, 1);
            long firstStart = KafkaTestSupport.endOffset(admin, first);
            long secondStart = KafkaTestSupport.endOffset(admin, second);
            send(0, "a0", "bad", "a2");
            send(1, "b0", "b1");
            KafkaTestSupport.start(registry);

            await().atMost(TIMEOUT).untilAsserted(() ->
                    assertThat(KafkaTestSupport.committed(admin, GROUP, first)).isEqualTo(firstStart + 1));
            await().during(Duration.ofSeconds(1)).atMost(TIMEOUT).untilAsserted(() -> {
                assertThat(KafkaTestSupport.committed(admin, GROUP, first)).isEqualTo(firstStart + 1);
                assertThat(charged()).contains("imp-a0").doesNotContain("imp-bad", "imp-a2");
                // 다른 파티션도 처리한 것보다 더 커밋하지 않는다
                long processed = jdbc.sql("SELECT count(*) FROM event_receipt WHERE partition_no = 1")
                        .query(Long.class).single();
                assertThat(KafkaTestSupport.committed(admin, GROUP, second))
                        .isLessThanOrEqualTo(secondStart + processed);
            });
            // 실패한 메시지를 계속 다시 처리한다
            await().atMost(TIMEOUT).until(() -> attempts.get() >= 3);
            broken.set(false);

            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(charged())
                    .containsExactlyInAnyOrder("imp-a0", "imp-bad", "imp-a2", "imp-b0", "imp-b1"));
            KafkaTestSupport.awaitNoLag(kafkaAdmin, TOPIC, GROUP);
            assertThat(TrackingTestData.count(jdbc, "event_receipt")).isEqualTo(5);
            assertThat(jdbc.sql("""
                            SELECT log_offset FROM event_receipt
                            WHERE partition_no = 0 AND disposition = 'CHARGED' ORDER BY log_offset
                            """)
                    .query(Long.class).list()).containsExactly(firstStart, firstStart + 1, firstStart + 2);
        }
    }

    private List<String> charged() {
        return jdbc.sql("SELECT impression_id FROM ledger").query(String.class).list();
    }

    private void send(int partition, String... names) throws Exception {
        try (Producer<String, byte[]> producer = new KafkaProducer<>(
                Map.of("bootstrap.servers", kafkaAdmin.getConfigurationProperties().get("bootstrap.servers")),
                new StringSerializer(), new ByteArraySerializer())) {
            for (String name : names) {
                byte[] value = codec.encode(event("e-" + name, "imp-" + name, IMPRESSION));
                producer.send(new ProducerRecord<>(TOPIC, partition, "imp-" + name, value)).get(10, TimeUnit.SECONDS);
            }
        }
    }
}
