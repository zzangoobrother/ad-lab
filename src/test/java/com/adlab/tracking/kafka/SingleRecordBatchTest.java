package com.adlab.tracking.kafka;

import static com.adlab.tracking.domain.AdEventType.IMPRESSION;
import static com.adlab.tracking.kafka.KafkaTestSupport.event;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import com.adlab.support.IntegrationTest;
import com.adlab.tracking.TrackingTestData;
import com.adlab.tracking.application.EventBatchProcessor;
import com.adlab.tracking.application.EventProcessor;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

/** {@code max-batch=1}은 실제 poll에서도 한 건씩 처리하는 경로를 쓴다. */
@IntegrationTest
@TestPropertySource(properties = {
        "adlab.kafka.topic=single-topic",
        "adlab.kafka.group-id=single-group",
        "adlab.kafka.max-batch=1",
        // 컨텍스트가 캐시에 남아도 공유 PostgreSQL의 연결을 많이 차지하지 않게 한다
        "spring.datasource.hikari.maximum-pool-size=5"})
class SingleRecordBatchTest {

    private static final String TOPIC = "single-topic";

    @Autowired
    KafkaListenerEndpointRegistry registry;

    @Autowired
    KafkaAdmin kafkaAdmin;

    @Autowired
    AcceptedEventCodec codec;

    @Autowired
    JdbcClient jdbc;

    @MockitoSpyBean
    EventProcessor processor;

    @MockitoSpyBean
    EventBatchProcessor batchProcessor;

    @AfterEach
    void stop() {
        KafkaTestSupport.stop(registry);
    }

    @Test
    @DisplayName("미리 쌓인 메시지 여러 건도 한 건씩 처리해 모두 과금하고 묶음 처리는 부르지 않는다")
    void processesOneByOne() throws Exception {
        List<String> names = List.of("1", "2", "3");
        try (Producer<String, byte[]> producer = new KafkaProducer<>(
                Map.of("bootstrap.servers", kafkaAdmin.getConfigurationProperties().get("bootstrap.servers")),
                new StringSerializer(), new ByteArraySerializer())) {
            for (String name : names) {
                TrackingTestData.servedAd(jdbc, "imp-" + name, Instant.parse("2027-01-05T03:00:00Z"), 10_000);
                // 같은 파티션에 두어, 묶음 설정이 없으면 한 poll에 함께 오게 한다
                producer.send(new ProducerRecord<>(TOPIC, 0, "imp-" + name,
                                codec.encode(event("e-" + name, "imp-" + name, IMPRESSION))))
                        .get(10, TimeUnit.SECONDS);
            }
        }
        KafkaTestSupport.start(registry);
        // offset까지 커밋한 뒤에는 리스너 호출이 모두 끝나 있다
        KafkaTestSupport.awaitNoLag(kafkaAdmin, TOPIC, "single-group");

        assertThat(TrackingTestData.count(jdbc, "ledger")).isEqualTo(3);
        verify(processor, times(3)).process(any(), any());
        verify(batchProcessor, never()).process(anyList());
    }
}
