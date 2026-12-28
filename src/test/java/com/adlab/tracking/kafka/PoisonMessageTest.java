package com.adlab.tracking.kafka;

import static com.adlab.tracking.domain.AdEventType.IMPRESSION;
import static com.adlab.tracking.kafka.KafkaTestSupport.TIMEOUT;
import static com.adlab.tracking.kafka.KafkaTestSupport.event;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.adlab.support.IntegrationTest;
import com.adlab.tracking.TrackingTestData;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.test.context.TestPropertySource;

@IntegrationTest
@TestPropertySource(properties = {"adlab.kafka.topic=poison-topic", "adlab.kafka.group-id=poison-group"})
class PoisonMessageTest {

    @Autowired
    KafkaListenerEndpointRegistry registry;

    @Autowired
    KafkaAdmin admin;

    @Autowired
    AcceptedEventCodec codec;

    @Autowired
    JdbcClient jdbc;

    @AfterEach
    void stop() {
        KafkaTestSupport.stop(registry);
    }

    @Test
    @DisplayName("NUL 바이트, 잘못된 JSON, null 값은 격리하고 같은 파티션의 뒤 이벤트를 과금한다")
    void quarantinesAndContinues() throws Exception {
        TrackingTestData.servedAd(jdbc, "imp-1", Instant.parse("2027-01-05T03:00:00Z"), 10_000);
        byte[] nul = {'{', 0, 0, '}'};
        byte[] badJson = "{\"eventId\":".getBytes(UTF_8);
        KafkaTestSupport.start(registry);

        Object servers = admin.getConfigurationProperties().get("bootstrap.servers");
        try (Producer<byte[], byte[]> producer = new KafkaProducer<>(
                Map.of("bootstrap.servers", servers), new ByteArraySerializer(), new ByteArraySerializer())) {
            for (byte[] value : new byte[][] {
                    nul, badJson, null, codec.encode(event("e-1", "imp-1", IMPRESSION))}) {
                producer.send(new ProducerRecord<>("poison-topic", 0, null, value)).get(10, TimeUnit.SECONDS);
            }
        }

        await().atMost(TIMEOUT).untilAsserted(() ->
                assertThat(TrackingTestData.count(jdbc, "ledger")).isOne());
        List<byte[]> quarantined = jdbc.sql("""
                        SELECT raw_payload FROM event_receipt WHERE disposition = 'QUARANTINED' ORDER BY log_offset
                        """)
                .query((rs, row) -> rs.getBytes(1))
                .list();
        assertThat(quarantined).containsExactly(nul, badJson, null);
    }
}
