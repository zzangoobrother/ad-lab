package com.adlab.tracking.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.adlab.tracking.application.IntakeUnavailableException;
import com.adlab.tracking.domain.AcceptedEvent;
import com.adlab.tracking.domain.AdEventType;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** 실제 producer를 연결할 수 없는 broker에 붙인다(T14). */
class KafkaIntakeFailureTest {

    @Test
    @Timeout(20)
    @DisplayName("broker에 연결할 수 없으면 1초 안에 IntakeUnavailableException이다")
    void failsFastWithoutBroker() {
        KafkaEventIntake intake = KafkaEventIntake.create(
                Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "127.0.0.1:1"),
                new AcceptedEventCodec(), "topic-x", 2);
        AcceptedEvent event = new AcceptedEvent(1, "pub-1", "e-1", "imp-1", AdEventType.IMPRESSION,
                Instant.parse("2027-01-05T03:00:03Z"), Instant.parse("2027-01-05T03:00:04Z"));
        try {
            // 허가 수보다 많이 불러도 매번 503이어야 한다. 429가 나오면 허가가 새는 것이다
            for (int i = 0; i < 4; i++) {
                long started = System.nanoTime();
                assertThatThrownBy(() -> intake.accept(event)).isInstanceOf(IntakeUnavailableException.class);
                assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofSeconds(1));
            }
            assertThat(intake.availablePermits()).isEqualTo(2);
        } finally {
            intake.destroy();
        }
    }
}
