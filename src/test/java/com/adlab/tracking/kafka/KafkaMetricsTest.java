package com.adlab.tracking.kafka;

import static com.adlab.tracking.domain.AdEventType.IMPRESSION;
import static com.adlab.tracking.kafka.KafkaTestSupport.TIMEOUT;
import static com.adlab.tracking.kafka.KafkaTestSupport.event;
import static org.awaitility.Awaitility.await;
import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;

import com.adlab.support.IntegrationTest;
import com.adlab.tracking.application.EventIntake;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;

@IntegrationTest
@AutoConfigureMockMvc
@TestPropertySource(properties = {"adlab.kafka.topic=metrics-topic", "adlab.kafka.group-id=metrics-group",
        "management.prometheus.metrics.export.enabled=true"})
class KafkaMetricsTest {

    @Autowired
    KafkaListenerEndpointRegistry registry;

    @Autowired
    EventIntake intake;

    @Autowired
    MockMvc mvc;

    @AfterEach
    void stop() {
        KafkaTestSupport.stop(registry);
    }

    @Test
    @DisplayName("worker의 consumer 적체 지표가 Prometheus에 나온다")
    void exposesConsumerLag() {
        KafkaTestSupport.start(registry);
        KafkaTestSupport.accept(intake, event("e-1", "imp-1", IMPRESSION));

        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(mvc.perform(get("/actuator/prometheus"))
                .andReturn().getResponse().getContentAsString())
                .contains("kafka_consumer_fetch_manager_records_lag_max{",
                        "adlab_event_processed_total{disposition=\"PENDING_MATCH\""));
    }
}
