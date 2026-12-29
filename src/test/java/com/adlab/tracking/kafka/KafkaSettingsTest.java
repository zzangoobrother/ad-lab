package com.adlab.tracking.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;

class KafkaSettingsTest {

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(KafkaSettings.class)
    static class Settings {
    }

    private final ApplicationContextRunner runner = new ApplicationContextRunner().withUserConfiguration(Settings.class);

    @ParameterizedTest
    @ValueSource(ints = {1, 1000})
    @DisplayName("max-batch는 1과 1000을 받는다")
    void acceptsBounds(int maxBatch) {
        runner.withPropertyValues("adlab.kafka.max-batch=" + maxBatch).run(context ->
                assertThat(context.getBean(KafkaSettings.class).maxBatch()).isEqualTo(maxBatch));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, -1, 1001})
    @DisplayName("max-batch가 범위를 벗어나면 기동에 실패한다")
    void rejectsOutOfRange(int maxBatch) {
        runner.withPropertyValues("adlab.kafka.max-batch=" + maxBatch).run(context ->
                assertThat(context).getFailure().rootCause().hasMessageContaining("max-batch"));
    }
}
