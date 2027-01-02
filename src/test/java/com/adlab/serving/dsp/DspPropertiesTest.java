package com.adlab.serving.dsp;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;

class DspPropertiesTest {

    @Test
    @DisplayName("기본값의 최소 예산은 50ms, 동시 호출 상한은 80이고 설정 검증을 통과한다")
    void defaults() {
        DspProperties properties = new Binder(new MapConfigurationPropertySource(Map.of()))
                .bindOrCreate("adlab.dsp", DspProperties.class);

        assertThat(properties.minBudget()).isEqualTo(Duration.ofMillis(50));
        assertThat(properties.maxBudget()).isEqualTo(Duration.ofMillis(80));
        assertThat(properties.maxConcurrent()).isEqualTo(80);
    }

    @Test
    @DisplayName("최소 예산이 상한과 같거나 크거나 음수면 실패한다")
    void rejectsBadMinimum() {
        for (long millis : new long[] {80, 81, -1}) {
            assertThatThrownBy(() -> withMinBudget(Duration.ofMillis(millis)))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("adlab.dsp.min-budget")
                    .hasMessageContaining(Duration.ofMillis(millis).toString());
        }
    }

    private static DspProperties withMinBudget(Duration minBudget) {
        return new DspProperties("", "mock-dsp", List.of("media.example"), 40, true,
                Duration.ofMillis(80), Duration.ofMillis(85), minBudget, Duration.ofSeconds(5));
    }
}
