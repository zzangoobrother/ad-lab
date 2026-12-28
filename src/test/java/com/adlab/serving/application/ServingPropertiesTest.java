package com.adlab.serving.application;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class ServingPropertiesTest {

    @Test
    @DisplayName("유효 기간은 DB에 저장할 수 있는 마이크로초로 잘라 재시도 토큰이 처음과 같게 한다")
    void truncatesWindowsToMicros() {
        ServingProperties properties = new ServingProperties(
                Duration.ofMillis(200), Duration.ofMinutes(15).plusNanos(1), Duration.ofDays(7).plusNanos(1_999));

        assertThat(properties.playWindow()).isEqualTo(Duration.ofMinutes(15));
        assertThat(properties.receiveWindow()).isEqualTo(Duration.ofDays(7).plusNanos(1_000));
    }
}
