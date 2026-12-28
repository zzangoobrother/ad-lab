package com.adlab.serving.application;

import java.time.Duration;
import java.time.temporal.ChronoUnit;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/** {@code adlab.serving.*}. 결정의 시간 예산과 유효 기간. */
@ConfigurationProperties("adlab.serving")
public record ServingProperties(
        @DefaultValue("200ms") Duration budget,
        @DefaultValue("15m") Duration playWindow,
        @DefaultValue("7d") Duration receiveWindow) {

    // DB는 마이크로초까지만 저장한다. 더 작은 자리가 남으면 재시도 때 만든 토큰이 처음과 달라진다
    public ServingProperties {
        playWindow = playWindow.truncatedTo(ChronoUnit.MICROS);
        receiveWindow = receiveWindow.truncatedTo(ChronoUnit.MICROS);
    }
}
