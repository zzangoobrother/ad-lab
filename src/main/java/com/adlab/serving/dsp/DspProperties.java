package com.adlab.serving.dsp;

import java.time.Duration;
import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * DSP 연동 설정 (adlab.dsp.*).
 *
 * @param baseUrl 비어 있으면 DSP를 부르지 않는다
 * @param maxBudget DSP 호출 예산의 상한
 * @param reserve 저장과 응답을 위해 남겨 두는 시간
 * @param minBudget 보내기 직전에 남은 시간이 이보다 적으면 부르지 않는다
 * @param isolationEnabled false면 동시 호출 상한과 서킷만 끈다 (시간 예산은 유지)
 */
@ConfigurationProperties("adlab.dsp")
public record DspProperties(
        @DefaultValue("") String baseUrl,
        @DefaultValue("mock-dsp") String buyerId,
        @DefaultValue("media.example") List<String> allowedMediaHosts,
        @DefaultValue("80") int maxConcurrent,
        @DefaultValue("true") boolean isolationEnabled,
        @DefaultValue("80ms") Duration maxBudget,
        @DefaultValue("85ms") Duration reserve,
        @DefaultValue("50ms") Duration minBudget,
        @DefaultValue("5s") Duration openStateDuration) {

    public DspProperties {
        if (minBudget.isNegative() || minBudget.compareTo(maxBudget) >= 0) {
            throw new IllegalArgumentException(
                    "adlab.dsp.min-budget(%s)은 0 이상이고 adlab.dsp.max-budget(%s)보다 작아야 합니다"
                            .formatted(minBudget, maxBudget));
        }
    }
}
