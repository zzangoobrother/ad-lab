package com.adlab.shared;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThat;

import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.config.MeterFilter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class AdMetricsFailureTest {

    @Test
    @DisplayName("지표 기록이 실패해도 예외를 던지지 않는다")
    void swallowsRecordingFailures() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        registry.config().meterFilter(new MeterFilter() {
            @Override
            public Meter.Id map(Meter.Id id) {
                throw new IllegalStateException("기록 실패");
            }
        });
        AdMetrics metrics = new AdMetrics(registry);

        assertThatCode(() -> {
            metrics.decision("FILLED", null, 1);
            metrics.dspCall("bid", 1);
            metrics.dspInflight(1);
            metrics.eventIntake("accepted", 1);
            metrics.eventProcessed("CHARGED");
        }).doesNotThrowAnyException();
    }

    @Test
    @DisplayName("태그 값은 정해진 목록 밖이면 other다")
    void boundsTagValues() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        AdMetrics metrics = new AdMetrics(registry);

        metrics.decision("error", "imp-12345", 1);
        metrics.decision("FILLED", "DSP_TIMEOUT", 1);
        metrics.dspCall("free text", 1);
        metrics.eventIntake("free text", 1);
        metrics.eventProcessed("free text");

        assertThat(registry.find("adlab.decision").tags("outcome", "error", "reason", "other").timer().count())
                .isOne();
        assertThat(registry.find("adlab.decision").tags("outcome", "FILLED", "reason", "other").timer().count())
                .isOne();
        assertThat(registry.find("adlab.dsp.call").tags("result", "other").timer().count()).isOne();
        assertThat(registry.find("adlab.event.intake").tags("result", "other").timer().count()).isOne();
        assertThat(registry.find("adlab.event.processed").tags("disposition", "other").counter().count())
                .isEqualTo(1);
        assertThat(registry.getMeters())
                .flatExtracting(meter -> meter.getId().getTags())
                .extracting(Tag::getValue)
                .doesNotContain("imp-12345", "free text");
    }

    @Test
    @DisplayName("정해진 태그 조합은 기동할 때 0으로 만들고 호출로 늘지 않는다")
    void registersMetersUpFront() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        AdMetrics metrics = new AdMetrics(registry);

        assertThat(registry.find("adlab.decision").timers()).hasSize(20).allMatch(timer -> timer.count() == 0);
        assertThat(registry.find("adlab.decision").tags("outcome", "FILLED").timers()).hasSize(1);
        assertThat(registry.find("adlab.dsp.call").timers()).hasSize(8);
        assertThat(registry.find("adlab.dsp.inflight").summaries()).hasSize(1);
        assertThat(registry.find("adlab.event.intake").timers()).hasSize(5);
        assertThat(registry.find("adlab.event.processed").counters()).hasSize(7);
        int meters = registry.getMeters().size();

        metrics.decision("PARTIAL", "DSP_NO_BID", 1);
        metrics.decision("NO_FILL", "PLACEMENT_CHANGED", 1);
        metrics.eventProcessed("CHARGED");

        assertThat(registry.getMeters()).hasSize(meters);
    }
}
