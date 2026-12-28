package com.adlab.tracking.api;

import static org.assertj.core.api.Assertions.assertThat;

import com.adlab.shared.AdMetrics;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

class EventIntakeMetricsTest {

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final EventIntakeMetrics interceptor = new EventIntakeMetrics(new AdMetrics(registry));

    @ParameterizedTest
    @CsvSource({"202,accepted", "429,overloaded", "503,unavailable", "400,rejected", "401,rejected",
            "413,rejected", "200,other", "204,other", "302,other", "500,other"})
    @DisplayName("응답 상태로 분류하고 accepted는 202일 때만이다")
    void classifiesByStatus(int status, String result) {
        handle("POST", status);

        assertThat(registry.find("adlab.event.intake").tags("result", result).timer().count()).isOne();
        assertThat(total()).isOne();
    }

    @Test
    @DisplayName("POST가 아닌 요청은 세지 않는다")
    void ignoresOtherMethods() {
        handle("OPTIONS", 200);
        handle("GET", 405);

        assertThat(total()).isZero();
    }

    private void handle(String method, int status) {
        MockHttpServletRequest request = new MockHttpServletRequest(method, "/v1/ad-events");
        MockHttpServletResponse response = new MockHttpServletResponse();
        interceptor.preHandle(request, response, this);
        response.setStatus(status);
        interceptor.afterCompletion(request, response, this, null);
    }

    private long total() {
        return registry.find("adlab.event.intake").timers().stream().mapToLong(Timer::count).sum();
    }
}
