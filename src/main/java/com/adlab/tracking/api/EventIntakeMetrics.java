package com.adlab.tracking.api;

import com.adlab.shared.AdMetrics;
import com.adlab.shared.ConditionalOnRole;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.HandlerInterceptor;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

/**
 * 이벤트 수집 요청의 시간과 결과를 남긴다.
 * 인증과 본문 검증에서 거절한 요청까지 세야 하므로 컨트롤러 밖에서 응답 상태로 분류한다.
 * POST만 센다. 핸들러를 찾기 전에 거절된 요청(415, 405 등)은 인터셉터까지 오지 않아 세지 않는다.
 */
@Component
@ConditionalOnRole("collector")
class EventIntakeMetrics implements HandlerInterceptor, WebMvcConfigurer {

    private static final String STARTED = "adlab.intakeStarted";

    private final AdMetrics metrics;

    EventIntakeMetrics(AdMetrics metrics) {
        this.metrics = metrics;
    }

    @Override
    public void addInterceptors(InterceptorRegistry registry) {
        registry.addInterceptor(this).addPathPatterns("/v1/ad-events");
    }

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) {
        if ("POST".equals(request.getMethod())) {
            request.setAttribute(STARTED, System.nanoTime());
        }
        return true;
    }

    @Override
    public void afterCompletion(HttpServletRequest request, HttpServletResponse response, Object handler,
            Exception ex) {
        if (request.getAttribute(STARTED) instanceof Long started) {
            metrics.eventIntake(result(response.getStatus(), ex), System.nanoTime() - started);
        }
    }

    private static String result(int status, Exception ex) {
        // 처리되지 않은 예외가 있으면 아직 정해지지 않은 상태 코드를 믿지 않는다
        if (ex != null) {
            return "other";
        }
        return switch (status) {
            case 202 -> "accepted";
            case 429 -> "overloaded";
            case 503 -> "unavailable";
            default -> status >= 400 && status < 500 ? "rejected" : "other";
        };
    }
}
