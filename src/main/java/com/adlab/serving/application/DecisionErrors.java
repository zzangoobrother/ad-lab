package com.adlab.serving.application;

import com.adlab.shared.ApiException;
import com.adlab.shared.Deadline;
import org.springframework.http.HttpStatus;

/** 광고 결정의 오류 응답. */
final class DecisionErrors {

    private DecisionErrors() {
    }

    /** 예산 안에 내구화된 결정을 확정하지 못했다. 같은 키로 재시도할 수 있다. */
    static ApiException unavailable(Throwable cause) {
        return new ApiException(HttpStatus.SERVICE_UNAVAILABLE, "DECISION_UNAVAILABLE",
                "결정을 확정하지 못했습니다. 같은 요청으로 다시 시도하세요", true, cause);
    }

    static void requireBudget(Deadline deadline) {
        if (deadline.expired()) {
            throw unavailable(null);
        }
    }

    static ApiException badRequest(String code, String message) {
        return new ApiException(HttpStatus.BAD_REQUEST, code, message, false);
    }

    static ApiException conflict() {
        return new ApiException(HttpStatus.CONFLICT, "DECISION_CONFLICT",
                "같은 세션과 광고 구간에 다른 내용의 결정이 있습니다", false);
    }

    static ApiException expired() {
        return new ApiException(HttpStatus.GONE, "DECISION_EXPIRED",
                "재생 허용 시간이 지났습니다. 새 광고 구간을 사용하세요", false);
    }
}
