package com.adlab.tracking.api;

import com.adlab.tracking.domain.AdEventType;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;

/**
 * {@code POST /v1/ad-events} 본문.
 * {@code occurredAt}은 숫자를 시각으로 받아들이지 않도록 문자열로 받아 직접 해석한다.
 */
public record AdEventRequest(
        @NotNull Integer schemaVersion,
        @NotNull @Pattern(regexp = ID) String eventId,
        @NotNull @Pattern(regexp = ID) String source,
        @NotNull @Pattern(regexp = ID) String impressionId,
        @NotNull AdEventType type,
        @NotNull String occurredAt,
        @NotNull String trackingToken) {

    private static final String ID = "[A-Za-z0-9._:-]{1,64}";

    @Override
    public String toString() {
        // 토큰이 로그에 남지 않게 한다
        return "AdEventRequest[eventId=" + eventId + "]";
    }
}
