package com.adlab.shared.token;

import java.time.Instant;

/** 추적 토큰에 묶는 결정 참조와 유효 범위. 가격은 담지 않는다. */
public record TrackingToken(
        String impressionId,
        String sessionId,
        Instant decidedAt,
        Instant playUntil,
        Instant receiveUntil) {
}
