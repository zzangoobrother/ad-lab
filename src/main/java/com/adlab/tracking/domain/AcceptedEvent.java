package com.adlab.tracking.domain;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HexFormat;
import java.util.regex.Pattern;

/**
 * 인증과 토큰 검증을 통과해 수락한 이벤트.
 * 시각은 DB에 저장되는 정밀도(마이크로초)로 잘라 두어, 다시 읽은 값과 해시가 어긋나지 않는다.
 * 저장할 수 없는 값이 처리 단계까지 가면 저장에 계속 실패해 파티션이 막히므로, 생성할 때
 * {@link IllegalArgumentException}으로 거절한다.
 */
public record AcceptedEvent(
        int schemaVersion,
        String publisherId,
        String eventId,
        String impressionId,
        AdEventType type,
        Instant occurredAt,
        Instant receivedAt) {

    private static final Pattern EXTERNAL_ID = Pattern.compile("[A-Za-z0-9._:-]{1,64}");
    private static final Instant EARLIEST = Instant.parse("2000-01-01T00:00:00Z");
    private static final Instant LATEST_EXCLUSIVE = Instant.parse("2100-01-01T00:00:00Z");

    public AcceptedEvent {
        if (schemaVersion != 1) {
            throw new IllegalArgumentException("지원하지 않는 schemaVersion입니다: " + schemaVersion);
        }
        requireId(publisherId, "publisherId");
        requireId(eventId, "eventId");
        requireId(impressionId, "impressionId");
        if (type == null) {
            throw new IllegalArgumentException("type이 없습니다");
        }
        requireTime(occurredAt, "occurredAt");
        requireTime(receivedAt, "receivedAt");
        occurredAt = occurredAt.truncatedTo(ChronoUnit.MICROS);
        receivedAt = receivedAt.truncatedTo(ChronoUnit.MICROS);
    }

    // 거절 사유가 저장되거나 로그에 남으므로 받은 값은 메시지에 넣지 않는다
    private static void requireId(String value, String field) {
        if (value == null || !EXTERNAL_ID.matcher(value).matches()) {
            throw new IllegalArgumentException(field + " 형식이 올바르지 않습니다");
        }
    }

    private static void requireTime(Instant value, String field) {
        if (value == null || value.isBefore(EARLIEST) || !value.isBefore(LATEST_EXCLUSIVE)) {
            throw new IllegalArgumentException(field + "이 없거나 허용 범위를 벗어났습니다");
        }
    }

    /**
     * 이벤트의 변하지 않는 내용. 재시도마다 달라지는 receivedAt은 넣지 않는다.
     * 외부 ID에는 줄바꿈이 올 수 없으므로 줄바꿈으로 구분한다.
     */
    public String canonicalPayload() {
        return String.join("\n",
                Integer.toString(schemaVersion), impressionId, type.name(), occurredAt.toString());
    }

    /** {@link #canonicalPayload()}의 SHA-256(16진수). */
    public String payloadHash() {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(digest.digest(canonicalPayload().getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256을 쓸 수 없습니다", e);
        }
    }
}
