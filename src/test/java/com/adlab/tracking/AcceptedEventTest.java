package com.adlab.tracking;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.adlab.tracking.domain.AcceptedEvent;
import com.adlab.tracking.domain.AdEventType;
import java.time.Instant;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** 저장할 수 없는 값을 가진 이벤트는 만들 수 없어야 한다. 만들어지면 저장에 계속 실패해 파티션이 막힌다. */
class AcceptedEventTest {

    private static final Instant NOW = Instant.parse("2027-01-05T03:00:00Z");
    private static final Instant MIN = Instant.parse("2000-01-01T00:00:00Z");
    private static final Instant MAX_EXCLUSIVE = Instant.parse("2100-01-01T00:00:00Z");

    @Test
    @DisplayName("ID는 [A-Za-z0-9._:-] 1~64자만 받는다")
    void validatesIds() {
        String longest = "a".repeat(64);
        assertThatCode(() -> ids(longest, longest, longest)).doesNotThrowAnyException();
        assertThatCode(() -> ids("A.z_0:9-", "e", "i")).doesNotThrowAnyException();

        for (String bad : new String[] {null, "", "a".repeat(65), "a\u0000b", "a b", "a\nb", "한글"}) {
            assertRejected(() -> ids(bad, "e-1", "imp-1"), "publisherId");
            assertRejected(() -> ids("pub-1", bad, "imp-1"), "eventId");
            assertRejected(() -> ids("pub-1", "e-1", bad), "impressionId");
        }
    }

    @Test
    @DisplayName("두 시각은 2000년 이상 2100년 미만만 받는다")
    void validatesTimes() {
        for (Instant good : new Instant[] {MIN, MAX_EXCLUSIVE.minusNanos(1)}) {
            assertThatCode(() -> times(good, NOW)).doesNotThrowAnyException();
            assertThatCode(() -> times(NOW, good)).doesNotThrowAnyException();
        }
        for (Instant bad : new Instant[] {null, Instant.MIN, Instant.MAX, MIN.minusNanos(1), MAX_EXCLUSIVE}) {
            assertRejected(() -> times(bad, NOW), "occurredAt");
            assertRejected(() -> times(NOW, bad), "receivedAt");
        }
    }

    @Test
    @DisplayName("type은 있어야 하고 schemaVersion은 1만 받는다")
    void validatesTypeAndSchemaVersion() {
        assertRejected(() -> new AcceptedEvent(1, "pub-1", "e-1", "imp-1", null, NOW, NOW), "type");
        for (int version : new int[] {0, 2, -1}) {
            assertRejected(() -> new AcceptedEvent(
                    version, "pub-1", "e-1", "imp-1", AdEventType.IMPRESSION, NOW, NOW), "schemaVersion");
        }
    }

    private static void assertRejected(org.assertj.core.api.ThrowableAssert.ThrowingCallable creation, String field) {
        assertThatThrownBy(creation).isInstanceOf(IllegalArgumentException.class).hasMessageContaining(field);
    }

    private static AcceptedEvent ids(String publisherId, String eventId, String impressionId) {
        return new AcceptedEvent(1, publisherId, eventId, impressionId, AdEventType.IMPRESSION, NOW, NOW);
    }

    private static AcceptedEvent times(Instant occurredAt, Instant receivedAt) {
        return new AcceptedEvent(1, "pub-1", "e-1", "imp-1", AdEventType.IMPRESSION, occurredAt, receivedAt);
    }
}
