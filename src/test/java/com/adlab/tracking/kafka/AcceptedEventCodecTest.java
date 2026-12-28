package com.adlab.tracking.kafka;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.adlab.tracking.domain.AcceptedEvent;
import com.adlab.tracking.domain.AdEventType;
import java.time.Instant;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class AcceptedEventCodecTest {

    private static final String VALID = """
            {"schemaVersion":1,"publisherId":"pub-1","eventId":"e-1","impressionId":"imp-1",\
            "type":"IMPRESSION","occurredAt":"2027-01-05T03:00:03.000001Z","receivedAt":"2027-01-05T03:00:04Z"}""";

    private final AcceptedEventCodec codec = new AcceptedEventCodec();

    private final AcceptedEvent event = new AcceptedEvent(1, "pub-1", "e-1", "imp-1", AdEventType.IMPRESSION,
            Instant.parse("2027-01-05T03:00:03.000001Z"), Instant.parse("2027-01-05T03:00:04Z"));

    @Test
    @DisplayName("부호화한 이벤트를 그대로 되읽는다")
    void roundTrips() {
        assertThat(codec.decode(codec.encode(event))).isEqualTo(event);
        assertThat(codec.decode(VALID.getBytes(UTF_8))).isEqualTo(event);
    }

    @Test
    @DisplayName("해석할 수 없는 값은 모두 InvalidMessageException이고 사유에 받은 값이 없다")
    void rejectsInvalidMessages() {
        rejected((byte[]) null);
        rejected(new byte[0]);
        rejected(new byte[] {0, 0, 0});
        rejected(new byte[] {'{', (byte) 0xff, (byte) 0xfe, '}'});
        rejected("not-json SECRET");
        rejected("[]");
        rejected("null");
        rejected(VALID + " {}");
        // 중복 키
        rejected(VALID.replace("\"eventId\":\"e-1\"", "\"eventId\":\"e-1\",\"eventId\":\"e-2\""));
        // 누락과 null
        for (String field : new String[] {
                "schemaVersion", "publisherId", "eventId", "impressionId", "type", "occurredAt", "receivedAt"}) {
            rejected(VALID.replace("\"" + field + "\":", "\"x\":"));
            rejected(VALID.replaceFirst("(\"" + field + "\":)(\"[^\"]*\"|\\d+)", "$1null"));
        }
        // 타입 오류
        rejected(VALID.replace("\"schemaVersion\":1", "\"schemaVersion\":\"1\""));
        rejected(VALID.replace("\"schemaVersion\":1", "\"schemaVersion\":1.0"));
        rejected(VALID.replace("\"schemaVersion\":1", "\"schemaVersion\":4294967297"));
        rejected(VALID.replace("\"eventId\":\"e-1\"", "\"eventId\":17"));
        // 값 오류
        rejected(VALID.replace("IMPRESSION", "SECRET"));
        rejected(VALID.replace("2027-01-05T03:00:04Z", "SECRET"));
        rejected(VALID.replace("2027-01-05T03:00:04Z", "+1000000000-01-01T00:00:00Z"));
        rejected(VALID.replace("e-1", "SECRET SECRET"));
        rejected(VALID.replace("\"schemaVersion\":1", "\"schemaVersion\":987654"));
    }

    private void rejected(String message) {
        rejected(message.getBytes(UTF_8));
    }

    private void rejected(byte[] message) {
        assertThatThrownBy(() -> codec.decode(message))
                .as(message == null ? "null" : new String(message, UTF_8))
                .isInstanceOf(InvalidMessageException.class)
                .satisfies(e -> assertThat(e.getMessage()).isNotBlank().doesNotContain("SECRET", "987654"))
                .hasNoCause();
    }
}
