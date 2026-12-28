package com.adlab.tracking.kafka;

import com.adlab.tracking.domain.AcceptedEvent;
import com.adlab.tracking.domain.AdEventType;
import java.time.Instant;
import org.springframework.stereotype.Component;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * Kafka 메시지 값의 JSON 형식. 애플리케이션의 JSON 설정이 바뀌어도 형식이 달라지지 않도록 자체 mapper를 쓴다.
 * 모르는 필드는 무시한다.
 */
@Component
public class AcceptedEventCodec {

    private final JsonMapper mapper = JsonMapper.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .build();

    public byte[] encode(AcceptedEvent event) {
        ObjectNode node = mapper.createObjectNode()
                .put("schemaVersion", event.schemaVersion())
                .put("publisherId", event.publisherId())
                .put("eventId", event.eventId())
                .put("impressionId", event.impressionId())
                .put("type", event.type().name())
                .put("occurredAt", event.occurredAt().toString())
                .put("receivedAt", event.receivedAt().toString());
        return mapper.writeValueAsBytes(node);
    }

    /**
     * @throws InvalidMessageException 이벤트로 해석할 수 없을 때. 사유에는 받은 값을 넣지 않는다
     */
    public AcceptedEvent decode(byte[] value) {
        if (value == null) {
            throw new InvalidMessageException("NULL_VALUE");
        }
        JsonNode node;
        try {
            node = mapper.readTree(value);
        } catch (RuntimeException e) {
            // 입력만 다루는 구간이므로 어떤 예외든 다시 처리해도 같다. 그대로 두면 파티션이 막힌다
            throw new InvalidMessageException("INVALID_JSON");
        }
        if (!node.isObject()) {
            throw new InvalidMessageException("INVALID_JSON");
        }
        JsonNode version = required(node, "schemaVersion");
        if (!version.isIntegralNumber() || !version.canConvertToInt()) {
            throw new InvalidMessageException("INVALID_FIELD:schemaVersion");
        }
        String publisherId = text(node, "publisherId");
        String eventId = text(node, "eventId");
        String impressionId = text(node, "impressionId");
        AdEventType type = type(text(node, "type"));
        Instant occurredAt = instant(node, "occurredAt");
        Instant receivedAt = instant(node, "receivedAt");
        try {
            return new AcceptedEvent(version.intValue(), publisherId, eventId, impressionId, type,
                    occurredAt, receivedAt);
        } catch (IllegalArgumentException e) {
            throw new InvalidMessageException("INVALID_EVENT");
        }
    }

    private static JsonNode required(JsonNode node, String field) {
        JsonNode value = node.get(field);
        if (value == null || value.isNull()) {
            throw new InvalidMessageException("MISSING_FIELD:" + field);
        }
        return value;
    }

    private static String text(JsonNode node, String field) {
        JsonNode value = required(node, field);
        if (!value.isString()) {
            throw new InvalidMessageException("INVALID_FIELD:" + field);
        }
        return value.stringValue();
    }

    private static AdEventType type(String name) {
        try {
            return AdEventType.valueOf(name);
        } catch (IllegalArgumentException e) {
            throw new InvalidMessageException("INVALID_FIELD:type");
        }
    }

    private static Instant instant(JsonNode node, String field) {
        String text = text(node, field);
        try {
            return Instant.parse(text);
        } catch (RuntimeException e) {
            throw new InvalidMessageException("INVALID_FIELD:" + field);
        }
    }
}
