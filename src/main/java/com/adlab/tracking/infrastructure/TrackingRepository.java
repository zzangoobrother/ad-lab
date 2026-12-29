package com.adlab.tracking.infrastructure;

import com.adlab.tracking.domain.AcceptedEvent;
import com.adlab.tracking.domain.AdEventType;
import com.adlab.tracking.domain.Disposition;
import com.adlab.tracking.domain.ReceiptPosition;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/** 수신 기록, 이벤트 식별, 노출별 이벤트를 저장한다. 트랜잭션은 호출하는 쪽이 연다. */
@Repository
public class TrackingRepository {

    /** 결정 시점에 남긴 광고 조건 중 검증과 과금에 쓰는 값. */
    public record ServedSnapshot(Instant decidedAt, Instant playUntil, long cpmKrw, String billingPolicy) {
    }

    public record EventKey(String publisherId, String eventId) {

        public static EventKey of(AcceptedEvent event) {
            return new EventKey(event.publisherId(), event.eventId());
        }
    }

    public record ImpressionKey(String impressionId, AdEventType type) {

        public static ImpressionKey of(AcceptedEvent event) {
            return new ImpressionKey(event.impressionId(), event.type());
        }
    }

    /** 수신 기록 한 행. */
    public record Receipt(ReceiptPosition position, Disposition disposition, String publisherId, String eventId,
            byte[] rawPayload, String reason, Instant receivedAt) {
    }

    public record StateChange(EventKey key, Disposition state, String reason) {
    }

    private final JdbcClient jdbc;

    TrackingRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public boolean receiptExists(ReceiptPosition position) {
        return jdbc.sql("""
                        SELECT EXISTS (SELECT 1 FROM event_receipt
                                       WHERE source_log = :sourceLog AND partition_no = :partition
                                         AND log_offset = :offset)
                        """)
                .param("sourceLog", position.sourceLog())
                .param("partition", position.partition())
                .param("offset", position.offset())
                .query(Boolean.class)
                .single();
    }

    /** 같은 위치가 이미 있으면 넣지 않고 {@code false}다. */
    public boolean insertReceipt(ReceiptPosition position, Disposition disposition, String publisherId,
            String eventId, byte[] rawPayload, String reason, Instant receivedAt) {
        return jdbc.sql("""
                        INSERT INTO event_receipt (source_log, partition_no, log_offset, disposition, publisher_id,
                                                   event_id, raw_payload, reason, received_at)
                        VALUES (:sourceLog, :partition, :offset, :disposition, :publisherId,
                                :eventId, :rawPayload, :reason, :receivedAt)
                        ON CONFLICT (source_log, partition_no, log_offset) DO NOTHING
                        """)
                .param("sourceLog", position.sourceLog())
                .param("partition", position.partition())
                .param("offset", position.offset())
                .param("disposition", disposition.name())
                .param("publisherId", publisherId)
                .param("eventId", eventId)
                .param("rawPayload", rawPayload)
                .param("reason", reason)
                .param("receivedAt", timestamp(receivedAt))
                .update() == 1;
    }

    /**
     * 이벤트 ID를 PENDING_MATCH로 선점한다. 이미 있으면 {@code false}다.
     * 같은 ID를 넣는 중인 트랜잭션이 있으면 끝날 때까지 기다린다.
     */
    public boolean insertIdentity(AcceptedEvent event) {
        return jdbc.sql("""
                        INSERT INTO event_identity (publisher_id, event_id, payload_hash, impression_id, type,
                                                    occurred_at, received_at, schema_version, state)
                        VALUES (:publisherId, :eventId, :payloadHash, :impressionId, :type,
                                :occurredAt, :receivedAt, :schemaVersion, 'PENDING_MATCH')
                        ON CONFLICT (publisher_id, event_id) DO NOTHING
                        """)
                .param("publisherId", event.publisherId())
                .param("eventId", event.eventId())
                .param("payloadHash", event.payloadHash())
                .param("impressionId", event.impressionId())
                .param("type", event.type().name())
                .param("occurredAt", timestamp(event.occurredAt()))
                .param("receivedAt", timestamp(event.receivedAt()))
                .param("schemaVersion", event.schemaVersion())
                .update() == 1;
    }

    public String findPayloadHash(String publisherId, String eventId) {
        return jdbc.sql("""
                        SELECT payload_hash FROM event_identity
                        WHERE publisher_id = :publisherId AND event_id = :eventId
                        """)
                .param("publisherId", publisherId)
                .param("eventId", eventId)
                .query(String.class)
                .single();
    }

    public void updateState(AcceptedEvent event, Disposition state, String reason) {
        jdbc.sql("""
                        UPDATE event_identity SET state = :state, reason = :reason
                        WHERE publisher_id = :publisherId AND event_id = :eventId
                        """)
                .param("state", state.name())
                .param("reason", reason)
                .param("publisherId", event.publisherId())
                .param("eventId", event.eventId())
                .update();
    }

    /**
     * 결정 스냅샷이 생긴 미매칭 이벤트 하나를 잠그고 가져온다. 다른 트랜잭션이 잠근 행은 건너뛴다.
     * 결정이 없는 행은 후보가 아니므로, 그런 행이 앞에 쌓여도 뒤의 행에 도달한다.
     */
    public Optional<AcceptedEvent> lockNextMatchablePending() {
        return jdbc.sql("""
                        SELECT i.schema_version, i.publisher_id, i.event_id, i.impression_id, i.type,
                               i.occurred_at, i.received_at
                        FROM event_identity i
                        WHERE i.state = 'PENDING_MATCH'
                          AND EXISTS (SELECT 1 FROM served_ad s WHERE s.impression_id = i.impression_id)
                        ORDER BY i.received_at
                        LIMIT 1
                        FOR UPDATE OF i SKIP LOCKED
                        """)
                .query((rs, row) -> new AcceptedEvent(
                        rs.getInt("schema_version"),
                        rs.getString("publisher_id"),
                        rs.getString("event_id"),
                        rs.getString("impression_id"),
                        AdEventType.valueOf(rs.getString("type")),
                        rs.getObject("occurred_at", OffsetDateTime.class).toInstant(),
                        rs.getObject("received_at", OffsetDateTime.class).toInstant()))
                .optional();
    }

    public Optional<ServedSnapshot> findServedSnapshot(String impressionId) {
        return jdbc.sql("""
                        SELECT d.decided_at, d.play_until, s.cpm_krw, s.billing_policy
                        FROM served_ad s JOIN ad_decision d ON d.decision_id = s.decision_id
                        WHERE s.impression_id = :impressionId
                        """)
                .param("impressionId", impressionId)
                .query((rs, row) -> new ServedSnapshot(
                        rs.getObject("decided_at", OffsetDateTime.class).toInstant(),
                        rs.getObject("play_until", OffsetDateTime.class).toInstant(),
                        rs.getLong("cpm_krw"),
                        rs.getString("billing_policy")))
                .optional();
    }

    /** 노출의 같은 종류 이벤트가 이미 있으면 넣지 않고 {@code false}다. */
    public boolean insertImpressionEvent(AcceptedEvent event) {
        return jdbc.sql("""
                        INSERT INTO impression_event (impression_id, type, occurred_at, publisher_id, event_id)
                        VALUES (:impressionId, :type, :occurredAt, :publisherId, :eventId)
                        ON CONFLICT (impression_id, type) DO NOTHING
                        """)
                .param("impressionId", event.impressionId())
                .param("type", event.type().name())
                .param("occurredAt", timestamp(event.occurredAt()))
                .param("publisherId", event.publisherId())
                .param("eventId", event.eventId())
                .update() == 1;
    }

    // 아래는 묶음 처리용이다. 값을 배열로 넘겨 건수와 무관하게 SQL 한 번으로 끝낸다.
    // 여러 행을 넣을 때는 키 순으로 넣어 트랜잭션끼리의 교착을 줄인다

    public List<ReceiptPosition> findReceiptPositions(Collection<ReceiptPosition> positions) {
        return jdbc.sql("""
                        SELECT source_log, partition_no, log_offset FROM event_receipt
                        WHERE (source_log, partition_no, log_offset) IN (
                            SELECT * FROM unnest(CAST(:sourceLogs AS text[]), CAST(:partitions AS integer[]),
                                                 CAST(:offsets AS bigint[])))
                        """)
                .param("sourceLogs", texts(positions, ReceiptPosition::sourceLog))
                .param("partitions", positions.stream().mapToInt(ReceiptPosition::partition).toArray())
                .param("offsets", positions.stream().mapToLong(ReceiptPosition::offset).toArray())
                .query((rs, row) -> new ReceiptPosition(
                        rs.getString("source_log"), rs.getInt("partition_no"), rs.getLong("log_offset")))
                .list();
    }

    /** @return 실제로 넣은 행 수. 이미 있는 위치는 넣지 않는다 */
    public int insertReceipts(List<Receipt> receipts) {
        return jdbc.sql("""
                        INSERT INTO event_receipt (source_log, partition_no, log_offset, disposition, publisher_id,
                                                   event_id, raw_payload, reason, received_at)
                        SELECT * FROM unnest(CAST(:sourceLogs AS text[]), CAST(:partitions AS integer[]),
                                             CAST(:offsets AS bigint[]), CAST(:dispositions AS text[]),
                                             CAST(:publisherIds AS text[]), CAST(:eventIds AS text[]),
                                             CAST(:rawPayloads AS bytea[]), CAST(:reasons AS text[]),
                                             CAST(:receivedAts AS timestamptz[]))
                            AS r (source_log, partition_no, log_offset, disposition, publisher_id,
                                  event_id, raw_payload, reason, received_at)
                        ORDER BY source_log, partition_no, log_offset
                        ON CONFLICT (source_log, partition_no, log_offset) DO NOTHING
                        """)
                .param("sourceLogs", texts(receipts, r -> r.position().sourceLog()))
                .param("partitions", receipts.stream().mapToInt(r -> r.position().partition()).toArray())
                .param("offsets", receipts.stream().mapToLong(r -> r.position().offset()).toArray())
                .param("dispositions", texts(receipts, r -> r.disposition().name()))
                .param("publisherIds", texts(receipts, Receipt::publisherId))
                .param("eventIds", texts(receipts, Receipt::eventId))
                .param("rawPayloads", receipts.stream().map(Receipt::rawPayload).toArray(byte[][]::new))
                .param("reasons", texts(receipts, Receipt::reason))
                .param("receivedAts", texts(receipts, r -> r.receivedAt().toString()))
                .update();
    }

    /**
     * {@link #insertIdentity}의 여러 건 처리. 입력에는 같은 ID가 두 번 없어야 한다.
     *
     * @return 이번에 선점한 ID
     */
    public Set<EventKey> insertIdentities(Collection<AcceptedEvent> events) {
        return jdbc.sql("""
                        INSERT INTO event_identity (publisher_id, event_id, payload_hash, impression_id, type,
                                                    occurred_at, received_at, schema_version, state)
                        SELECT e.*, 'PENDING_MATCH'
                        FROM unnest(CAST(:publisherIds AS text[]), CAST(:eventIds AS text[]),
                                    CAST(:payloadHashes AS text[]), CAST(:impressionIds AS text[]),
                                    CAST(:types AS text[]), CAST(:occurredAts AS timestamptz[]),
                                    CAST(:receivedAts AS timestamptz[]), CAST(:schemaVersions AS integer[]))
                            AS e (publisher_id, event_id, payload_hash, impression_id, type,
                                  occurred_at, received_at, schema_version)
                        ORDER BY e.publisher_id, e.event_id
                        ON CONFLICT (publisher_id, event_id) DO NOTHING
                        RETURNING publisher_id, event_id
                        """)
                .param("publisherIds", texts(events, AcceptedEvent::publisherId))
                .param("eventIds", texts(events, AcceptedEvent::eventId))
                .param("payloadHashes", texts(events, AcceptedEvent::payloadHash))
                .param("impressionIds", texts(events, AcceptedEvent::impressionId))
                .param("types", texts(events, e -> e.type().name()))
                .param("occurredAts", texts(events, e -> e.occurredAt().toString()))
                .param("receivedAts", texts(events, e -> e.receivedAt().toString()))
                .param("schemaVersions", events.stream().mapToInt(AcceptedEvent::schemaVersion).toArray())
                .query((rs, row) -> new EventKey(rs.getString("publisher_id"), rs.getString("event_id")))
                .set();
    }

    public Map<EventKey, String> findPayloadHashes(Collection<EventKey> keys) {
        return jdbc.sql("""
                        SELECT publisher_id, event_id, payload_hash FROM event_identity
                        WHERE (publisher_id, event_id) IN (
                            SELECT * FROM unnest(CAST(:publisherIds AS text[]), CAST(:eventIds AS text[])))
                        """)
                .param("publisherIds", texts(keys, EventKey::publisherId))
                .param("eventIds", texts(keys, EventKey::eventId))
                .query((rs, row) -> Map.entry(
                        new EventKey(rs.getString("publisher_id"), rs.getString("event_id")),
                        rs.getString("payload_hash")))
                .list()
                .stream()
                .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
    }

    public void updateStates(List<StateChange> changes) {
        jdbc.sql("""
                        UPDATE event_identity i SET state = c.state, reason = c.reason
                        FROM unnest(CAST(:publisherIds AS text[]), CAST(:eventIds AS text[]),
                                    CAST(:states AS text[]), CAST(:reasons AS text[]))
                            AS c (publisher_id, event_id, state, reason)
                        WHERE i.publisher_id = c.publisher_id AND i.event_id = c.event_id
                        """)
                .param("publisherIds", texts(changes, c -> c.key().publisherId()))
                .param("eventIds", texts(changes, c -> c.key().eventId()))
                .param("states", texts(changes, c -> c.state().name()))
                .param("reasons", texts(changes, StateChange::reason))
                .update();
    }

    /** 결정이 있는 노출만 담는다. */
    public Map<String, ServedSnapshot> findServedSnapshots(Collection<String> impressionIds) {
        return jdbc.sql("""
                        SELECT s.impression_id, d.decided_at, d.play_until, s.cpm_krw, s.billing_policy
                        FROM served_ad s JOIN ad_decision d ON d.decision_id = s.decision_id
                        WHERE s.impression_id = ANY(CAST(:impressionIds AS text[]))
                        """)
                .param("impressionIds", impressionIds.toArray(String[]::new))
                .query((rs, row) -> Map.entry(rs.getString("impression_id"), new ServedSnapshot(
                        rs.getObject("decided_at", OffsetDateTime.class).toInstant(),
                        rs.getObject("play_until", OffsetDateTime.class).toInstant(),
                        rs.getLong("cpm_krw"),
                        rs.getString("billing_policy"))))
                .list()
                .stream()
                .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
    }

    /**
     * {@link #insertImpressionEvent}의 여러 건 처리. 입력에는 같은 (노출, 종류)가 두 번 없어야 한다.
     *
     * @return 이번에 넣은 (노출, 종류)
     */
    public Set<ImpressionKey> insertImpressionEvents(Collection<AcceptedEvent> events) {
        return jdbc.sql("""
                        INSERT INTO impression_event (impression_id, type, occurred_at, publisher_id, event_id)
                        SELECT * FROM unnest(CAST(:impressionIds AS text[]), CAST(:types AS text[]),
                                             CAST(:occurredAts AS timestamptz[]), CAST(:publisherIds AS text[]),
                                             CAST(:eventIds AS text[]))
                            AS e (impression_id, type, occurred_at, publisher_id, event_id)
                        ORDER BY impression_id, type
                        ON CONFLICT (impression_id, type) DO NOTHING
                        RETURNING impression_id, type
                        """)
                .param("impressionIds", texts(events, AcceptedEvent::impressionId))
                .param("types", texts(events, e -> e.type().name()))
                .param("occurredAts", texts(events, e -> e.occurredAt().toString()))
                .param("publisherIds", texts(events, AcceptedEvent::publisherId))
                .param("eventIds", texts(events, AcceptedEvent::eventId))
                .query((rs, row) -> new ImpressionKey(
                        rs.getString("impression_id"), AdEventType.valueOf(rs.getString("type"))))
                .set();
    }

    public long nextSyncOffset() {
        return jdbc.sql("SELECT nextval('sync_receipt_offset')").query(Long.class).single();
    }

    // 시각의 배열은 ISO-8601 문자열로 넘기고 SQL에서 timestamptz[]로 바꾼다
    private static <T> String[] texts(Collection<T> values, Function<T, String> field) {
        return values.stream().map(field).toArray(String[]::new);
    }

    // PostgreSQL JDBC 드라이버는 Instant를 직접 받지 않는다
    private static OffsetDateTime timestamp(Instant instant) {
        return instant.atOffset(ZoneOffset.UTC);
    }
}
