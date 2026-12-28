package com.adlab.tracking.infrastructure;

import com.adlab.tracking.domain.AcceptedEvent;
import com.adlab.tracking.domain.AdEventType;
import com.adlab.tracking.domain.Disposition;
import com.adlab.tracking.domain.ReceiptPosition;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Optional;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/** 수신 기록, 이벤트 식별, 노출별 이벤트를 저장한다. 트랜잭션은 호출하는 쪽이 연다. */
@Repository
public class TrackingRepository {

    /** 결정 시점에 남긴 광고 조건 중 검증과 과금에 쓰는 값. */
    public record ServedSnapshot(Instant decidedAt, Instant playUntil, long cpmKrw, String billingPolicy) {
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

    public long nextSyncOffset() {
        return jdbc.sql("SELECT nextval('sync_receipt_offset')").query(Long.class).single();
    }

    // PostgreSQL JDBC 드라이버는 Instant를 직접 받지 않는다
    private static OffsetDateTime timestamp(Instant instant) {
        return instant.atOffset(ZoneOffset.UTC);
    }
}
