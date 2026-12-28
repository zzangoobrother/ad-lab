package com.adlab.ops;

import com.adlab.shared.ClientProperties;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/** 운영 조회. 읽기만 한다. */
@Repository
public class OpsQueries {

    public record EventRow(String eventId, String impressionId, String state, String reason) {
    }

    public record AdRow(int slotIndex, String impressionId, String source, String campaignRef, String creativeRef,
            long cpmKrw, String currency, String billingPolicy, String mediaRef, int durationSec) {
    }

    /** 추적 토큰을 다시 만들 수 있는 값(서명 키 ID)은 넣지 않는다. */
    public record DecisionView(String decisionId, String sessionId, String breakId, String outcome, String reason,
            Instant decidedAt, Instant playUntil, Instant receiveUntil, int remainingDurationSec, String fallback,
            List<AdRow> ads) {
    }

    public record LedgerEntry(long entryId, String impressionId, String entryType, long amountMilliKrw,
            String currency, LocalDate businessDate, String billingPolicy, Instant createdAt, String adjustmentRef) {
    }

    private record DecisionRow(DecisionView decision, AdRow ad) {
    }

    /** PK(publisher_id, event_id)를 그대로 쓴다. */
    static final String FIND_EVENT = """
            SELECT event_id, impression_id, state, reason FROM event_identity
            WHERE publisher_id = :publisherId AND event_id = :eventId
            """;

    private final JdbcClient jdbc;
    private final ClientProperties clients;

    OpsQueries(JdbcClient jdbc, ClientProperties clients) {
        this.jdbc = jdbc;
        this.clients = clients;
    }

    /** 받은 발행자 ID 그대로 먼저 찾고, 없으면 대소문자만 다른 설정의 발행자로 찾는다. */
    public Optional<EventRow> findEvent(String publisherId, String eventId) {
        return findExact(publisherId, eventId)
                .or(() -> configuredId(publisherId).flatMap(id -> findExact(id, eventId)));
    }

    private Optional<EventRow> findExact(String publisherId, String eventId) {
        return jdbc.sql(FIND_EVENT)
                .param("publisherId", publisherId)
                .param("eventId", eventId)
                .query((rs, row) -> new EventRow(rs.getString("event_id"), rs.getString("impression_id"),
                        rs.getString("state"), rs.getString("reason")))
                .optional();
    }

    // 저장하는 publisherId는 설정의 clientId이므로, 조건에 함수를 쓰지 않고 여기서 맞춘다
    private Optional<String> configuredId(String publisherId) {
        return clients.clients().keySet().stream()
                .filter(id -> id.equalsIgnoreCase(publisherId) && !id.equals(publisherId))
                .sorted()
                .findFirst();
    }

    public Optional<DecisionView> findDecision(String decisionId) {
        List<DecisionRow> rows = jdbc.sql("""
                        SELECT d.decision_id, d.session_id, d.break_id, d.outcome, d.reason, d.decided_at,
                               d.play_until, d.receive_until, d.remaining_sec, d.fallback, a.impression_id,
                               a.slot_index, a.source, a.campaign_ref, a.creative_ref, a.cpm_krw, a.currency,
                               a.billing_policy, a.media_ref, a.duration_sec
                        FROM ad_decision d
                        LEFT JOIN served_ad a ON a.decision_id = d.decision_id
                        WHERE d.decision_id = :decisionId
                        ORDER BY a.slot_index
                        """)
                .param("decisionId", decisionId)
                .query((rs, row) -> new DecisionRow(decision(rs), ad(rs)))
                .list();
        return rows.stream().findFirst().map(first -> {
            DecisionView d = first.decision();
            return new DecisionView(d.decisionId(), d.sessionId(), d.breakId(), d.outcome(), d.reason(),
                    d.decidedAt(), d.playUntil(), d.receiveUntil(), d.remainingDurationSec(), d.fallback(),
                    rows.stream().map(DecisionRow::ad).filter(Objects::nonNull).toList());
        });
    }

    public List<LedgerEntry> findLedger(String impressionId) {
        return jdbc.sql("""
                        SELECT entry_id, impression_id, entry_type, amount_milli_krw, currency, business_date,
                               billing_policy, created_at, adjustment_ref
                        FROM ledger
                        WHERE impression_id = :impressionId
                        ORDER BY entry_id
                        """)
                .param("impressionId", impressionId)
                .query((rs, row) -> new LedgerEntry(
                        rs.getLong("entry_id"),
                        rs.getString("impression_id"),
                        rs.getString("entry_type"),
                        rs.getLong("amount_milli_krw"),
                        rs.getString("currency"),
                        rs.getObject("business_date", LocalDate.class),
                        rs.getString("billing_policy"),
                        instant(rs, "created_at"),
                        rs.getString("adjustment_ref")))
                .list();
    }

    private static DecisionView decision(ResultSet rs) throws SQLException {
        return new DecisionView(rs.getString("decision_id"), rs.getString("session_id"), rs.getString("break_id"),
                rs.getString("outcome"), rs.getString("reason"), instant(rs, "decided_at"),
                instant(rs, "play_until"), instant(rs, "receive_until"), rs.getInt("remaining_sec"),
                rs.getString("fallback"), List.of());
    }

    // 광고가 없는 결정은 광고 열이 모두 null인 행 하나로 온다
    private static AdRow ad(ResultSet rs) throws SQLException {
        String impressionId = rs.getString("impression_id");
        if (impressionId == null) {
            return null;
        }
        return new AdRow(rs.getInt("slot_index"), impressionId, rs.getString("source"),
                rs.getString("campaign_ref"), rs.getString("creative_ref"), rs.getLong("cpm_krw"),
                rs.getString("currency"), rs.getString("billing_policy"), rs.getString("media_ref"),
                rs.getInt("duration_sec"));
    }

    private static Instant instant(ResultSet rs, String column) throws SQLException {
        return rs.getObject(column, OffsetDateTime.class).toInstant();
    }
}
