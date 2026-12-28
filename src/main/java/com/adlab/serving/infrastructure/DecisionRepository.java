package com.adlab.serving.infrastructure;

import com.adlab.serving.domain.AdSource;
import com.adlab.serving.domain.DecidedAd;
import com.adlab.serving.domain.Decision;
import com.adlab.serving.domain.Outcome;
import com.adlab.serving.domain.Placement;
import com.adlab.shared.Deadline;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/** 결정과 스냅샷을 저장하고, 저장 직전 확인에 필요한 행을 잠근다. 모두 호출자의 트랜잭션에서 실행한다. */
@Repository
public class DecisionRepository {

    private static final String CURRENCY = "KRW";
    private static final String BILLING_POLICY = "CPM_V1";

    private final JdbcClient jdbc;

    DecisionRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /** 이후 SQL의 실행과 잠금 대기를 남은 예산으로 제한한다. 트랜잭션이 끝나면 풀린다. */
    public void applyTimeout(Deadline deadline) {
        // 0은 제한 없음이므로 남은 시간이 1ms보다 작으면 실행하지 않는다
        long millis = deadline.remaining().toMillis();
        if (millis <= 0) {
            throw new QueryTimeoutException("시간 예산 소진");
        }
        jdbc.sql("SELECT set_config('statement_timeout', :ms, true), set_config('lock_timeout', :ms, true)")
                .param("ms", Long.toString(millis))
                .query((rs, rowNum) -> rowNum)
                .single();
    }

    /** 결정과 광고를 SQL 한 번으로 읽는다. */
    public Optional<Decision> find(String sessionId, String breakId) {
        List<Row> rows = jdbc.sql("""
                        SELECT d.decision_id, d.session_id, d.break_id, d.fingerprint, d.outcome, d.reason,
                               d.decided_at, d.play_until, d.receive_until, d.remaining_sec, d.fallback,
                               d.signing_key_id, a.impression_id, a.slot_index, a.source, a.campaign_ref,
                               a.creative_ref, a.cpm_krw, a.media_ref, a.duration_sec
                        FROM ad_decision d
                        LEFT JOIN served_ad a ON a.decision_id = d.decision_id
                        WHERE d.session_id = :sessionId AND d.break_id = :breakId
                        ORDER BY a.slot_index
                        """)
                .param("sessionId", sessionId)
                .param("breakId", breakId)
                .query((rs, rowNum) -> new Row(decisionWithoutAds(rs), ad(rs)))
                .list();
        return rows.stream().findFirst()
                .map(first -> withAds(first.decision(),
                        rows.stream().map(Row::ad).filter(Objects::nonNull).toList()));
    }

    private static Decision decisionWithoutAds(ResultSet rs) throws SQLException {
        String fallback = rs.getString("fallback");
        return new Decision(
                rs.getString("decision_id"),
                rs.getString("session_id"),
                rs.getString("break_id"),
                rs.getString("fingerprint"),
                Outcome.valueOf(rs.getString("outcome")),
                rs.getString("reason"),
                instant(rs, "decided_at"),
                instant(rs, "play_until"),
                instant(rs, "receive_until"),
                rs.getInt("remaining_sec"),
                fallback == null ? null : Placement.Fallback.valueOf(fallback),
                rs.getString("signing_key_id"),
                List.of());
    }

    // 광고가 없는 결정은 광고 열이 모두 null인 행 하나로 온다
    private static DecidedAd ad(ResultSet rs) throws SQLException {
        String impressionId = rs.getString("impression_id");
        if (impressionId == null) {
            return null;
        }
        return new DecidedAd(
                impressionId,
                rs.getInt("slot_index"),
                AdSource.valueOf(rs.getString("source")),
                rs.getString("campaign_ref"),
                rs.getString("creative_ref"),
                rs.getLong("cpm_krw"),
                rs.getString("media_ref"),
                rs.getInt("duration_sec"));
    }

    public Optional<Placement> lockPlacement(String placementId) {
        return jdbc.sql("""
                        SELECT placement_id, content_type, device_types, max_ads, max_duration_sec, fallback
                        FROM placement
                        WHERE placement_id = :placementId
                        FOR SHARE
                        """)
                .param("placementId", placementId)
                .query((rs, rowNum) -> new Placement(
                        rs.getString("placement_id"),
                        Placement.ContentType.valueOf(rs.getString("content_type")),
                        Set.copyOf(Arrays.asList((String[]) rs.getArray("device_types").getArray())),
                        rs.getInt("max_ads"),
                        rs.getInt("max_duration_sec"),
                        Placement.Fallback.valueOf(rs.getString("fallback"))))
                .optional();
    }

    public Map<String, LockedCampaign> lockCampaigns(List<String> campaignIds) {
        if (campaignIds.isEmpty()) {
            return Map.of();
        }
        return jdbc.sql("""
                        SELECT campaign_id, status, starts_at, ends_at, version
                        FROM campaign
                        WHERE campaign_id IN (:ids)
                        ORDER BY campaign_id
                        FOR SHARE
                        """)
                .param("ids", campaignIds)
                .query((rs, rowNum) -> new LockedCampaign(
                        rs.getString("campaign_id"),
                        "ACTIVE".equals(rs.getString("status")),
                        instant(rs, "starts_at"),
                        instant(rs, "ends_at"),
                        rs.getLong("version")))
                .list()
                .stream()
                .collect(Collectors.toMap(LockedCampaign::campaignId, Function.identity()));
    }

    public Map<String, LockedCreative> lockCreatives(List<String> creativeIds) {
        if (creativeIds.isEmpty()) {
            return Map.of();
        }
        return jdbc.sql("""
                        SELECT creative_id, campaign_id, duration_sec, media_ref, approved, enabled
                        FROM creative
                        WHERE creative_id IN (:ids)
                        ORDER BY creative_id
                        FOR SHARE
                        """)
                .param("ids", creativeIds)
                .query((rs, rowNum) -> new LockedCreative(
                        rs.getString("creative_id"),
                        rs.getString("campaign_id"),
                        rs.getInt("duration_sec"),
                        rs.getString("media_ref"),
                        rs.getBoolean("approved"),
                        rs.getBoolean("enabled")))
                .list()
                .stream()
                .collect(Collectors.toMap(LockedCreative::creativeId, Function.identity()));
    }

    /** @return 같은 세션과 광고 구간의 결정이 이미 있으면 거짓 */
    public boolean insertDecision(Decision decision) {
        return jdbc.sql("""
                        INSERT INTO ad_decision (decision_id, session_id, break_id, fingerprint, outcome, reason,
                            decided_at, play_until, receive_until, remaining_sec, fallback, signing_key_id)
                        VALUES (:decisionId, :sessionId, :breakId, :fingerprint, :outcome, :reason,
                            :decidedAt, :playUntil, :receiveUntil, :remainingSec, :fallback, :signingKeyId)
                        ON CONFLICT (session_id, break_id) DO NOTHING
                        """)
                .param("decisionId", decision.decisionId())
                .param("sessionId", decision.sessionId())
                .param("breakId", decision.breakId())
                .param("fingerprint", decision.fingerprint())
                .param("outcome", decision.outcome().name())
                .param("reason", decision.reason())
                .param("decidedAt", timestamp(decision.decidedAt()))
                .param("playUntil", timestamp(decision.playUntil()))
                .param("receiveUntil", timestamp(decision.receiveUntil()))
                .param("remainingSec", decision.remainingSec())
                .param("fallback", decision.fallback() == null ? null : decision.fallback().name())
                .param("signingKeyId", decision.signingKeyId())
                .update() == 1;
    }

    /** 광고 수와 상관없이 SQL 한 번으로 저장한다. */
    public void insertAds(String decisionId, List<DecidedAd> ads) {
        if (ads.isEmpty()) {
            return;
        }
        List<Object> params = new ArrayList<>();
        for (DecidedAd ad : ads) {
            Collections.addAll(params, ad.impressionId(), decisionId, ad.slotIndex(), ad.source().name(),
                    ad.campaignRef(), ad.creativeRef(), ad.cpmKrw(), CURRENCY, BILLING_POLICY, ad.mediaRef(),
                    ad.durationSec());
        }
        String rows = String.join(", ", Collections.nCopies(ads.size(), "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"));
        jdbc.sql("""
                        INSERT INTO served_ad (impression_id, decision_id, slot_index, source, campaign_ref,
                            creative_ref, cpm_krw, currency, billing_policy, media_ref, duration_sec)
                        VALUES\s""" + rows)
                .params(params)
                .update();
    }

    private static Decision withAds(Decision decision, List<DecidedAd> ads) {
        return new Decision(decision.decisionId(), decision.sessionId(), decision.breakId(), decision.fingerprint(),
                decision.outcome(), decision.reason(), decision.decidedAt(), decision.playUntil(),
                decision.receiveUntil(), decision.remainingSec(), decision.fallback(), decision.signingKeyId(), ads);
    }

    private static Instant instant(ResultSet rs, String column) throws SQLException {
        return rs.getObject(column, OffsetDateTime.class).toInstant();
    }

    // PostgreSQL JDBC 드라이버는 Instant를 직접 받지 않는다
    private static OffsetDateTime timestamp(Instant instant) {
        return instant.atOffset(ZoneOffset.UTC);
    }

    private record Row(Decision decision, DecidedAd ad) {
    }

    public record LockedCampaign(String campaignId, boolean active, Instant startsAt, Instant endsAt, long version) {
    }

    public record LockedCreative(String creativeId, String campaignId, int durationSec, String mediaRef,
            boolean approved, boolean enabled) {
    }
}
