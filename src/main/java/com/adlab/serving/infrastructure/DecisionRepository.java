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
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.stereotype.Repository;

/** 결정과 스냅샷을 저장하고, 저장 직전 확인에 필요한 행을 잠근다. 모두 호출자의 트랜잭션에서 실행한다. */
@Repository
public class DecisionRepository {

    private static final String CURRENCY = "KRW";
    private static final String BILLING_POLICY = "CPM_V1";

    private final BudgetedSql jdbc;

    DecisionRepository(BudgetedSql jdbc) {
        this.jdbc = jdbc;
    }

    /** 결정과 광고를 SQL 한 번으로 읽는다. */
    public Optional<Decision> find(Deadline deadline, String sessionId, String breakId) {
        List<Row> rows = jdbc.query(deadline, """
                        SELECT d.decision_id, d.session_id, d.break_id, d.fingerprint, d.outcome, d.reason,
                               d.decided_at, d.play_until, d.receive_until, d.remaining_sec, d.fallback,
                               d.signing_key_id, a.impression_id, a.slot_index, a.source, a.campaign_ref,
                               a.creative_ref, a.cpm_krw, a.media_ref, a.duration_sec
                        FROM ad_decision d
                        LEFT JOIN served_ad a ON a.decision_id = d.decision_id
                        WHERE d.session_id = :sessionId AND d.break_id = :breakId
                        ORDER BY a.slot_index
                        """,
                new MapSqlParameterSource().addValue("sessionId", sessionId).addValue("breakId", breakId),
                (rs, rowNum) -> new Row(decisionWithoutAds(rs), ad(rs)));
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

    public Optional<Placement> lockPlacement(Deadline deadline, String placementId) {
        return jdbc.query(deadline, """
                        SELECT placement_id, content_type, device_types, max_ads, max_duration_sec, fallback
                        FROM placement
                        WHERE placement_id = :placementId
                        FOR SHARE
                        """,
                new MapSqlParameterSource("placementId", placementId),
                (rs, rowNum) -> new Placement(
                        rs.getString("placement_id"),
                        Placement.ContentType.valueOf(rs.getString("content_type")),
                        Set.copyOf(Arrays.asList((String[]) rs.getArray("device_types").getArray())),
                        rs.getInt("max_ads"),
                        rs.getInt("max_duration_sec"),
                        Placement.Fallback.valueOf(rs.getString("fallback"))))
                .stream()
                .findFirst();
    }

    public Map<String, LockedCampaign> lockCampaigns(Deadline deadline, List<String> campaignIds) {
        if (campaignIds.isEmpty()) {
            return Map.of();
        }
        return jdbc.query(deadline, """
                        SELECT campaign_id, status, starts_at, ends_at, version
                        FROM campaign
                        WHERE campaign_id IN (:ids)
                        ORDER BY campaign_id
                        FOR SHARE
                        """,
                new MapSqlParameterSource("ids", campaignIds),
                (rs, rowNum) -> new LockedCampaign(
                        rs.getString("campaign_id"),
                        "ACTIVE".equals(rs.getString("status")),
                        instant(rs, "starts_at"),
                        instant(rs, "ends_at"),
                        rs.getLong("version")))
                .stream()
                .collect(Collectors.toMap(LockedCampaign::campaignId, Function.identity()));
    }

    public Map<String, LockedCreative> lockCreatives(Deadline deadline, List<String> creativeIds) {
        if (creativeIds.isEmpty()) {
            return Map.of();
        }
        return jdbc.query(deadline, """
                        SELECT creative_id, campaign_id, duration_sec, media_ref, approved, enabled
                        FROM creative
                        WHERE creative_id IN (:ids)
                        ORDER BY creative_id
                        FOR SHARE
                        """,
                new MapSqlParameterSource("ids", creativeIds),
                (rs, rowNum) -> new LockedCreative(
                        rs.getString("creative_id"),
                        rs.getString("campaign_id"),
                        rs.getInt("duration_sec"),
                        rs.getString("media_ref"),
                        rs.getBoolean("approved"),
                        rs.getBoolean("enabled")))
                .stream()
                .collect(Collectors.toMap(LockedCreative::creativeId, Function.identity()));
    }

    /** @return 같은 세션과 광고 구간의 결정이 이미 있으면 거짓 */
    public boolean insertDecision(Deadline deadline, Decision decision) {
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("decisionId", decision.decisionId())
                .addValue("sessionId", decision.sessionId())
                .addValue("breakId", decision.breakId())
                .addValue("fingerprint", decision.fingerprint())
                .addValue("outcome", decision.outcome().name())
                .addValue("reason", decision.reason())
                .addValue("decidedAt", timestamp(decision.decidedAt()))
                .addValue("playUntil", timestamp(decision.playUntil()))
                .addValue("receiveUntil", timestamp(decision.receiveUntil()))
                .addValue("remainingSec", decision.remainingSec())
                .addValue("fallback", decision.fallback() == null ? null : decision.fallback().name())
                .addValue("signingKeyId", decision.signingKeyId());
        return jdbc.update(deadline, """
                        INSERT INTO ad_decision (decision_id, session_id, break_id, fingerprint, outcome, reason,
                            decided_at, play_until, receive_until, remaining_sec, fallback, signing_key_id)
                        VALUES (:decisionId, :sessionId, :breakId, :fingerprint, :outcome, :reason,
                            :decidedAt, :playUntil, :receiveUntil, :remainingSec, :fallback, :signingKeyId)
                        ON CONFLICT (session_id, break_id) DO NOTHING
                        """,
                params) == 1;
    }

    /** 광고 수와 상관없이 SQL 한 번으로 저장한다. */
    public void insertAds(Deadline deadline, String decisionId, List<DecidedAd> ads) {
        if (ads.isEmpty()) {
            return;
        }
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("decisionId", decisionId)
                .addValue("currency", CURRENCY)
                .addValue("billingPolicy", BILLING_POLICY);
        for (int i = 0; i < ads.size(); i++) {
            DecidedAd ad = ads.get(i);
            params.addValue("impressionId" + i, ad.impressionId())
                    .addValue("slotIndex" + i, ad.slotIndex())
                    .addValue("source" + i, ad.source().name())
                    .addValue("campaignRef" + i, ad.campaignRef())
                    .addValue("creativeRef" + i, ad.creativeRef())
                    .addValue("cpmKrw" + i, ad.cpmKrw())
                    .addValue("mediaRef" + i, ad.mediaRef())
                    .addValue("durationSec" + i, ad.durationSec());
        }
        String rows = IntStream.range(0, ads.size())
                .mapToObj(i -> ("(:impressionId%1$s, :decisionId, :slotIndex%1$s, :source%1$s, :campaignRef%1$s, "
                        + ":creativeRef%1$s, :cpmKrw%1$s, :currency, :billingPolicy, :mediaRef%1$s, :durationSec%1$s)")
                        .formatted(i))
                .collect(Collectors.joining(", "));
        jdbc.update(deadline, """
                        INSERT INTO served_ad (impression_id, decision_id, slot_index, source, campaign_ref,
                            creative_ref, cpm_krw, currency, billing_policy, media_ref, duration_sec)
                        VALUES\s""" + rows,
                params);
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
