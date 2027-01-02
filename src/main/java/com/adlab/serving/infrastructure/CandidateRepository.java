package com.adlab.serving.infrastructure;

import com.adlab.serving.domain.Candidate;
import com.adlab.shared.Deadline;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.stereotype.Repository;

/** 결정 시각에 내보낼 수 있는 직접 광고 후보를 조회한다. */
@Repository
public class CandidateRepository {

    // 정렬은 AdSelector와 같아야 하므로 creative_id는 DB 기본 collation이 아닌 코드값("C")으로 비교한다
    private static final String FIND_ELIGIBLE = """
            SELECT c.campaign_id, c.version, cr.creative_id, c.priority, p.cpm_krw, cr.duration_sec, cr.media_ref
            FROM campaign c
            JOIN campaign_policy p ON p.campaign_id = c.campaign_id AND p.version = c.version
            JOIN creative cr ON cr.campaign_id = c.campaign_id
            WHERE c.status = 'ACTIVE'
              AND c.starts_at <= :decidedAt
              AND c.ends_at > :decidedAt
              AND cr.approved
              AND cr.enabled
              AND (cardinality(p.placement_ids) = 0 OR :placementId = ANY (p.placement_ids))
              AND (cardinality(p.device_types) = 0 OR :deviceType = ANY (p.device_types))
            ORDER BY c.priority DESC, p.cpm_krw DESC, cr.creative_id COLLATE "C"
            LIMIT 100
            """;

    private final BudgetedSql jdbc;

    CandidateRepository(BudgetedSql jdbc) {
        this.jdbc = jdbc;
    }

    /** 순위순으로 최대 100건. */
    public List<Candidate> findEligible(Deadline deadline, String placementId, String deviceType, Instant decidedAt) {
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("placementId", placementId)
                .addValue("deviceType", deviceType)
                // PostgreSQL JDBC 드라이버는 Instant를 직접 받지 않는다
                .addValue("decidedAt", decidedAt.atOffset(ZoneOffset.UTC));
        return jdbc.query(deadline, FIND_ELIGIBLE, params,
                (rs, rowNum) -> new Candidate(
                        rs.getString("campaign_id"),
                        rs.getLong("version"),
                        rs.getString("creative_id"),
                        rs.getInt("priority"),
                        rs.getLong("cpm_krw"),
                        rs.getInt("duration_sec"),
                        rs.getString("media_ref")));
    }
}
