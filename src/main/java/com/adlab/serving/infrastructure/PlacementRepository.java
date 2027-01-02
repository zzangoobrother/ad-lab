package com.adlab.serving.infrastructure;

import com.adlab.serving.domain.Placement;
import com.adlab.shared.Deadline;
import java.util.Arrays;
import java.util.Optional;
import java.util.Set;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.stereotype.Repository;

/** 광고 지면을 조회한다. */
@Repository
public class PlacementRepository {

    private final BudgetedSql jdbc;

    PlacementRepository(BudgetedSql jdbc) {
        this.jdbc = jdbc;
    }

    public Optional<Placement> find(Deadline deadline, String placementId) {
        return jdbc.query(deadline, """
                        SELECT placement_id, content_type, device_types, max_ads, max_duration_sec, fallback
                        FROM placement
                        WHERE placement_id = :placementId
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
}
