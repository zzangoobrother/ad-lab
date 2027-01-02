package com.adlab.serving.infrastructure;

import static org.assertj.core.api.Assertions.assertThat;

import com.adlab.serving.domain.Placement;
import com.adlab.shared.Deadline;
import com.adlab.support.Fixtures;
import com.adlab.support.IntegrationTest;
import java.time.Duration;
import java.util.Set;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;

@IntegrationTest
class PlacementRepositoryTest {

    @Autowired
    PlacementRepository repository;

    @Autowired
    Fixtures fixtures;

    @Autowired
    JdbcClient jdbc;

    @Test
    @DisplayName("지면의 콘텐츠 종류, 기기, 상한, 대체 정책을 읽는다")
    void findsPlacement() {
        fixtures.placement("pl-1", "LIVE", 2, 60, "SLATE");
        jdbc.sql("UPDATE placement SET device_types = '{CTV,MOBILE}' WHERE placement_id = 'pl-1'").update();

        assertThat(repository.find(deadline(), "pl-1")).contains(new Placement(
                "pl-1", Placement.ContentType.LIVE, Set.of("CTV", "MOBILE"), 2, 60, Placement.Fallback.SLATE));
    }

    @Test
    @DisplayName("기기 목록에 같은 값이 두 번 있어도 읽는다")
    void ignoresDuplicateDevices() {
        fixtures.placement("pl-1", "LIVE", 2, 60, "SLATE");
        jdbc.sql("UPDATE placement SET device_types = '{CTV,CTV}' WHERE placement_id = 'pl-1'").update();

        assertThat(repository.find(deadline(), "pl-1").orElseThrow().deviceTypes()).containsExactly("CTV");
    }

    @Test
    @DisplayName("없는 지면은 빈 값이다")
    void returnsEmptyForUnknownPlacement() {
        assertThat(repository.find(deadline(), "pl-none")).isEmpty();
    }

    private static Deadline deadline() {
        return Deadline.after(Duration.ofSeconds(5));
    }
}
