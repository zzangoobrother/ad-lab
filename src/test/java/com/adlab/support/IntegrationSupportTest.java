package com.adlab.support;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.testcontainers.context.ImportTestcontainers;
import org.springframework.jdbc.core.simple.JdbcClient;

@IntegrationTest
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class IntegrationSupportTest {

    @Autowired
    Fixtures fixtures;

    @Autowired
    JdbcClient jdbc;

    // @Configuration을 붙이면 이 테스트의 기본 설정을 대체하므로 붙이지 않는다
    @ImportTestcontainers(SharedContainers.class)
    static class ContainersOnly {
    }

    @Test
    @Order(1)
    @DisplayName("기준 데이터는 지면, 캠페인과 정책, 소재를 넣는다")
    void insertsFixtures() {
        fixtures.placement("pl-1", "LIVE", 2, 60, "SLATE");
        fixtures.campaign("cmp-1", 1, 10_000);
        fixtures.creative("cr-1", "cmp-1", 30);

        assertThat(count("placement")).isOne();
        assertThat(count("campaign")).isOne();
        assertThat(count("campaign_policy")).isOne();
        assertThat(count("creative")).isOne();
    }

    @Test
    @Order(2)
    @DisplayName("다음 테스트 전에 모든 표를 비우되 Flyway 이력은 남긴다")
    void cleansTablesButKeepsFlywayHistory() {
        assertThat(count("placement")).isZero();
        assertThat(count("campaign")).isZero();
        assertThat(count("creative")).isZero();
        assertThat(count("flyway_schema_history")).isPositive();
    }

    @Test
    @DisplayName("컨텍스트 하나가 닫혀도 공유 컨테이너는 계속 실행된다")
    void keepsContainersAfterContextClose() {
        new SpringApplicationBuilder(ContainersOnly.class)
                .web(WebApplicationType.NONE)
                .run()
                .close();

        assertThat(SharedContainers.POSTGRES.isRunning()).isTrue();
        assertThat(SharedContainers.KAFKA.isRunning()).isTrue();
    }

    private long count(String table) {
        return jdbc.sql("SELECT count(*) FROM " + table).query(Long.class).single();
    }
}
