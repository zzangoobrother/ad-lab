package com.adlab.serving.application;

import static org.assertj.core.api.Assertions.assertThat;

import com.adlab.support.IntegrationTest;
import com.zaxxer.hikari.HikariDataSource;
import javax.sql.DataSource;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

@IntegrationTest
class ConnectionSettingsTest {

    @Autowired
    DataSource dataSource;

    @Autowired
    DecisionAdmission admission;

    @Test
    @DisplayName("연결 풀 20개 중 결정은 16개까지만 쓰고 연결과 소켓 대기를 제한한다")
    void boundsPoolAndWaits() {
        HikariDataSource hikari = (HikariDataSource) dataSource;

        assertThat(hikari.getMaximumPoolSize()).isEqualTo(20);
        assertThat(hikari.getConnectionTimeout()).isEqualTo(250);
        assertThat(hikari.getValidationTimeout()).isEqualTo(250);
        assertThat(hikari.getDataSourceProperties())
                .containsEntry("connectTimeout", "1")
                .containsEntry("socketTimeout", "5");
        assertThat(admission.availablePermits()).isEqualTo(16);
    }
}
