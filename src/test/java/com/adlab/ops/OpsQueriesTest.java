package com.adlab.ops;

import static org.assertj.core.api.Assertions.assertThat;

import com.adlab.support.IntegrationTest;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

@IntegrationTest
class OpsQueriesTest {

    @Autowired
    OpsQueries queries;

    @Autowired
    JdbcClient jdbc;

    @Autowired
    PlatformTransactionManager transactionManager;

    @Test
    @DisplayName("설정의 발행자 ID가 대소문자만 바뀌었어도 예전 ID로 저장한 이벤트를 먼저 찾는다")
    void prefersExactPublisher() {
        insert("Player", "e-1", "imp-old");
        insert("player", "e-1", "imp-new");
        insert("player", "e-2", "imp-2");

        assertThat(queries.findEvent("Player", "e-1").orElseThrow().impressionId()).isEqualTo("imp-old");
        assertThat(queries.findEvent("player", "e-1").orElseThrow().impressionId()).isEqualTo("imp-new");
        assertThat(queries.findEvent("PLAYER", "e-2").orElseThrow().impressionId()).isEqualTo("imp-2");
        assertThat(queries.findEvent("other", "e-1")).isEmpty();
    }

    private void insert(String publisherId, String eventId, String impressionId) {
        jdbc.sql("""
                        INSERT INTO event_identity (publisher_id, event_id, payload_hash, impression_id, type,
                                                    occurred_at, received_at, schema_version, state)
                        VALUES (:publisherId, :eventId, 'h', :impressionId, 'IMPRESSION',
                                TIMESTAMPTZ '2027-01-01 00:00:00Z', TIMESTAMPTZ '2027-01-01 00:00:01Z', 1, 'CHARGED')
                        """)
                .param("publisherId", publisherId)
                .param("eventId", eventId)
                .param("impressionId", impressionId)
                .update();
    }

    @Test
    @DisplayName("이벤트 조회는 발행자와 이벤트 ID 모두를 PK 조건으로 쓴다")
    void usesPrimaryKey() {
        List<String> plan = new TransactionTemplate(transactionManager).execute(status -> {
            // 빈 표에서는 순차 검색을 고르므로 인덱스를 쓸 수 있는지만 보도록 끈다
            jdbc.sql("SET LOCAL enable_seqscan = off").update();
            return jdbc.sql("EXPLAIN " + OpsQueries.FIND_EVENT)
                    .param("publisherId", "player")
                    .param("eventId", "e-1")
                    .query(String.class)
                    .list();
        });

        assertThat(String.join("\n", plan))
                .contains("event_identity_pkey")
                .containsPattern("Index Cond: .*publisher_id.*event_id");
    }
}
