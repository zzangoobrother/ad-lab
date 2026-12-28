package com.adlab.tracking;

import static com.adlab.tracking.TrackingTestData.DECIDED_AT;
import static com.adlab.tracking.TrackingTestData.at;
import static com.adlab.tracking.TrackingTestData.count;
import static com.adlab.tracking.TrackingTestData.event;
import static com.adlab.tracking.TrackingTestData.runTogether;
import static com.adlab.tracking.TrackingTestData.servedAd;
import static com.adlab.tracking.TrackingTestData.state;
import static com.adlab.tracking.domain.AdEventType.IMPRESSION;
import static org.assertj.core.api.Assertions.assertThat;

import com.adlab.support.IntegrationTest;
import com.adlab.tracking.application.EventProcessor;
import com.adlab.tracking.application.PendingReplayer;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

@IntegrationTest
class PendingReplayerTest {

    @Autowired
    EventProcessor processor;

    @Autowired
    PendingReplayer replayer;

    @Autowired
    JdbcClient jdbc;

    @Autowired
    PlatformTransactionManager transactionManager;

    @Test
    @DisplayName("결정이 생긴 뒤 replay하면 한 번 과금하고 다시 replay하면 0건이다")
    void chargesPendingEventOnce() {
        processor.process(event("e-1", "imp-1", IMPRESSION), at(0));
        assertThat(replayer.replay(10)).isZero();
        servedAd(jdbc, "imp-1", DECIDED_AT, 10_000);

        assertThat(replayer.replay(10)).isOne();
        assertThat(replayer.replay(10)).isZero();

        assertThat(count(jdbc, "ledger")).isOne();
        assertThat(count(jdbc, "impression_event")).isOne();
        assertThat(state(jdbc, "e-1")).isEqualTo("CHARGED");
        // 처음 받은 때의 기록은 바꾸지 않는다
        assertThat(jdbc.sql("SELECT disposition FROM event_receipt").query(String.class).single())
                .isEqualTo("PENDING_MATCH");
    }

    @Test
    @DisplayName("결정이 없는 오래된 행이 앞에 몰려 있어도 뒤의 처리 가능한 행에 도달한다")
    void skipsUnmatchedRows() {
        for (int i = 0; i < 5; i++) {
            processor.process(event("old-" + i, "imp-none-" + i, IMPRESSION,
                    DECIDED_AT, DECIDED_AT.plusSeconds(1)), at(i));
        }
        processor.process(event("e-1", "imp-1", IMPRESSION), at(10));
        servedAd(jdbc, "imp-1", DECIDED_AT, 10_000);

        assertThat(replayer.replay(1)).isOne();
        assertThat(state(jdbc, "e-1")).isEqualTo("CHARGED");
        assertThat(state(jdbc, "old-0")).isEqualTo("PENDING_MATCH");
    }

    @Test
    @DisplayName("limit만큼만 처리한다")
    void respectsLimit() {
        for (int i = 0; i < 3; i++) {
            processor.process(event("e-" + i, "imp-" + i, IMPRESSION), at(i));
            servedAd(jdbc, "imp-" + i, DECIDED_AT, 10_000);
        }

        assertThat(replayer.replay(2)).isEqualTo(2);
        assertThat(replayer.replay(2)).isOne();
    }

    @Test
    @DisplayName("재생 허용 시간을 벗어난 미매칭 이벤트는 격리하고 건수에 넣는다")
    void quarantinesOutsideWindowOnReplay() {
        Instant late = DECIDED_AT.plus(Duration.ofHours(1));
        processor.process(event("e-1", "imp-1", IMPRESSION, late, late), at(0));
        servedAd(jdbc, "imp-1", DECIDED_AT, 10_000);

        assertThat(replayer.replay(10)).isOne();
        assertThat(state(jdbc, "e-1")).isEqualTo("QUARANTINED");
        assertThat(count(jdbc, "ledger")).isZero();
    }

    @Test
    @DisplayName("미래 시각 검증에는 처리 시각이 아니라 저장된 received_at을 쓴다")
    void validatesAgainstStoredReceivedAt() {
        servedAd(jdbc, "imp-1", DECIDED_AT, 10_000);
        jdbc.sql("""
                        INSERT INTO event_identity (publisher_id, event_id, payload_hash, impression_id, type,
                                                    occurred_at, received_at, schema_version, state)
                        VALUES ('pub-1', 'e-1', 'hash', 'imp-1', 'IMPRESSION', :occurredAt, :receivedAt, 1,
                                'PENDING_MATCH')
                        """)
                .param("occurredAt", DECIDED_AT.plusSeconds(60).atOffset(ZoneOffset.UTC))
                .param("receivedAt", DECIDED_AT.atOffset(ZoneOffset.UTC))
                .update();

        assertThat(replayer.replay(10)).isOne();
        assertThat(state(jdbc, "e-1")).isEqualTo("QUARANTINED");
    }

    @Test
    @DisplayName("재처리에서도 지원하지 않는 과금 정책은 격리하고 과금하지 않는다")
    void quarantinesUnsupportedBillingPolicyOnReplay() {
        processor.process(event("e-1", "imp-1", IMPRESSION), at(0));
        servedAd(jdbc, "imp-1", DECIDED_AT, 10_000, "CPM_V2");

        assertThat(replayer.replay(10)).isOne();
        assertThat(state(jdbc, "e-1")).isEqualTo("QUARANTINED");
        assertThat(count(jdbc, "ledger")).isZero();
        assertThat(count(jdbc, "impression_event")).isZero();
    }

    @Test
    @DisplayName("재처리에서도 기존 CHARGE와 금액이 다르면 격리한다")
    void quarantinesChargeMismatchOnReplay() {
        processor.process(event("e-1", "imp-1", IMPRESSION), at(0));
        servedAd(jdbc, "imp-1", DECIDED_AT, 10_000);
        jdbc.sql("""
                        INSERT INTO ledger (impression_id, entry_type, amount_milli_krw, currency, business_date,
                                            billing_policy, created_at)
                        VALUES ('imp-1', 'CHARGE', 9999, 'KRW', DATE '2027-01-05', 'CPM_V1', now())
                        """)
                .update();

        assertThat(replayer.replay(10)).isOne();
        assertThat(state(jdbc, "e-1")).isEqualTo("QUARANTINED");
        assertThat(count(jdbc, "ledger")).isOne();
        assertThat(count(jdbc, "impression_event")).isZero();
    }

    @Test
    @DisplayName("다른 트랜잭션이 잠근 행은 건너뛴다")
    void skipsLockedRows() {
        for (int i = 0; i < 2; i++) {
            processor.process(event("e-" + i, "imp-" + i, IMPRESSION), at(i));
            servedAd(jdbc, "imp-" + i, DECIDED_AT, 10_000);
        }

        new TransactionTemplate(transactionManager).executeWithoutResult(status -> {
            jdbc.sql("SELECT event_id FROM event_identity WHERE event_id = 'e-0' FOR UPDATE")
                    .query(String.class).single();
            // 다른 스레드는 다른 연결을 쓰므로 위의 잠금과 경합한다
            try {
                assertThat(runTogether(1, i -> () -> replayer.replay(10))).containsExactly(1);
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        });

        assertThat(state(jdbc, "e-0")).isEqualTo("PENDING_MATCH");
        assertThat(state(jdbc, "e-1")).isEqualTo("CHARGED");
    }

    @Test
    @DisplayName("replay를 동시에 돌려도 한 행은 한 번만 처리한다")
    void replaysConcurrentlyWithoutDoubleProcessing() throws Exception {
        for (int i = 0; i < 20; i++) {
            processor.process(event("e-" + i, "imp-" + i, IMPRESSION), at(i));
            servedAd(jdbc, "imp-" + i, DECIDED_AT, 10_000);
        }

        List<Integer> results = runTogether(4, i -> () -> replayer.replay(100));

        assertThat(results.stream().mapToInt(Integer::intValue).sum()).isEqualTo(20);
        assertThat(count(jdbc, "ledger")).isEqualTo(20);
    }
}
