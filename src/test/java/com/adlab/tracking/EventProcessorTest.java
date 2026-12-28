package com.adlab.tracking;

import static com.adlab.tracking.TrackingTestData.DECIDED_AT;
import static com.adlab.tracking.TrackingTestData.at;
import static com.adlab.tracking.TrackingTestData.count;
import static com.adlab.tracking.TrackingTestData.event;
import static com.adlab.tracking.TrackingTestData.servedAd;
import static com.adlab.tracking.TrackingTestData.state;
import static com.adlab.tracking.domain.AdEventType.COMPLETE;
import static com.adlab.tracking.domain.AdEventType.IMPRESSION;
import static com.adlab.tracking.domain.AdEventType.START;
import static com.adlab.tracking.domain.Disposition.BUSINESS_DUPLICATE;
import static com.adlab.tracking.domain.Disposition.CHARGED;
import static com.adlab.tracking.domain.Disposition.DUPLICATE;
import static com.adlab.tracking.domain.Disposition.METRIC_ONLY;
import static com.adlab.tracking.domain.Disposition.PENDING_MATCH;
import static com.adlab.tracking.domain.Disposition.QUARANTINED;
import static com.adlab.tracking.domain.Disposition.REPLAYED;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.adlab.support.Fixtures;
import com.adlab.support.IntegrationTest;
import com.adlab.tracking.application.EventIntake;
import com.adlab.tracking.application.EventProcessor;
import com.adlab.tracking.application.IntakeUnavailableException;
import com.adlab.tracking.domain.AcceptedEvent;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.TestPropertySource;

@IntegrationTest
@TestPropertySource(properties = "adlab.intake=sync")
class EventProcessorTest {

    private static final Duration MICRO = Duration.ofNanos(1_000);

    @Autowired
    EventProcessor processor;

    @Autowired
    EventIntake intake;

    @Autowired
    JdbcClient jdbc;

    @Autowired
    Fixtures fixtures;

    @Test
    @DisplayName("IMPRESSION은 과금하고 CPM 10,000원이면 10,000 milli-KRW다")
    void chargesImpression() {
        servedAd(jdbc, "imp-1", DECIDED_AT, 10_000);

        assertThat(processor.process(event("e-1", "imp-1", IMPRESSION), at(0))).isEqualTo(CHARGED);

        assertThat(jdbc.sql("SELECT amount_milli_krw FROM ledger WHERE impression_id = 'imp-1'")
                .query(Long.class).single()).isEqualTo(10_000);
        assertThat(state(jdbc, "e-1")).isEqualTo("CHARGED");
        assertThat(count(jdbc, "impression_event")).isOne();
        assertThat(count(jdbc, "event_receipt")).isOne();
    }

    @Test
    @DisplayName("같은 위치를 다시 처리하면 아무것도 바꾸지 않고 REPLAYED다")
    void replaysSamePosition() {
        servedAd(jdbc, "imp-1", DECIDED_AT, 10_000);
        processor.process(event("e-1", "imp-1", IMPRESSION), at(0));

        assertThat(processor.process(event("e-1", "imp-1", IMPRESSION), at(0))).isEqualTo(REPLAYED);
        assertThat(processor.process(event("e-2", "imp-1", START), at(0))).isEqualTo(REPLAYED);

        assertThat(count(jdbc, "event_receipt")).isOne();
        assertThat(count(jdbc, "event_identity")).isOne();
        assertThat(count(jdbc, "impression_event")).isOne();
        assertThat(count(jdbc, "ledger")).isOne();
    }

    @Test
    @DisplayName("같은 ID와 같은 내용은 받은 시각이 달라도 DUPLICATE다")
    void detectsTransferDuplicate() {
        servedAd(jdbc, "imp-1", DECIDED_AT, 10_000);
        processor.process(event("e-1", "imp-1", IMPRESSION), at(0));

        AcceptedEvent retried = event("e-1", "imp-1", IMPRESSION,
                DECIDED_AT.plusSeconds(3), DECIDED_AT.plusSeconds(60));

        assertThat(processor.process(retried, at(1))).isEqualTo(DUPLICATE);
        assertThat(count(jdbc, "event_receipt")).isEqualTo(2);
        assertThat(count(jdbc, "ledger")).isOne();
    }

    @Test
    @DisplayName("같은 ID의 다른 내용은 새 수신만 격리하고 기존 기록과 원장은 그대로다")
    void quarantinesConflictingPayload() {
        servedAd(jdbc, "imp-1", DECIDED_AT, 10_000);
        processor.process(event("e-1", "imp-1", IMPRESSION), at(0));
        AcceptedEvent conflicting = event("e-1", "imp-1", COMPLETE);

        assertThat(processor.process(conflicting, at(1))).isEqualTo(QUARANTINED);

        assertThat(state(jdbc, "e-1")).isEqualTo("CHARGED");
        assertThat(jdbc.sql("SELECT type FROM event_identity").query(String.class).single()).isEqualTo("IMPRESSION");
        byte[] raw = jdbc.sql("SELECT raw_payload FROM event_receipt WHERE log_offset = 1")
                .query((rs, row) -> rs.getBytes(1)).single();
        assertThat(new String(raw, UTF_8)).isEqualTo(conflicting.canonicalPayload()).contains("COMPLETE", "imp-1");
        assertThat(count(jdbc, "impression_event")).isOne();
        assertThat(count(jdbc, "ledger")).isOne();
    }

    @Test
    @DisplayName("다른 ID의 같은 노출은 BUSINESS_DUPLICATE이고 원장은 1건이다")
    void detectsBusinessDuplicate() {
        servedAd(jdbc, "imp-1", DECIDED_AT, 10_000);
        processor.process(event("e-1", "imp-1", IMPRESSION), at(0));

        assertThat(processor.process(event("e-2", "imp-1", IMPRESSION), at(1))).isEqualTo(BUSINESS_DUPLICATE);
        assertThat(count(jdbc, "ledger")).isOne();
    }

    @Test
    @DisplayName("COMPLETE만 오면 METRIC_ONLY이고 원장은 없으며, 두 번째 COMPLETE는 BUSINESS_DUPLICATE다")
    void recordsMetricOnly() {
        servedAd(jdbc, "imp-1", DECIDED_AT, 10_000);

        assertThat(processor.process(event("e-1", "imp-1", COMPLETE), at(0))).isEqualTo(METRIC_ONLY);
        assertThat(processor.process(event("e-2", "imp-1", COMPLETE), at(1))).isEqualTo(BUSINESS_DUPLICATE);
        assertThat(count(jdbc, "impression_event")).isOne();
        assertThat(count(jdbc, "ledger")).isZero();
    }

    @Test
    @DisplayName("business_date는 받은 날이 아니라 발생 시각의 Asia/Seoul 날짜다")
    void usesSeoulDateOfOccurrence() {
        Instant occurredAt = Instant.parse("2027-01-05T14:59:59Z");
        servedAd(jdbc, "imp-1", occurredAt.minusSeconds(30), 10_000);

        processor.process(event("e-1", "imp-1", IMPRESSION, occurredAt, occurredAt.plusSeconds(10)), at(0));

        assertThat(jdbc.sql("SELECT business_date FROM ledger").query(LocalDate.class).single())
                .isEqualTo(LocalDate.of(2027, 1, 5));
    }

    @Test
    @DisplayName("결정 뒤에 캠페인 단가를 바꿔도 금액은 스냅샷 단가다")
    void usesSnapshotPrice() {
        fixtures.campaign("cmp-1", 1, 10_000);
        servedAd(jdbc, "imp-1", DECIDED_AT, 10_000);
        jdbc.sql("INSERT INTO campaign_policy VALUES ('cmp-1', 2, 20000, '{}', '{}')").update();
        jdbc.sql("UPDATE campaign SET version = 2").update();

        processor.process(event("e-1", "imp-1", IMPRESSION), at(0));

        assertThat(jdbc.sql("SELECT amount_milli_krw FROM ledger").query(Long.class).single()).isEqualTo(10_000);
    }

    @Test
    @DisplayName("받은 시각보다 5초를 넘는 미래의 발생 시각은 격리하고 정확히 5초는 과금한다")
    void quarantinesFutureOccurrence() {
        servedAd(jdbc, "imp-1", DECIDED_AT, 10_000);
        Instant received = DECIDED_AT.plusSeconds(1);

        assertThat(processor.process(
                event("e-1", "imp-1", IMPRESSION, received.plus(Duration.ofMinutes(10)), received), at(0)))
                .isEqualTo(QUARANTINED);
        assertThat(processor.process(
                event("e-2", "imp-1", IMPRESSION, received.plusSeconds(5).plus(MICRO), received), at(1)))
                .isEqualTo(QUARANTINED);
        assertThat(count(jdbc, "ledger")).isZero();
        assertThat(count(jdbc, "impression_event")).isZero();

        assertThat(processor.process(
                event("e-3", "imp-1", IMPRESSION, received.plusSeconds(5), received), at(2)))
                .isEqualTo(CHARGED);
    }

    @Test
    @DisplayName("발생 시각이 결정 5초 전보다 이르거나 play_until 5초 뒤보다 늦으면 격리한다")
    void quarantinesOutsidePlayWindow() {
        servedAd(jdbc, "imp-1", DECIDED_AT, 10_000);
        servedAd(jdbc, "imp-2", DECIDED_AT, 10_000);
        Instant earliest = DECIDED_AT.minusSeconds(5);
        Instant latest = DECIDED_AT.plus(Duration.ofMinutes(15)).plusSeconds(5);
        Instant received = DECIDED_AT.plus(Duration.ofHours(1));

        assertThat(processor.process(event("e-1", "imp-1", IMPRESSION, earliest.minus(MICRO), received), at(0)))
                .isEqualTo(QUARANTINED);
        assertThat(processor.process(event("e-2", "imp-1", IMPRESSION, latest.plus(MICRO), received), at(1)))
                .isEqualTo(QUARANTINED);
        assertThat(processor.process(event("e-3", "imp-1", IMPRESSION, earliest, received), at(2)))
                .isEqualTo(CHARGED);
        assertThat(processor.process(event("e-4", "imp-2", IMPRESSION, latest, received), at(3)))
                .isEqualTo(CHARGED);
    }

    @Test
    @DisplayName("결정이 없으면 PENDING_MATCH이고, 같은 내용이 다시 오면 상태를 둔 채 DUPLICATE다")
    void keepsPendingOnDuplicate() {
        assertThat(processor.process(event("e-1", "imp-x", IMPRESSION), at(0))).isEqualTo(PENDING_MATCH);
        assertThat(processor.process(event("e-1", "imp-x", IMPRESSION), at(1))).isEqualTo(DUPLICATE);

        assertThat(state(jdbc, "e-1")).isEqualTo("PENDING_MATCH");
        assertThat(count(jdbc, "impression_event")).isZero();
        assertThat(count(jdbc, "ledger")).isZero();
    }

    @Test
    @DisplayName("결정이 없어도 미래의 발생 시각은 격리한다")
    void quarantinesFutureWithoutDecision() {
        Instant received = DECIDED_AT;

        assertThat(processor.process(
                event("e-1", "imp-x", IMPRESSION, received.plusSeconds(6), received), at(0)))
                .isEqualTo(QUARANTINED);
        assertThat(state(jdbc, "e-1")).isEqualTo("QUARANTINED");
    }

    @Test
    @DisplayName("원장에 이미 CHARGE가 있으면 BUSINESS_DUPLICATE다")
    void treatsExistingChargeAsBusinessDuplicate() {
        servedAd(jdbc, "imp-1", DECIDED_AT, 10_000);
        jdbc.sql("""
                        INSERT INTO ledger (impression_id, entry_type, amount_milli_krw, currency, business_date,
                                            billing_policy, created_at)
                        VALUES ('imp-1', 'CHARGE', 10000, 'KRW', DATE '2027-01-05', 'CPM_V1', now())
                        """)
                .update();

        assertThat(processor.process(event("e-1", "imp-1", IMPRESSION), at(0))).isEqualTo(BUSINESS_DUPLICATE);
        assertThat(count(jdbc, "ledger")).isOne();
    }

    @Test
    @DisplayName("과금 정책이 CPM_V1이 아닌 IMPRESSION은 격리하고 과금하지 않는다")
    void quarantinesUnsupportedBillingPolicy() {
        servedAd(jdbc, "imp-1", DECIDED_AT, 10_000, "CPM_V2");

        assertThat(processor.process(event("e-1", "imp-1", IMPRESSION), at(0))).isEqualTo(QUARANTINED);
        assertThat(reason("e-1")).isEqualTo("UNSUPPORTED_BILLING_POLICY");
        assertThat(count(jdbc, "ledger")).isZero();
        assertThat(count(jdbc, "impression_event")).isZero();

        // 과금하지 않는 이벤트는 정책과 상관없이 지표로 남긴다
        assertThat(processor.process(event("e-2", "imp-1", START), at(1))).isEqualTo(METRIC_ONLY);
    }

    @Test
    @DisplayName("이미 있는 CHARGE의 금액이 다르면 격리하고 원장은 그대로 둔다")
    void quarantinesChargeAmountMismatch() {
        servedAd(jdbc, "imp-1", DECIDED_AT, 10_000);
        existingCharge(9_999, "CPM_V1", LocalDate.of(2027, 1, 5));

        assertThat(processor.process(event("e-1", "imp-1", IMPRESSION), at(0))).isEqualTo(QUARANTINED);

        assertThat(reason("e-1")).isEqualTo("CHARGE_MISMATCH");
        assertThat(jdbc.sql("SELECT amount_milli_krw FROM ledger").query(Long.class).single()).isEqualTo(9_999);
        assertThat(count(jdbc, "impression_event")).isZero();
        assertThat(count(jdbc, "event_receipt")).isOne();
    }

    @Test
    @DisplayName("이미 있는 CHARGE의 과금 정책이 다르면 격리한다")
    void quarantinesChargePolicyMismatch() {
        servedAd(jdbc, "imp-1", DECIDED_AT, 10_000);
        existingCharge(10_000, "CPM_V0", LocalDate.of(2027, 1, 5));

        assertThat(processor.process(event("e-1", "imp-1", IMPRESSION), at(0))).isEqualTo(QUARANTINED);
        assertThat(reason("e-1")).isEqualTo("CHARGE_MISMATCH");
        assertThat(count(jdbc, "impression_event")).isZero();
    }

    @Test
    @DisplayName("business_date만 다른 CHARGE는 먼저 과금한 것을 따르는 BUSINESS_DUPLICATE다")
    void ignoresBusinessDateDifference() {
        servedAd(jdbc, "imp-1", DECIDED_AT, 10_000);
        existingCharge(10_000, "CPM_V1", LocalDate.of(2027, 1, 4));

        assertThat(processor.process(event("e-1", "imp-1", IMPRESSION), at(0))).isEqualTo(BUSINESS_DUPLICATE);
        assertThat(jdbc.sql("SELECT business_date FROM ledger").query(LocalDate.class).single())
                .isEqualTo(LocalDate.of(2027, 1, 4));
    }

    private void existingCharge(long amount, String billingPolicy, LocalDate businessDate) {
        jdbc.sql("""
                        INSERT INTO ledger (impression_id, entry_type, amount_milli_krw, currency, business_date,
                                            billing_policy, created_at)
                        VALUES ('imp-1', 'CHARGE', :amount, 'KRW', :businessDate, :billingPolicy, now())
                        """)
                .param("amount", amount)
                .param("businessDate", businessDate)
                .param("billingPolicy", billingPolicy)
                .update();
    }

    private String reason(String eventId) {
        return jdbc.sql("SELECT reason FROM event_identity WHERE event_id = :eventId")
                .param("eventId", eventId)
                .query(String.class)
                .single();
    }

    @Test
    @DisplayName("원장 삽입이 실패하면 예외가 올라오고 receipt와 identity도 남지 않는다")
    void rollsBackWhenLedgerInsertFails() {
        servedAd(jdbc, "imp-1", DECIDED_AT, 10_000);

        withBrokenLedger(() -> assertThatThrownBy(() -> processor.process(event("e-1", "imp-1", IMPRESSION), at(0)))
                .isInstanceOf(DataIntegrityViolationException.class));

        assertThat(count(jdbc, "event_receipt")).isZero();
        assertThat(count(jdbc, "event_identity")).isZero();
        assertThat(count(jdbc, "impression_event")).isZero();
    }

    @Test
    @DisplayName("파싱할 수 없는 메시지는 원문 그대로 위치마다 한 번만 격리한다")
    void quarantinesRawMessage() {
        byte[] raw = {'{', 0, (byte) 0xff};

        processor.quarantineRaw(raw, "bad\u0000json", at(0));
        processor.quarantineRaw(raw, "again", at(0));
        processor.quarantineRaw(null, "null value", at(1));

        assertThat(count(jdbc, "event_receipt")).isEqualTo(2);
        assertThat(jdbc.sql("SELECT raw_payload FROM event_receipt WHERE log_offset = 0")
                .query((rs, row) -> rs.getBytes(1)).single()).isEqualTo(raw);
        assertThat(jdbc.sql("SELECT count(*) FROM event_receipt WHERE disposition = 'QUARANTINED'")
                .query(Long.class).single()).isEqualTo(2);
    }

    @Test
    @DisplayName("payloadHash는 받은 시각과 마이크로초 아래 자리를 빼고 계산한다")
    void hashesImmutableContentOnly() {
        Instant occurred = DECIDED_AT.plusNanos(1_000);
        AcceptedEvent first = event("e-1", "imp-1", IMPRESSION, occurred, DECIDED_AT);
        AcceptedEvent retried = event("e-1", "imp-1", IMPRESSION, occurred.plusNanos(999), DECIDED_AT.plusSeconds(9));

        assertThat(retried.payloadHash()).isEqualTo(first.payloadHash()).hasSize(64);
        assertThat(retried.occurredAt()).isEqualTo(occurred);
        assertThat(event("e-1", "imp-2", IMPRESSION, occurred, DECIDED_AT).payloadHash())
                .isNotEqualTo(first.payloadHash());
        assertThat(event("e-1", "imp-1", START, occurred, DECIDED_AT).payloadHash())
                .isNotEqualTo(first.payloadHash());
        assertThat(event("e-1", "imp-1", IMPRESSION, occurred.plus(MICRO), DECIDED_AT).payloadHash())
                .isNotEqualTo(first.payloadHash());
    }

    @Test
    @DisplayName("sync 수락은 sync 위치로 저장하고 처리까지 마친 뒤 반환한다")
    void acceptsSynchronously() {
        servedAd(jdbc, "imp-1", DECIDED_AT, 10_000);

        intake.accept(event("e-1", "imp-1", IMPRESSION));
        intake.accept(event("e-1", "imp-1", IMPRESSION));

        assertThat(jdbc.sql("SELECT count(*) FROM event_receipt WHERE source_log = 'sync' AND partition_no = 0")
                .query(Long.class).single()).isEqualTo(2);
        assertThat(count(jdbc, "ledger")).isOne();
    }

    @Test
    @DisplayName("sync 수락 중 DB 오류는 IntakeUnavailableException이다")
    void reportsUnavailableOnDatabaseError() {
        servedAd(jdbc, "imp-1", DECIDED_AT, 10_000);

        withBrokenLedger(() -> assertThatThrownBy(() -> intake.accept(event("e-1", "imp-1", IMPRESSION)))
                .isInstanceOf(IntakeUnavailableException.class));
    }

    // 부분 유니크가 아닌 제약 위반을 만든다. 다른 테스트에 남지 않게 반드시 지운다.
    private void withBrokenLedger(Runnable assertion) {
        jdbc.sql("ALTER TABLE ledger ADD CONSTRAINT ck_test_broken CHECK (amount_milli_krw < 0)").update();
        try {
            assertion.run();
        } finally {
            jdbc.sql("ALTER TABLE ledger DROP CONSTRAINT ck_test_broken").update();
        }
    }
}
