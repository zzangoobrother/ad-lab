package com.adlab.settlement;

import static org.assertj.core.api.Assertions.assertThat;

import com.adlab.tracking.application.LogPositions;
import com.adlab.tracking.application.LogPositions.PartitionRange;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;

/** 마감 테스트가 함께 쓰는 원장·수신 기록 도구와 검산. */
final class SettlementTestData {

    static final String SOURCE_LOG = "test-topic@id-1";

    /** 테스트가 정한 시각에 멈춰 있는 시계. */
    static final class SettableClock extends Clock {

        private volatile Instant now = Instant.parse("2027-02-01T00:00:00Z");

        void set(Instant instant) {
            now = instant;
        }

        @Override
        public Instant instant() {
            return now;
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            throw new UnsupportedOperationException();
        }
    }

    private SettlementTestData() {
    }

    /** 파티션 0부터 차례로 끝 offset을 정한다. 시작 offset은 0이다. */
    static LogPositions.Snapshot positions(long... ends) {
        PartitionRange[] ranges = new PartitionRange[ends.length];
        for (int i = 0; i < ends.length; i++) {
            ranges[i] = new PartitionRange(i, 0, ends[i]);
        }
        return new LogPositions.Snapshot(SOURCE_LOG, List.of(ranges));
    }

    static long charge(JdbcClient jdbc, LocalDate date, long amountMilliKrw) {
        return entry(jdbc, "CHARGE", date, amountMilliKrw, null);
    }

    static long adjustment(JdbcClient jdbc, LocalDate date, long amountMilliKrw) {
        return entry(jdbc, "ADJUSTMENT", date, amountMilliKrw, "adj-" + UUID.randomUUID());
    }

    private static long entry(JdbcClient jdbc, String type, LocalDate date, long amountMilliKrw,
            String adjustmentRef) {
        return jdbc.sql("""
                        INSERT INTO ledger (impression_id, entry_type, amount_milli_krw, currency, business_date,
                                            billing_policy, created_at, adjustment_ref)
                        VALUES (:impressionId, :type, :amount, 'KRW', :date, 'CPM_V1', now(), :ref)
                        RETURNING entry_id
                        """)
                .param("impressionId", "imp-" + UUID.randomUUID())
                .param("type", type)
                .param("amount", amountMilliKrw)
                .param("date", date)
                .param("ref", adjustmentRef)
                .query(Long.class)
                .single();
    }

    /** 파티션의 {@code [from, to)} 위치를 처리한 것으로 남긴다. */
    static void receipts(JdbcClient jdbc, int partition, long from, long to) {
        jdbc.sql("""
                        INSERT INTO event_receipt (source_log, partition_no, log_offset, disposition, received_at)
                        SELECT :sourceLog, :partition, o, 'CHARGED', now()
                        FROM generate_series(CAST(:from AS bigint), CAST(:to AS bigint) - 1) AS o
                        """)
                .param("sourceLog", SOURCE_LOG)
                .param("partition", partition)
                .param("from", from)
                .param("to", to)
                .update();
    }

    static void assertNothingStored(JdbcClient jdbc) {
        for (String table : List.of("billing_statement", "billing_statement_entry", "billing_statement_cutoff",
                "billing_statement_issue")) {
            assertThat(jdbc.sql("SELECT count(*) FROM " + table).query(Long.class).single()).as(table).isZero();
        }
    }

    /**
     * 마감 뒤의 검산.
     *
     * @param expected 정산 날짜마다 배정돼야 하는 {@code entry_id}. 테스트가 원장을 넣을 때 만든 정답이다
     */
    static void verify(JdbcClient jdbc, Map<LocalDate, Set<Long>> expected) {
        Map<LocalDate, Set<Long>> assigned = new HashMap<>();
        jdbc.sql("SELECT statement_date, entry_id FROM billing_statement_entry")
                .query((rs, rowNum) -> assigned
                        .computeIfAbsent(rs.getObject("statement_date", LocalDate.class), d -> new LinkedHashSet<>())
                        .add(rs.getLong("entry_id")))
                .list();
        Map<LocalDate, Set<Long>> nonEmpty = new HashMap<>(expected);
        nonEmpty.values().removeIf(Set::isEmpty);
        assertThat(assigned).isEqualTo(nonEmpty);

        // 정산의 구분별 건수·금액이 배정된 행을 다시 더한 값과 다르면 행이 나온다
        assertThat(jdbc.sql("""
                        SELECT s.business_date FROM billing_statement s
                        LEFT JOIN billing_statement_entry e ON e.statement_date = s.business_date
                        LEFT JOIN ledger l USING (entry_id)
                        GROUP BY s.business_date
                        HAVING s.charge_count <> count(*) FILTER (
                                   WHERE l.entry_type = 'CHARGE' AND l.business_date = s.business_date)
                            OR s.charge_milli_krw <> coalesce(sum(l.amount_milli_krw) FILTER (
                                   WHERE l.entry_type = 'CHARGE' AND l.business_date = s.business_date), 0)
                            OR s.late_count <> count(*) FILTER (
                                   WHERE l.entry_type = 'CHARGE' AND l.business_date < s.business_date)
                            OR s.late_milli_krw <> coalesce(sum(l.amount_milli_krw) FILTER (
                                   WHERE l.entry_type = 'CHARGE' AND l.business_date < s.business_date), 0)
                            OR s.adjustment_count <> count(*) FILTER (WHERE l.entry_type = 'ADJUSTMENT')
                            OR s.adjustment_milli_krw <> coalesce(sum(l.amount_milli_krw) FILTER (
                                   WHERE l.entry_type = 'ADJUSTMENT'), 0)
                        """)
                .query(LocalDate.class)
                .list()).as("다시 더한 값과 다른 정산").isEmpty();

        assertThat(jdbc.sql("""
                        SELECT (SELECT coalesce(sum(amount_milli_krw), 0) FROM ledger)
                             - (SELECT coalesce(sum(total_milli_krw), 0) FROM billing_statement)
                             - (SELECT coalesce(sum(l.amount_milli_krw), 0) FROM ledger l WHERE NOT EXISTS
                                   (SELECT 1 FROM billing_statement_entry e WHERE e.entry_id = l.entry_id))
                        """)
                .query(Long.class)
                .single()).as("원장 합계 - 정산 합계 - 미배정 합계").isZero();
    }
}
