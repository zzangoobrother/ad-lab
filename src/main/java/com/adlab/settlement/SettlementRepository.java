package com.adlab.settlement;

import java.sql.Array;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/** 일별 정산 표. 추가만 한다. */
@Repository
public class SettlementRepository {

    /** 파티션에서 세는 구간. {@code base}는 지난 기준 위치, {@code start}와 {@code end}는 지금 로그의 위치다. */
    record Range(int partition, long base, long start, long end) {
    }

    /** @param lost 처리 전에 지워진 수. @param waiting 아직 처리하지 않은 수 */
    record ReceiptCount(int partition, long lost, long waiting) {
    }

    record Cutoff(int partition, long nextOffset, long lostCount) {
    }

    /** 가장 최근 정산과 그 기준 위치. */
    record Latest(LocalDate date, String sourceLog, Map<Integer, Long> nextOffsets) {
    }

    /** 새로 배정한 원장 행의 구분별 합계. */
    record Assigned(Statement.Amount charges, Statement.Amount lateCharges, Statement.Amount adjustments) {
    }

    /**
     * 정산에 드러낼 미해결 수신 기록의 합계와 확인 토큰.
     *
     * @param reviewableCount 영향이 {@code NONE}이 아니라 확인이 필요한 수
     */
    record IssueSummary(long count, long reviewableCount, long estimatedMilliKrw, long unknownAmountCount,
            String reviewToken) {
    }

    /** 확정 전 날짜의 원장 합계. */
    record Pending(Statement.Amount charges, Statement.Amount adjustments, Statement.Amount unsettledEarlier) {
    }

    private final JdbcClient jdbc;
    private final JdbcTemplate template;

    SettlementRepository(JdbcClient jdbc, JdbcTemplate template) {
        this.jdbc = jdbc;
        this.template = template;
    }

    /** 이 트랜잭션이 쓰는 연결의 네트워크 시간 제한을 늘린다. 연결 풀이 반납할 때 되돌린다. */
    void extendNetworkTimeout(Duration timeout) {
        template.execute((ConnectionCallback<Void>) connection -> {
            connection.setNetworkTimeout(Runnable::run, Math.toIntExact(timeout.toMillis()));
            return null;
        });
    }

    // SET에는 바인드 변수를 쓸 수 없다. set_config()는 조회문이라 잠그기 전에 스냅샷이 굳으므로 쓰지 않는다
    void applyFinalizeSettings(Duration lockTimeout) {
        jdbc.sql("SET LOCAL lock_timeout = " + positiveMillis(lockTimeout)).update();
        jdbc.sql("SET LOCAL client_connection_check_interval = '1s'").update();
    }

    void applyStatementTimeout(Duration timeout) {
        jdbc.sql("SET LOCAL statement_timeout = " + positiveMillis(timeout)).update();
    }

    // 0은 제한 없음이다
    private static long positiveMillis(Duration duration) {
        return Math.max(1, duration.toMillis());
    }

    /** 마감을 한 번에 하나만 돌린다. 조회는 막지 않는다. */
    void lockStatements() {
        jdbc.sql("LOCK TABLE billing_statement IN SHARE ROW EXCLUSIVE MODE").update();
    }

    Optional<Statement> findStatement(LocalDate date) {
        return jdbc.sql("""
                        SELECT s.*, (SELECT coalesce(sum(c.lost_count), 0) FROM billing_statement_cutoff c
                                     WHERE c.business_date = s.business_date)::bigint AS lost_messages
                        FROM billing_statement s
                        WHERE s.business_date = :date
                        """)
                .param("date", date)
                .query((rs, rowNum) -> statement(rs))
                .optional();
    }

    private static Statement statement(ResultSet rs) throws SQLException {
        Array replaced = rs.getArray("replaced_source_logs");
        return new Statement(
                rs.getObject("business_date", LocalDate.class),
                new Statement.Amount(rs.getLong("charge_count"), rs.getLong("charge_milli_krw")),
                new Statement.Amount(rs.getLong("late_count"), rs.getLong("late_milli_krw")),
                new Statement.Amount(rs.getLong("adjustment_count"), rs.getLong("adjustment_milli_krw")),
                rs.getLong("total_milli_krw"),
                rs.getLong("total_krw"),
                rs.getLong("rounding_milli_krw"),
                new Statement.Unresolved(rs.getLong("unresolved_count"),
                        rs.getLong("unresolved_estimated_milli_krw"), rs.getLong("unresolved_unknown_count")),
                rs.getLong("lost_messages"),
                List.of((String[]) replaced.getArray()),
                rs.getString("review_note"),
                rs.getObject("finalized_at", OffsetDateTime.class).toInstant());
    }

    Optional<Latest> findLatest() {
        Optional<LatestRow> latest = jdbc.sql("""
                        SELECT business_date, source_log FROM billing_statement
                        ORDER BY business_date DESC LIMIT 1
                        """)
                .query((rs, rowNum) -> new LatestRow(rs.getObject("business_date", LocalDate.class),
                        rs.getString("source_log")))
                .optional();
        return latest.map(row -> new Latest(row.date(), row.sourceLog(), jdbc.sql("""
                        SELECT partition_no, next_offset FROM billing_statement_cutoff
                        WHERE business_date = :date AND source_log = :sourceLog
                        """)
                .param("date", row.date())
                .param("sourceLog", row.sourceLog())
                .query((rs, rowNum) -> Map.entry(rs.getInt("partition_no"), rs.getLong("next_offset")))
                .list()
                .stream()
                .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue))));
    }

    private record LatestRow(LocalDate date, String sourceLog) {
    }

    Optional<LocalDate> findEarliestBusinessDate() {
        return Optional.ofNullable(jdbc.sql("SELECT min(business_date) AS earliest FROM ledger")
                .query((rs, rowNum) -> new Earliest(rs.getObject("earliest", LocalDate.class)))
                .single()
                .date());
    }

    // 원장이 비면 null 한 행이 나온다
    private record Earliest(LocalDate date) {
    }

    /** 파티션마다 지워진 수와 아직 처리하지 않은 수를 수신 기록으로 센다. */
    List<ReceiptCount> countReceipts(String sourceLog, List<Range> ranges) {
        return jdbc.sql("""
                        SELECT p.partition_no,
                               greatest(p.log_start, p.base) - p.base
                                   - count(r.log_offset) FILTER (WHERE r.log_offset < greatest(p.log_start, p.base)) AS lost,
                               p.log_end - greatest(p.log_start, p.base)
                                   - count(r.log_offset) FILTER (WHERE r.log_offset >= greatest(p.log_start, p.base)) AS waiting
                        FROM unnest(CAST(:partitions AS integer[]), CAST(:bases AS bigint[]),
                                    CAST(:starts AS bigint[]), CAST(:ends AS bigint[])) AS p (partition_no, base, log_start, log_end)
                        LEFT JOIN event_receipt r ON r.source_log = :sourceLog AND r.partition_no = p.partition_no
                            AND r.log_offset >= p.base AND r.log_offset < p.log_end
                        GROUP BY p.partition_no, p.base, p.log_start, p.log_end
                        ORDER BY p.partition_no
                        """)
                .param("partitions", ranges.stream().map(Range::partition).toArray(Integer[]::new))
                .param("bases", ranges.stream().map(Range::base).toArray(Long[]::new))
                .param("starts", ranges.stream().map(Range::start).toArray(Long[]::new))
                .param("ends", ranges.stream().map(Range::end).toArray(Long[]::new))
                .param("sourceLog", sourceLog)
                .query((rs, rowNum) -> new ReceiptCount(rs.getInt("partition_no"), rs.getLong("lost"),
                        rs.getLong("waiting")))
                .list();
    }

    /**
     * 자기가 채우는 표를 함께 조회하는 INSERT는 중첩 반복을 쓰지 않게 한다. 표가 비었다는 통계가 있으면 행마다
     * 그 표를 훑는 계획이 나오는데, 같은 SQL이 표를 채우므로 시간이 건수의 제곱으로 는다.
     */
    private <T> T withoutNestedLoop(Supplier<T> insert) {
        jdbc.sql("SET LOCAL enable_nestloop = off").update();
        T result = insert.get();
        jdbc.sql("SET LOCAL enable_nestloop = DEFAULT").update();
        return result;
    }

    /** 업무일이 {@code date} 이하인 미배정 원장 행을 모두 배정하고 배정한 행으로 합계를 낸다. */
    Assigned assign(LocalDate date) {
        return withoutNestedLoop(() -> jdbc.sql("""
                        WITH assigned AS (
                            INSERT INTO billing_statement_entry (entry_id, statement_date)
                            SELECT l.entry_id, :date FROM ledger l
                            WHERE l.business_date <= :date
                              AND NOT EXISTS (SELECT 1 FROM billing_statement_entry e WHERE e.entry_id = l.entry_id)
                            RETURNING entry_id)
                        SELECT count(*) FILTER (WHERE l.entry_type = 'CHARGE' AND l.business_date = :date) AS charge_count,
                               coalesce(sum(l.amount_milli_krw) FILTER (WHERE l.entry_type = 'CHARGE' AND l.business_date = :date), 0)::bigint AS charge_milli_krw,
                               count(*) FILTER (WHERE l.entry_type = 'CHARGE' AND l.business_date < :date) AS late_count,
                               coalesce(sum(l.amount_milli_krw) FILTER (WHERE l.entry_type = 'CHARGE' AND l.business_date < :date), 0)::bigint AS late_milli_krw,
                               count(*) FILTER (WHERE l.entry_type = 'ADJUSTMENT') AS adjustment_count,
                               coalesce(sum(l.amount_milli_krw) FILTER (WHERE l.entry_type = 'ADJUSTMENT'), 0)::bigint AS adjustment_milli_krw
                        FROM assigned JOIN ledger l USING (entry_id)
                        """)
                .param("date", date)
                .query((rs, rowNum) -> new Assigned(
                        new Statement.Amount(rs.getLong("charge_count"), rs.getLong("charge_milli_krw")),
                        new Statement.Amount(rs.getLong("late_count"), rs.getLong("late_milli_krw")),
                        new Statement.Amount(rs.getLong("adjustment_count"), rs.getLong("adjustment_milli_krw"))))
                .single());
    }

    /** 배정되지 않은 행만 더한다. 그날의 과금·정정과, 그보다 앞선 업무일의 행이다. */
    Pending sumPending(LocalDate date) {
        return jdbc.sql("""
                        SELECT count(*) FILTER (WHERE l.business_date = :date AND l.entry_type = 'CHARGE') AS charge_count,
                               coalesce(sum(l.amount_milli_krw) FILTER (WHERE l.business_date = :date AND l.entry_type = 'CHARGE'), 0)::bigint AS charge_milli_krw,
                               count(*) FILTER (WHERE l.business_date = :date AND l.entry_type = 'ADJUSTMENT') AS adjustment_count,
                               coalesce(sum(l.amount_milli_krw) FILTER (WHERE l.business_date = :date AND l.entry_type = 'ADJUSTMENT'), 0)::bigint AS adjustment_milli_krw,
                               count(*) FILTER (WHERE l.business_date < :date) AS earlier_count,
                               coalesce(sum(l.amount_milli_krw) FILTER (WHERE l.business_date < :date), 0)::bigint AS earlier_milli_krw
                        FROM ledger l
                        WHERE l.business_date <= :date
                          AND NOT EXISTS (SELECT 1 FROM billing_statement_entry e WHERE e.entry_id = l.entry_id)
                        """)
                .param("date", date)
                .query((rs, rowNum) -> new Pending(
                        new Statement.Amount(rs.getLong("charge_count"), rs.getLong("charge_milli_krw")),
                        new Statement.Amount(rs.getLong("adjustment_count"), rs.getLong("adjustment_milli_krw")),
                        new Statement.Amount(rs.getLong("earlier_count"), rs.getLong("earlier_milli_krw"))))
                .single();
    }

    /** {@code lostMessages}는 기준 위치 표의 합이라 여기서 저장하지 않는다. */
    void insertStatement(String sourceLog, Statement statement) {
        jdbc.sql("""
                        INSERT INTO billing_statement (business_date, source_log, replaced_source_logs,
                            charge_count, charge_milli_krw, late_count, late_milli_krw,
                            adjustment_count, adjustment_milli_krw, total_milli_krw, total_krw, rounding_milli_krw,
                            unresolved_count, unresolved_estimated_milli_krw, unresolved_unknown_count,
                            review_note, finalized_at)
                        VALUES (:date, :sourceLog, CAST(:replaced AS text[]),
                            :chargeCount, :chargeMilli, :lateCount, :lateMilli,
                            :adjustmentCount, :adjustmentMilli, :totalMilli, :totalKrw, :rounding,
                            :unresolvedCount, :unresolvedMilli, :unresolvedUnknown,
                            :reviewNote, :finalizedAt)
                        """)
                .param("date", statement.businessDate())
                .param("sourceLog", sourceLog)
                .param("replaced", statement.replacedSourceLogs().toArray(String[]::new))
                .param("chargeCount", statement.charges().count())
                .param("chargeMilli", statement.charges().milliKrw())
                .param("lateCount", statement.lateCharges().count())
                .param("lateMilli", statement.lateCharges().milliKrw())
                .param("adjustmentCount", statement.adjustments().count())
                .param("adjustmentMilli", statement.adjustments().milliKrw())
                .param("totalMilli", statement.totalMilliKrw())
                .param("totalKrw", statement.totalKrw())
                .param("rounding", statement.roundingMilliKrw())
                .param("unresolvedCount", statement.unresolved().count())
                .param("unresolvedMilli", statement.unresolved().estimatedMilliKrw())
                .param("unresolvedUnknown", statement.unresolved().unknownAmountCount())
                .param("reviewNote", statement.reviewNote())
                .param("finalizedAt", utc(statement.finalizedAt()))
                .update();
    }

    void insertCutoffs(LocalDate date, String sourceLog, List<Cutoff> cutoffs) {
        jdbc.sql("""
                        INSERT INTO billing_statement_cutoff (business_date, source_log, partition_no, next_offset,
                                                              lost_count)
                        SELECT :date, :sourceLog, c.partition_no, c.next_offset, c.lost_count
                        FROM unnest(CAST(:partitions AS integer[]), CAST(:offsets AS bigint[]),
                                    CAST(:lost AS bigint[])) AS c (partition_no, next_offset, lost_count)
                        """)
                .param("date", date)
                .param("sourceLog", sourceLog)
                .param("partitions", cutoffs.stream().map(Cutoff::partition).toArray(Integer[]::new))
                .param("offsets", cutoffs.stream().map(Cutoff::nextOffset).toArray(Long[]::new))
                .param("lost", cutoffs.stream().map(Cutoff::lostCount).toArray(Long[]::new))
                .update();
    }

    /**
     * 수신 기록에 남은 다른 토픽. 비교할 정산이 없는 첫 마감에서만 쓴다.
     * 표를 다 읽지 않도록 기본 키의 첫 열을 값마다 건너뛰며 읽는다.
     */
    List<String> findOtherSourceLogs(String sourceLog) {
        return jdbc.sql("""
                        WITH RECURSIVE logs (source_log) AS (
                            SELECT min(source_log) FROM event_receipt
                            UNION ALL
                            SELECT (SELECT min(r.source_log) FROM event_receipt r WHERE r.source_log > l.source_log)
                            FROM logs l WHERE l.source_log IS NOT NULL)
                        SELECT source_log FROM logs
                        WHERE source_log IS NOT NULL AND source_log <> :sourceLog AND source_log <> 'sync'
                        ORDER BY source_log
                        """)
                .param("sourceLog", sourceLog)
                .query(String.class)
                .list();
    }

    /**
     * 토큰은 사람이 본 것을 모두 담는다. 값이 구분자와 섞이지 않고 NULL과 빈 문자열이 갈리게 JSON 배열로 잇는다.
     * 행은 수가 많을 수 있어 행마다 해시한 값을 DB에서 잇는다.
     *
     * @param lost 지워진 메시지가 있는 파티션
     */
    IssueSummary summarizeIssues(LocalDate date, String sourceLog, List<String> replacedSourceLogs,
            List<ReviewDetails.LostMessages> lost) {
        return jdbc.sql("""
                        WITH target AS MATERIALIZED (
                            SELECT * FROM billing_unresolved_receipt WHERE issue_date <= :date),
                        summary AS (
                            SELECT count(*) AS total,
                                   count(*) FILTER (WHERE impact <> 'NONE') AS reviewable,
                                   count(*) FILTER (WHERE impact = 'UNKNOWN_AMOUNT') AS unknown,
                                   coalesce(string_agg(encode(sha256(convert_to(jsonb_build_array(source_log,
                                           partition_no, log_offset, state, reason, impact, snapshot_milli_krw)::text,
                                       'UTF8')), 'hex'), '' ORDER BY source_log, partition_no, log_offset), '')
                                       AS rows_hash
                            FROM target),
                        estimated AS (
                            SELECT coalesce(sum(amount), 0)::bigint AS milli_krw
                            FROM (SELECT max(snapshot_milli_krw) AS amount FROM target
                                  WHERE impact = 'ESTIMATED' GROUP BY impression_id) AS per_impression)
                        SELECT s.total, s.reviewable, s.unknown, e.milli_krw,
                               encode(sha256(convert_to(jsonb_build_array(CAST(:date AS date),
                                   CAST(:sourceLog AS text), CAST(:replaced AS text[]),
                                   CAST(:partitions AS integer[]), CAST(:lost AS bigint[]), s.rows_hash)::text,
                                   'UTF8')), 'hex') AS token
                        FROM summary s CROSS JOIN estimated e
                        """)
                .param("date", date)
                .param("sourceLog", sourceLog)
                .param("replaced", replacedSourceLogs.toArray(String[]::new))
                .param("partitions", lost.stream().map(ReviewDetails.LostMessages::partition).toArray(Integer[]::new))
                .param("lost", lost.stream().map(ReviewDetails.LostMessages::count).toArray(Long[]::new))
                .query((rs, rowNum) -> new IssueSummary(rs.getLong("total"), rs.getLong("reviewable"),
                        rs.getLong("milli_krw"), rs.getLong("unknown"), rs.getString("token")))
                .single();
    }

    List<ReviewDetails.IssueCount> countIssues(LocalDate date) {
        return jdbc.sql("""
                        SELECT state, reason, impact, count(*) AS total FROM billing_unresolved_receipt
                        WHERE issue_date <= :date
                        GROUP BY state, reason, impact
                        ORDER BY state, reason, impact
                        """)
                .param("date", date)
                .query((rs, rowNum) -> new ReviewDetails.IssueCount(rs.getString("state"), rs.getString("reason"),
                        rs.getString("impact"), rs.getLong("total")))
                .list();
    }

    /** {@link #summarizeIssues}와 같은 스냅샷, 같은 조건의 행을 남긴다. */
    void insertIssues(LocalDate date) {
        withoutNestedLoop(() -> jdbc.sql("""
                        INSERT INTO billing_statement_issue (source_log, partition_no, log_offset, state,
                                                             statement_date, reason, impact, estimated_milli_krw)
                        SELECT source_log, partition_no, log_offset, state, :date, reason, impact,
                               CASE WHEN impact = 'ESTIMATED' THEN snapshot_milli_krw END
                        FROM billing_unresolved_receipt
                        WHERE issue_date <= :date
                        """)
                .param("date", date)
                .update());
    }

    private static OffsetDateTime utc(Instant instant) {
        return instant.atOffset(ZoneOffset.UTC);
    }
}
