package com.adlab.settlement;

import static com.adlab.settlement.SettlementTestData.SOURCE_LOG;
import static com.adlab.settlement.SettlementTestData.assertNothingStored;
import static com.adlab.settlement.SettlementTestData.charge;
import static com.adlab.settlement.SettlementTestData.receipts;
import static com.adlab.settlement.SettlementTestData.verify;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowableOfType;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.when;

import com.adlab.settlement.ReviewDetails.IssueCount;
import com.adlab.settlement.ReviewDetails.LostMessages;
import com.adlab.settlement.SettlementHeldException.Code;
import com.adlab.support.IntegrationTest;
import com.adlab.tracking.TrackingTestData;
import com.adlab.tracking.application.EventProcessor;
import com.adlab.tracking.application.LogPositions;
import com.adlab.tracking.application.LogPositions.PartitionRange;
import com.adlab.tracking.application.PendingReplayer;
import com.adlab.tracking.domain.AcceptedEvent;
import com.adlab.tracking.domain.AdEventType;
import com.adlab.tracking.domain.ReceiptPosition;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.convention.TestBean;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

@IntegrationTest
@TestPropertySource(properties = "adlab.settlement.catch-up-timeout=2s")
class SettlementReviewTest {

    private static final LocalDate D = LocalDate.parse("2027-01-05");
    /** D의 12:00 KST. */
    private static final Instant NOON = Instant.parse("2027-01-05T03:00:00Z");
    private static final Instant AFTER_CLOSABLE = Instant.parse("2027-02-01T00:00:00Z");

    @TestBean
    Clock clock;

    static Clock clock() {
        return new SettlementTestData.SettableClock();
    }

    @MockitoBean
    LogPositions logPositions;

    @MockitoSpyBean
    SettlementRepository repository;

    @Autowired
    DailySettlement settlement;

    @Autowired
    EventProcessor processor;

    @Autowired
    PendingReplayer replayer;

    @Autowired
    JdbcClient jdbc;

    /** 다음에 쓸 offset. 기준 위치의 끝이 된다. */
    private long nextOffset;

    @BeforeEach
    void setUp() {
        ((SettlementTestData.SettableClock) clock).set(AFTER_CLOSABLE);
        nextOffset = 0;
        when(logPositions.read()).thenAnswer(invocation -> SettlementTestData.positions(nextOffset));
    }

    @Test
    @DisplayName("미해결 이벤트를 종류별 건수, 영향, 예상 금액으로 알려 주고 아무것도 저장하지 않는다")
    void summarizesIssues() {
        servedAd("imp-future", 1_000);
        servedAd("imp-window", 2_000);
        servedAd("imp-metric", 4_000);
        servedAd("imp-conflict", 8_000);
        impression("e-unmatched", "imp-none", NOON);
        process("e-future", "imp-future", AdEventType.IMPRESSION, NOON.plusSeconds(60), NOON);
        impression("e-window", "imp-window", NOON.plus(Duration.ofHours(1)));
        raw("BROKEN_JSON");
        process("e-start", "imp-conflict", AdEventType.START, NOON, NOON.plusSeconds(1));
        process("e-start", "imp-conflict", AdEventType.IMPRESSION, NOON, NOON.plusSeconds(1));
        process("e-metric", "imp-metric", AdEventType.START, NOON.plus(Duration.ofHours(1)),
                NOON.plus(Duration.ofHours(1)));

        SettlementHeldException held = held(D, null);

        assertThat(held.code()).isEqualTo(Code.REVIEW_REQUIRED);
        assertThat(held.retryable()).isFalse();
        ReviewDetails details = (ReviewDetails) held.details();
        assertThat(details.reviewToken()).matches("[0-9a-f]{64}");
        assertThat(details.issues()).containsExactlyInAnyOrder(
                new IssueCount("PENDING_MATCH", null, "UNKNOWN_AMOUNT", 1),
                new IssueCount("QUARANTINED", "FUTURE_OCCURRED_AT", "ESTIMATED", 1),
                new IssueCount("QUARANTINED", "OUTSIDE_PLAY_WINDOW", "ESTIMATED", 1),
                new IssueCount("QUARANTINED", "OUTSIDE_PLAY_WINDOW", "NONE", 1),
                new IssueCount("QUARANTINED", "BROKEN_JSON", "UNKNOWN_AMOUNT", 1),
                new IssueCount("QUARANTINED", "PAYLOAD_CONFLICT", "UNKNOWN_AMOUNT", 1));
        assertThat(details.estimatedMilliKrw()).isEqualTo(3_000);
        assertThat(details.unknownAmountCount()).isEqualTo(3);
        assertThat(details.lostMessages()).isEmpty();
        assertThat(details.replacedSourceLogs()).isEmpty();
        assertNothingStored(jdbc);
        // 같은 상태면 토큰도 같다
        assertThat(token(D)).isEqualTo(details.reviewToken());

        Statement statement = confirm(D, details.reviewToken());

        assertThat(statement.unresolved()).isEqualTo(new Statement.Unresolved(6, 3_000, 3));
        assertThat(statement.reviewNote()).isEqualTo("확인함");
        assertThat(jdbc.sql("SELECT impact, estimated_milli_krw FROM billing_statement_issue "
                        + "WHERE statement_date = :date ORDER BY log_offset")
                .param("date", D)
                .query((rs, rowNum) -> rs.getString(1) + ":" + rs.getString(2))
                .list())
                .containsExactly("UNKNOWN_AMOUNT:null", "ESTIMATED:1000", "ESTIMATED:2000", "UNKNOWN_AMOUNT:null",
                        "UNKNOWN_AMOUNT:null", "NONE:null");
        verify(jdbc, Map.of());
    }

    @Test
    @DisplayName("중복 수신은 세지 않고 같은 노출의 격리 2건은 예상 금액을 한 번만 더한다")
    void countsImpressionAmountOnce() {
        servedAd("imp-1", 5_000);
        impression("e-1", "imp-1", NOON.plus(Duration.ofHours(1)));
        impression("e-1", "imp-1", NOON.plus(Duration.ofHours(1)));
        impression("e-2", "imp-1", NOON.plus(Duration.ofHours(2)));

        ReviewDetails details = (ReviewDetails) held(D, null).details();

        assertThat(details.issues())
                .containsExactly(new IssueCount("QUARANTINED", "OUTSIDE_PLAY_WINDOW", "ESTIMATED", 2));
        assertThat(details.estimatedMilliKrw()).isEqualTo(5_000);
        assertThat(confirm(D, details.reviewToken()).unresolved())
                .isEqualTo(new Statement.Unresolved(2, 5_000, 0));
    }

    @Test
    @DisplayName("이미 과금한 노출의 재생 구간 밖 격리는 영향이 없어 확인 없이 마감한다")
    void chargedImpressionNeedsNoReview() {
        servedAd("imp-1", 5_000);
        impression("e-1", "imp-1", NOON);
        impression("e-2", "imp-1", NOON.plus(Duration.ofHours(1)));

        Statement statement = settlement.finalizeDay(D, null);

        assertThat(statement.charges()).isEqualTo(new Statement.Amount(1, 5_000));
        assertThat(statement.unresolved()).isEqualTo(new Statement.Unresolved(1, 0, 0));
        assertThat(statement.reviewNote()).isNull();
    }

    @Test
    @DisplayName("이미 과금한 노출이라도 CHARGE_MISMATCH는 확인해야 마감한다")
    void mismatchNeedsReview() {
        servedAd("imp-1", 5_000);
        ledgerCharge("imp-1", 999);
        impression("e-1", "imp-1", NOON);

        ReviewDetails details = (ReviewDetails) held(D, null).details();

        assertThat(details.issues())
                .containsExactly(new IssueCount("QUARANTINED", "CHARGE_MISMATCH", "MISMATCH", 1));
        assertThat(details.estimatedMilliKrw()).isZero();
        assertThat(details.unknownAmountCount()).isZero();
        assertThat(confirm(D, details.reviewToken()).unresolved()).isEqualTo(new Statement.Unresolved(1, 0, 0));
    }

    @Test
    @DisplayName("지표 이벤트의 격리만 있으면 확인 없이 마감하고 건수에 남긴다")
    void metricOnlyIssue() {
        servedAd("imp-1", 5_000);
        process("e-1", "imp-1", AdEventType.START, NOON.plus(Duration.ofHours(1)), NOON.plus(Duration.ofHours(1)));

        Statement statement = settlement.finalizeDay(D, null);

        assertThat(statement.unresolved()).isEqualTo(new Statement.Unresolved(1, 0, 0));
        assertThat(count("billing_statement_issue")).isOne();
    }

    @Test
    @DisplayName("미해결 기록을 쓰다 실패하면 네 표가 비고 같은 토큰으로 다시 부르면 성공한다")
    void rollsBackIssues() {
        long entry = charge(jdbc, D, 1_000);
        raw("BROKEN_JSON");
        String token = token(D);
        doThrow(new IllegalStateException("저장 실패")).when(repository).insertIssues(any());

        assertThatThrownBy(() -> confirm(D, token)).hasMessage("저장 실패");
        assertNothingStored(jdbc);

        reset(repository);
        confirm(D, token);
        assertThat(count("billing_statement_issue")).isOne();
        verify(jdbc, Map.of(D, Set.of(entry)));
    }

    @Test
    @DisplayName("2099년에 발생했다는 격리는 받은 날짜의 정산에 나온다")
    void futureOccurrenceShowsOnReceivedDate() {
        servedAd("imp-1", 5_000);
        process("e-1", "imp-1", AdEventType.IMPRESSION, Instant.parse("2099-01-01T00:00:00Z"), NOON);

        ReviewDetails details = (ReviewDetails) held(D, null).details();

        assertThat(details.issues())
                .containsExactly(new IssueCount("QUARANTINED", "FUTURE_OCCURRED_AT", "ESTIMATED", 1));
    }

    @Test
    @DisplayName("2000년에 발생했다는 격리가 있어도 첫 마감 날짜는 원장에서 가장 이른 날이다")
    void oldOccurrenceDoesNotMoveFirstDate() {
        long entry = charge(jdbc, D, 1_000);
        servedAd("imp-1", 5_000);
        process("e-1", "imp-1", AdEventType.IMPRESSION, Instant.parse("2000-01-01T00:00:00Z"), NOON);

        assertThat(held(LocalDate.parse("2000-01-01"), null).code()).isEqualTo(Code.OUT_OF_ORDER);

        confirm(D, token(D));
        assertThat(count("billing_statement_issue")).isOne();
        verify(jdbc, Map.of(D, Set.of(entry)));
    }

    @Test
    @DisplayName("토큰을 받은 뒤 미해결이 늘면 옛 토큰을 거절하고 새 토큰을 준다")
    void rejectsTokenAfterNewIssue() {
        raw("BROKEN_JSON");
        String token = token(D);
        raw("BROKEN_JSON");

        assertRejectedThenAccepted(token);
    }

    @Test
    @DisplayName("결정이 생겨 단가를 알게 되면 옛 토큰을 거절한다")
    void rejectsTokenAfterPriceKnown() {
        impression("e-1", "imp-1", NOON);
        String token = token(D);
        servedAd("imp-1", 5_000);

        assertRejectedThenAccepted(token);
    }

    @Test
    @DisplayName("사유가 없는 것과 빈 사유는 다른 토큰이다")
    void distinguishesNullAndEmptyReason() {
        raw("BROKEN_JSON");
        jdbc.sql("UPDATE event_receipt SET reason = NULL").update();
        String token = token(D);
        jdbc.sql("UPDATE event_receipt SET reason = ''").update();

        assertRejectedThenAccepted(token);
    }

    private void assertRejectedThenAccepted(String oldToken) {
        SettlementHeldException held = held(D, new Review(oldToken, "확인함"));

        assertThat(held.code()).isEqualTo(Code.REVIEW_REQUIRED);
        String token = ((ReviewDetails) held.details()).reviewToken();
        assertThat(token).isNotEqualTo(oldToken);
        assertNothingStored(jdbc);
        assertThat(confirm(D, token).reviewNote()).isEqualTo("확인함");
    }

    @Test
    @DisplayName("재처리로 모두 과금돼 확인할 것이 없어져도 옛 토큰은 거절하고, 본문 없이 부르면 마감한다")
    void rejectsTokenAfterEverythingCharged() {
        impression("e-1", "imp-1", NOON);
        String token = token(D);
        servedAd("imp-1", 5_000);
        assertThat(replayer.replay(10)).isOne();

        ReviewDetails details = (ReviewDetails) held(D, new Review(token, "확인함")).details();

        assertThat(details.issues()).isEmpty();
        assertThat(details.reviewToken()).isNotEqualTo(token);
        Statement statement = settlement.finalizeDay(D, null);
        assertThat(statement.charges()).isEqualTo(new Statement.Amount(1, 5_000));
        assertThat(statement.reviewNote()).isNull();
    }

    @Test
    @DisplayName("확인할 것이 없어도 토큰이 맞으면 사유를 저장한다")
    void storesNoteWithoutIssues() {
        String token = ((ReviewDetails) held(D, new Review("0", "확인함")).details()).reviewToken();

        assertThat(confirm(D, token).reviewNote()).isEqualTo("확인함");
    }

    @Test
    @DisplayName("확인한 미매칭은 다음 마감에서 묻지 않고, 재처리로 과금되면 다음 정산의 늦은 과금이 된다")
    void confirmedUnmatchedIsNotAskedAgain() {
        impression("e-1", "imp-1", NOON);
        confirm(D, token(D));
        Statement next = settlement.finalizeDay(D.plusDays(1), null);
        assertThat(next.unresolved().count()).isZero();

        servedAd("imp-1", 5_000);
        replayer.replay(10);
        Statement later = settlement.finalizeDay(D.plusDays(2), null);

        assertThat(later.lateCharges()).isEqualTo(new Statement.Amount(1, 5_000));
        assertThat(later.unresolved().count()).isZero();
        long entry = jdbc.sql("SELECT entry_id FROM ledger").query(Long.class).single();
        verify(jdbc, Map.of(D.plusDays(2), Set.of(entry)));
    }

    @Test
    @DisplayName("확인한 미매칭이 CHARGE_MISMATCH 격리가 되면 다시 묻는다")
    void asksAgainWhenStateChanges() {
        impression("e-1", "imp-1", NOON);
        confirm(D, token(D));
        servedAd("imp-1", 5_000);
        ledgerCharge("imp-1", 999);
        assertThat(replayer.replay(10)).isOne();

        ReviewDetails details = (ReviewDetails) held(D.plusDays(1), null).details();

        assertThat(details.issues())
                .containsExactly(new IssueCount("QUARANTINED", "CHARGE_MISMATCH", "MISMATCH", 1));
        confirm(D.plusDays(1), details.reviewToken());
        assertThat(count("billing_statement_issue")).isEqualTo(2);
    }

    @Test
    @DisplayName("지난 기준 위치와 시작 offset 사이에서 처리하지 못한 수를 지워진 건수로 센다")
    void countsLostMessages() {
        receipts(jdbc, 0, 0, 100);
        nextOffset = 100;
        settlement.finalizeDay(D, null);
        receipts(jdbc, 0, 100, 115);
        receipts(jdbc, 0, 120, 150);
        from(SOURCE_LOG, 120, 150);

        ReviewDetails details = (ReviewDetails) held(D.plusDays(1), null).details();

        assertThat(details.lostMessages()).containsExactly(new LostMessages(0, 5));
        Statement statement = confirm(D.plusDays(1), details.reviewToken());
        assertThat(statement.lostMessages()).isEqualTo(5);
        assertThat(statement.reviewNote()).isEqualTo("확인함");
    }

    @Test
    @DisplayName("첫 마감은 0부터 세고, 확인해도 처리 대기가 있으면 거절한다")
    void lostOnFirstSettlement() {
        from(SOURCE_LOG, 2, 2);
        ReviewDetails details = (ReviewDetails) held(D, null).details();
        assertThat(details.lostMessages()).containsExactly(new LostMessages(0, 2));

        from(SOURCE_LOG, 2, 3);
        SettlementHeldException held = held(D, new Review(details.reviewToken(), "확인함"));

        assertThat(held.code()).isEqualTo(Code.UNPROCESSED_EVENTS);
        assertNothingStored(jdbc);
    }

    @Test
    @DisplayName("토픽이 교체되면 확인해야 마감하고 다음 마감에서는 묻지 않는다")
    void replacedTopic() {
        settlement.finalizeDay(D, null);
        from("test-topic@id-2", 0, 0);

        ReviewDetails details = (ReviewDetails) held(D.plusDays(1), null).details();

        assertThat(details.replacedSourceLogs()).containsExactly(SOURCE_LOG);
        Statement statement = confirm(D.plusDays(1), details.reviewToken());
        assertThat(statement.replacedSourceLogs()).containsExactly(SOURCE_LOG);
        assertThat(settlement.finalizeDay(D.plusDays(2), null).replacedSourceLogs()).isEmpty();
    }

    @Test
    @DisplayName("토큰을 받은 뒤 토픽이 또 바뀌면 옛 토큰을 거절한다")
    void rejectsTokenAfterTopicChangesAgain() {
        settlement.finalizeDay(D, null);
        from("test-topic@id-2", 0, 0);
        String token = token(D.plusDays(1));
        from("test-topic@id-3", 0, 0);

        SettlementHeldException held = held(D.plusDays(1), new Review(token, "확인함"));

        assertThat(held.code()).isEqualTo(Code.REVIEW_REQUIRED);
        assertThat(((ReviewDetails) held.details()).reviewToken()).isNotEqualTo(token);
    }

    @Test
    @DisplayName("첫 마감은 수신 기록의 다른 토픽을 교체로 보고 sync 기록은 보지 않는다")
    void replacedTopicOnFirstSettlement() {
        processor.quarantineRaw(new byte[0], "X", new ReceiptPosition("sync", 0, 1));
        assertThat(((ReviewDetails) held(D, new Review("0", "확인함")).details()).replacedSourceLogs()).isEmpty();
        receipts(jdbc, 0, 0, 2);
        nextOffset = 2;
        for (String old : List.of("test-topic@id-0", "aaa@old")) {
            processor.quarantineRaw(new byte[0], "X", new ReceiptPosition(old, 0, 0));
            processor.quarantineRaw(new byte[0], "X", new ReceiptPosition(old, 0, 1));
        }

        ReviewDetails details = (ReviewDetails) held(D, null).details();

        assertThat(details.replacedSourceLogs()).containsExactly("aaa@old", "test-topic@id-0");
    }

    @Test
    @DisplayName("미해결 6만 건도 종류별 건수만 알려 주고, 기록 표가 비었다는 통계가 있어도 10초 안에 마감한다")
    void manyIssues() {
        jdbc.sql("VACUUM ANALYZE billing_statement_issue").update();
        jdbc.sql("""
                        INSERT INTO event_identity (publisher_id, event_id, payload_hash, impression_id, type,
                                                    occurred_at, received_at, schema_version, state)
                        SELECT 'pub-1', 'e-' || n, 'h', 'imp-' || n, 'IMPRESSION', :at, :at, 1, 'PENDING_MATCH'
                        FROM generate_series(0, 29999) AS n
                        """)
                .param("at", NOON.atOffset(java.time.ZoneOffset.UTC))
                .update();
        jdbc.sql("""
                        INSERT INTO event_receipt (source_log, partition_no, log_offset, disposition, publisher_id,
                                                   event_id, reason, received_at)
                        SELECT :sourceLog, 0, n,
                               CASE WHEN n < 30000 THEN 'PENDING_MATCH' ELSE 'QUARANTINED' END,
                               CASE WHEN n < 30000 THEN 'pub-1' END, CASE WHEN n < 30000 THEN 'e-' || n END,
                               CASE WHEN n >= 30000 THEN 'BROKEN_JSON' END, :at
                        FROM generate_series(0, 59999) AS n
                        """)
                .param("sourceLog", SOURCE_LOG)
                .param("at", NOON.atOffset(java.time.ZoneOffset.UTC))
                .update();
        jdbc.sql("ANALYZE event_receipt, event_identity").update();
        nextOffset = 60_000;
        long started = System.nanoTime();

        ReviewDetails details = (ReviewDetails) held(D, null).details();
        Statement statement = confirm(D, details.reviewToken());

        assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofSeconds(10));
        assertThat(details.issues()).hasSize(2);
        assertThat(statement.unresolved()).isEqualTo(new Statement.Unresolved(60_000, 0, 60_000));
        assertThat(count("billing_statement_issue")).isEqualTo(60_000);
    }

    private void servedAd(String impressionId, long cpmKrw) {
        TrackingTestData.servedAd(jdbc, impressionId, NOON.minusSeconds(3), cpmKrw);
    }

    private void impression(String eventId, String impressionId, Instant occurredAt) {
        process(eventId, impressionId, AdEventType.IMPRESSION, occurredAt, occurredAt.plusSeconds(1));
    }

    private void process(String eventId, String impressionId, AdEventType type, Instant occurredAt,
            Instant receivedAt) {
        processor.process(new AcceptedEvent(1, "pub-1", eventId, impressionId, type, occurredAt, receivedAt),
                new ReceiptPosition(SOURCE_LOG, 0, nextOffset++));
    }

    // 해석하지 못한 메시지의 받은 시각은 처리 시각이다
    private void raw(String reason) {
        SettlementTestData.SettableClock settable = (SettlementTestData.SettableClock) clock;
        settable.set(NOON);
        processor.quarantineRaw(new byte[] {1}, reason, new ReceiptPosition(SOURCE_LOG, 0, nextOffset++));
        settable.set(AFTER_CLOSABLE);
    }

    private void ledgerCharge(String impressionId, long amount) {
        jdbc.sql("""
                        INSERT INTO ledger (impression_id, entry_type, amount_milli_krw, currency, business_date,
                                            billing_policy, created_at)
                        VALUES (:impressionId, 'CHARGE', :amount, 'KRW', :date, 'CPM_V1', now())
                        """)
                .param("impressionId", impressionId)
                .param("amount", amount)
                .param("date", D)
                .update();
    }

    private void from(String sourceLog, long start, long end) {
        LogPositions.Snapshot snapshot = new LogPositions.Snapshot(sourceLog,
                List.of(new PartitionRange(0, start, end)));
        org.mockito.Mockito.doReturn(snapshot).when(logPositions).read();
    }

    private SettlementHeldException held(LocalDate date, Review review) {
        return catchThrowableOfType(SettlementHeldException.class, () -> settlement.finalizeDay(date, review));
    }

    private String token(LocalDate date) {
        return ((ReviewDetails) held(date, null).details()).reviewToken();
    }

    private Statement confirm(LocalDate date, String token) {
        return settlement.finalizeDay(date, new Review(token, "확인함"));
    }

    private long count(String table) {
        return jdbc.sql("SELECT count(*) FROM " + table).query(Long.class).single();
    }
}
