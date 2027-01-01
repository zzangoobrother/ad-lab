package com.adlab.settlement;

import static com.adlab.settlement.SettlementTestData.SOURCE_LOG;
import static com.adlab.settlement.SettlementTestData.adjustment;
import static com.adlab.settlement.SettlementTestData.assertNothingStored;
import static com.adlab.settlement.SettlementTestData.charge;
import static com.adlab.settlement.SettlementTestData.positions;
import static com.adlab.settlement.SettlementTestData.receipts;
import static com.adlab.settlement.SettlementTestData.verify;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowableOfType;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.when;

import com.adlab.settlement.SettlementHeldException.Code;
import com.adlab.settlement.SettlementHeldException.NextDate;
import com.adlab.settlement.SettlementHeldException.PartitionCount;
import com.adlab.settlement.SettlementHeldException.Unprocessed;
import com.adlab.support.IntegrationTest;
import com.adlab.tracking.TrackingTestData;
import com.adlab.tracking.application.EventProcessor;
import com.adlab.tracking.application.LogPositions;
import com.adlab.tracking.application.LogPositions.PartitionRange;
import com.adlab.tracking.application.LogPositionsUnavailableException;
import com.adlab.tracking.domain.AcceptedEvent;
import com.adlab.tracking.domain.AdEventType;
import com.adlab.tracking.domain.ReceiptPosition;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.convention.TestBean;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

@IntegrationTest
@TestPropertySource(properties = "adlab.settlement.catch-up-timeout=2s")
class DailySettlementTest {

    private static final LocalDate D = LocalDate.parse("2027-01-05");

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
    DataSource dataSource;

    @Autowired
    PlatformTransactionManager transactionManager;

    @Autowired
    JdbcClient jdbc;

    @BeforeEach
    void setUp() {
        ((SettlementTestData.SettableClock) clock).set(Instant.parse("2027-02-01T00:00:00Z"));
        when(logPositions.read()).thenReturn(positions(0));
    }

    @Test
    @DisplayName("9,999원 CPM 3회는 29,997 milli-KRW이고 30원, 차이 -3이다")
    void roundsTotalOnce() {
        Set<Long> entries = Set.of(charge(jdbc, D, 9_999), charge(jdbc, D, 9_999), charge(jdbc, D, 9_999));

        Statement statement = settlement.finalizeDay(D, null);

        assertThat(statement.charges()).isEqualTo(new Statement.Amount(3, 29_997));
        assertThat(statement.totalMilliKrw()).isEqualTo(29_997);
        assertThat(statement.totalKrw()).isEqualTo(30);
        assertThat(statement.roundingMilliKrw()).isEqualTo(-3);
        assertThat(statement.unresolved()).isEqualTo(new Statement.Unresolved(0, 0, 0));
        assertThat(statement.lostMessages()).isZero();
        assertThat(statement.replacedSourceLogs()).isEmpty();
        assertThat(statement.reviewNote()).isNull();
        assertThat(statement.finalizedAt()).isEqualTo(clock.instant());
        verify(jdbc, Map.of(D, entries));
    }

    @Test
    @DisplayName("10,000원 CPM 123,456회는 1,234,560원이고 차이가 없다")
    void largeLedger() {
        Set<Long> entries = new LinkedHashSet<>(jdbc.sql("""
                        INSERT INTO ledger (impression_id, entry_type, amount_milli_krw, currency, business_date,
                                            billing_policy, created_at)
                        SELECT 'imp-' || n, 'CHARGE', 10000, 'KRW', :date, 'CPM_V1', now()
                        FROM generate_series(1, 123456) AS n
                        RETURNING entry_id
                        """)
                .param("date", D)
                .query(Long.class)
                .list());

        Statement statement = settlement.finalizeDay(D, null);

        assertThat(statement.charges()).isEqualTo(new Statement.Amount(123_456, 1_234_560_000));
        assertThat(statement.totalKrw()).isEqualTo(1_234_560);
        assertThat(statement.roundingMilliKrw()).isZero();
        verify(jdbc, Map.of(D, entries));
    }

    @Test
    @DisplayName("배정 표가 비어 있다는 통계가 있어도 10만 건을 10초 안에 마감한다")
    void assignsFastWithEmptyTableStatistics() {
        // 이 통계가 있으면 원장 한 행마다 배정 표를 훑는 계획이 나오고, 같은 SQL이 표를 채워 제곱으로 느려진다
        jdbc.sql("VACUUM ANALYZE billing_statement_entry").update();
        jdbc.sql("""
                        INSERT INTO ledger (impression_id, entry_type, amount_milli_krw, currency, business_date,
                                            billing_policy, created_at)
                        SELECT 'imp-' || n, 'CHARGE', 10000, 'KRW', :date, 'CPM_V1', now()
                        FROM generate_series(1, 100000) AS n
                        """)
                .param("date", D)
                .update();
        jdbc.sql("ANALYZE ledger").update();
        long started = System.nanoTime();

        Statement statement = settlement.finalizeDay(D, null);

        assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofSeconds(10));
        assertThat(statement.charges()).isEqualTo(new Statement.Amount(100_000, 1_000_000_000));
    }

    @ParameterizedTest(name = "총액 {0} milli-KRW는 {1}원")
    @CsvSource({"500, 1, -500", "-500, -1, 500", "-1499, -1, -499"})
    @DisplayName("원 단위 반올림은 HALF_UP이고 음수는 0에서 먼 쪽이다")
    void roundsHalfUp(long milli, long krw, long rounding) {
        long entry = milli > 0 ? charge(jdbc, D, milli) : adjustment(jdbc, D, milli);

        Statement statement = settlement.finalizeDay(D, null);

        assertThat(statement.totalMilliKrw()).isEqualTo(milli);
        assertThat(statement.totalKrw()).isEqualTo(krw);
        assertThat(statement.roundingMilliKrw()).isEqualTo(rounding);
        verify(jdbc, Map.of(D, Set.of(entry)));
    }

    @Test
    @DisplayName("정정이 과금보다 크면 음수 정산이 저장된다")
    void negativeDay() {
        Set<Long> entries = Set.of(charge(jdbc, D, 10_000), adjustment(jdbc, D, -12_700));

        Statement statement = settlement.finalizeDay(D, null);

        assertThat(statement.adjustments()).isEqualTo(new Statement.Amount(1, -12_700));
        assertThat(statement.totalMilliKrw()).isEqualTo(-2_700);
        assertThat(statement.totalKrw()).isEqualTo(-3);
        assertThat(statement.roundingMilliKrw()).isEqualTo(300);
        verify(jdbc, Map.of(D, entries));
    }

    @Test
    @DisplayName("23:59:59.999999와 00:00:00의 노출은 서로 다른 정산에 들어간다")
    void midnightBoundary() {
        Instant midnight = Instant.parse("2027-01-05T15:00:00Z");
        impression("imp-1", midnight.minusNanos(1_000), 0);
        impression("imp-2", midnight, 1);
        when(logPositions.read()).thenReturn(positions(2));

        Statement first = settlement.finalizeDay(D, null);
        Statement second = settlement.finalizeDay(D.plusDays(1), null);

        assertThat(first.charges()).isEqualTo(new Statement.Amount(1, 10_000));
        assertThat(second.charges()).isEqualTo(new Statement.Amount(1, 20_000));
        verify(jdbc, Map.of(D, Set.of(entryOf("imp-1")), D.plusDays(1), Set.of(entryOf("imp-2"))));
    }

    private void impression(String impressionId, Instant occurredAt, long offset) {
        TrackingTestData.servedAd(jdbc, impressionId, occurredAt.minusSeconds(60), (offset + 1) * 10_000);
        processor.process(new AcceptedEvent(1, "pub-1", "e-" + impressionId, impressionId, AdEventType.IMPRESSION,
                occurredAt, occurredAt.plusSeconds(1)), new ReceiptPosition(SOURCE_LOG, 0, offset));
    }

    private long entryOf(String impressionId) {
        return jdbc.sql("SELECT entry_id FROM ledger WHERE impression_id = :id")
                .param("id", impressionId)
                .query(Long.class)
                .single();
    }

    @Test
    @DisplayName("D+2 00:00 1마이크로초 전은 거절하고 정각은 마감한다")
    void closableAt() {
        SettlementTestData.SettableClock settable = (SettlementTestData.SettableClock) clock;
        Instant closable = Instant.parse("2027-01-06T15:00:00Z");
        settable.set(closable.minusNanos(1_000));

        SettlementHeldException held = held(D);

        assertThat(held.code()).isEqualTo(Code.TOO_EARLY);
        assertThat(held.retryable()).isFalse();
        assertNothingStored(jdbc);
        org.mockito.Mockito.verify(logPositions, never()).read();

        settable.set(closable);
        assertThat(settlement.finalizeDay(D, null).businessDate()).isEqualTo(D);
    }

    @Test
    @DisplayName("첫 마감은 원장에서 가장 이른 업무일만 된다")
    void firstDayIsEarliestInLedger() {
        long first = charge(jdbc, D, 1_000);
        charge(jdbc, D.plusDays(1), 2_000);

        assertOutOfOrder(D.plusDays(1), D);
        assertOutOfOrder(D.minusDays(1), D);
        assertNothingStored(jdbc);

        settlement.finalizeDay(D, null);
        verify(jdbc, Map.of(D, Set.of(first)));
    }

    @Test
    @DisplayName("하루를 건너뛰거나 첫 정산보다 이른 날짜는 먼저 마감할 날짜를 알려 주고 거절한다")
    void closesInOrder() {
        long entry = charge(jdbc, D, 1_000);
        settlement.finalizeDay(D, null);

        assertOutOfOrder(D.plusDays(2), D.plusDays(1));
        assertOutOfOrder(D.minusDays(3), D.plusDays(1));

        // 과금이 없는 날도 0원으로 마감한다
        Statement empty = settlement.finalizeDay(D.plusDays(1), null);
        assertThat(empty.charges()).isEqualTo(new Statement.Amount(0, 0));
        assertThat(empty.totalMilliKrw()).isZero();
        assertThat(empty.totalKrw()).isZero();
        verify(jdbc, Map.of(D, Set.of(entry)));
    }

    @Test
    @DisplayName("원장이 비었으면 요청한 날짜로 마감한다")
    void emptyLedger() {
        assertThat(settlement.finalizeDay(D, null).totalMilliKrw()).isZero();
        verify(jdbc, Map.of());
    }

    @Test
    @DisplayName("늦은 과금과 정정은 확정한 정산을 바꾸지 않고 다음 정산에 한 번만 들어간다")
    void lateChargesAndAdjustments() {
        long onTime = charge(jdbc, D, 1_000);
        Statement first = settlement.finalizeDay(D, null);
        long late = charge(jdbc, D, 2_000);
        long correction = adjustment(jdbc, D.minusDays(3), -300);
        long nextDay = charge(jdbc, D.plusDays(1), 4_000);
        long future = charge(jdbc, D.plusDays(3), 8_000);

        Statement second = settlement.finalizeDay(D.plusDays(1), null);
        Statement third = settlement.finalizeDay(D.plusDays(2), null);

        assertThat(settlement.finalizeDay(D, null)).isEqualTo(first);
        assertThat(second.charges()).isEqualTo(new Statement.Amount(1, 4_000));
        assertThat(second.lateCharges()).isEqualTo(new Statement.Amount(1, 2_000));
        assertThat(second.adjustments()).isEqualTo(new Statement.Amount(1, -300));
        assertThat(third.totalMilliKrw()).isZero();
        assertThat(third.lateCharges().count()).isZero();
        verify(jdbc, Map.of(D, Set.of(onTime), D.plusDays(1), Set.of(late, correction, nextDay)));
        assertThat(future).isPositive();
    }

    @Test
    @DisplayName("처리하지 않은 메시지가 있으면 파티션별 건수를 알려 주고 아무것도 저장하지 않는다")
    void holdsUnprocessed() {
        charge(jdbc, D, 1_000);
        receipts(jdbc, 0, 0, 2);
        when(logPositions.read()).thenReturn(positions(3, 2));

        SettlementHeldException held = held(D);

        assertThat(held.code()).isEqualTo(Code.UNPROCESSED_EVENTS);
        assertThat(held.retryable()).isTrue();
        assertThat(held.details()).isEqualTo(new Unprocessed(true,
                List.of(new PartitionCount(0, 1), new PartitionCount(1, 2))));
        assertNothingStored(jdbc);
    }

    @Test
    @DisplayName("기다리는 동안 마지막 수신 기록이 들어오면 마감한다")
    void waitsForWorker() {
        long entry = charge(jdbc, D, 1_000);
        receipts(jdbc, 0, 0, 2);
        when(logPositions.read()).thenReturn(positions(3));
        boolean[] arrived = {false};
        // 처음 센 뒤에 남은 한 건이 들어온다
        doAnswer(invocation -> {
            Object counted = invocation.callRealMethod();
            if (!arrived[0]) {
                arrived[0] = true;
                receipts(jdbc, 0, 2, 3);
            }
            return counted;
        }).when(repository).countReceipts(any(), any());

        assertThat(settlement.finalizeDay(D, null).businessDate()).isEqualTo(D);

        org.mockito.Mockito.verify(repository, org.mockito.Mockito.atLeast(3)).countReceipts(any(), any());
        verify(jdbc, Map.of(D, Set.of(entry)));
    }

    @Test
    @DisplayName("기다린 뒤에도 확정 스냅샷에 처리 대기가 있으면 거절하고 아무것도 저장하지 않는다")
    void holdsWhenSnapshotHasWaiting() {
        charge(jdbc, D, 1_000);
        receipts(jdbc, 0, 0, 3);
        when(logPositions.read()).thenReturn(positions(3));
        boolean[] removed = {false};
        // 사전 확인은 통과시키고 확정 전에 수신 기록 하나를 없앤다
        doAnswer(invocation -> {
            Object counted = invocation.callRealMethod();
            if (!removed[0]) {
                removed[0] = true;
                jdbc.sql("DELETE FROM event_receipt WHERE log_offset = 2").update();
            }
            return counted;
        }).when(repository).countReceipts(any(), any());

        SettlementHeldException held = held(D);

        assertThat(held).isNotNull();
        assertThat(held.code()).isEqualTo(Code.UNPROCESSED_EVENTS);
        assertThat(held.details()).isEqualTo(new Unprocessed(true, List.of(new PartitionCount(0, 1))));
        assertNothingStored(jdbc);
    }

    @Test
    @DisplayName("바깥 트랜잭션 안에서는 마감도 현황 조회도 할 수 없고 아무것도 저장하지 않는다")
    void rejectsOuterTransaction() {
        charge(jdbc, D, 1_000);
        TransactionTemplate outer = new TransactionTemplate(transactionManager);

        assertThatThrownBy(() -> outer.execute(status -> settlement.finalizeDay(D, null)))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> outer.execute(status -> settlement.view(D)))
                .isInstanceOf(IllegalStateException.class);

        assertNothingStored(jdbc);
    }

    @Test
    @DisplayName("제한 시간 안에 세지 못하면 세지 못했다고 알리고 거절한다")
    void holdsWhenCountTimesOut() throws SQLException {
        try (Connection blocker = dataSource.getConnection()) {
            blocker.setAutoCommit(false);
            try (var statement = blocker.createStatement()) {
                statement.execute("LOCK TABLE event_receipt IN ACCESS EXCLUSIVE MODE");
                SettlementHeldException held = held(D);

                assertThat(held.code()).isEqualTo(Code.UNPROCESSED_EVENTS);
                assertThat(held.details()).isEqualTo(new Unprocessed(false, List.of()));
            } finally {
                blocker.rollback();
            }
        }
        assertNothingStored(jdbc);
    }

    @Test
    @DisplayName("다음 마감은 지난 기준 위치부터 센다")
    void countsFromPreviousCutoff() {
        receipts(jdbc, 0, 0, 3);
        when(logPositions.read()).thenReturn(positions(3));
        settlement.finalizeDay(D, null);
        jdbc.sql("DELETE FROM event_receipt").update();
        receipts(jdbc, 0, 3, 5);
        when(logPositions.read()).thenReturn(positions(5));

        Statement second = settlement.finalizeDay(D.plusDays(1), null);

        assertThat(second.lostMessages()).isZero();
        assertThat(cutoff(D.plusDays(1), 0)).isEqualTo(5);
        verify(jdbc, Map.of());
    }

    @Test
    @DisplayName("추가된 파티션은 0부터 세고 시작 offset 앞의 빈 곳을 지워진 건수로 남긴다")
    void countsNewPartitionFromZero() {
        receipts(jdbc, 0, 0, 3);
        when(logPositions.read()).thenReturn(positions(3));
        settlement.finalizeDay(D, null);
        receipts(jdbc, 1, 1, 2);
        when(logPositions.read()).thenReturn(new LogPositions.Snapshot(SOURCE_LOG,
                List.of(new PartitionRange(0, 0, 3), new PartitionRange(1, 1, 2))));

        SettlementHeldException held = held(D.plusDays(1));

        assertThat(held.code()).isEqualTo(Code.REVIEW_REQUIRED);
        String token = ((ReviewDetails) held.details()).reviewToken();
        Statement second = settlement.finalizeDay(D.plusDays(1), new Review(token, "지워진 것 확인"));

        assertThat(second.lostMessages()).isEqualTo(1);
        assertThat(cutoff(D.plusDays(1), 1)).isEqualTo(2);
        verify(jdbc, Map.of());
    }

    @Test
    @DisplayName("끝 offset이 지난 기준 위치보다 작으면 위치를 읽지 못한 것으로 본다")
    void rejectsRewoundLog() {
        receipts(jdbc, 0, 0, 3);
        when(logPositions.read()).thenReturn(positions(3));
        settlement.finalizeDay(D, null);
        when(logPositions.read()).thenReturn(positions(2));

        assertThatThrownBy(() -> settlement.finalizeDay(D.plusDays(1), null))
                .isInstanceOf(LogPositionsUnavailableException.class);
    }

    @Test
    @DisplayName("확정한 날짜를 다시 부르면 위치를 읽지 않고 같은 결과를 준다")
    void returnsStoredStatement() {
        charge(jdbc, D, 1_000);
        Statement first = settlement.finalizeDay(D, null);

        assertThat(settlement.finalizeDay(D, null)).isEqualTo(first);

        org.mockito.Mockito.verify(logPositions, times(1)).read();
    }

    private long cutoff(LocalDate date, int partition) {
        return jdbc.sql("SELECT next_offset FROM billing_statement_cutoff "
                        + "WHERE business_date = :date AND partition_no = :partition")
                .param("date", date)
                .param("partition", partition)
                .query(Long.class)
                .single();
    }

    private SettlementHeldException held(LocalDate date) {
        return catchThrowableOfType(SettlementHeldException.class, () -> settlement.finalizeDay(date, null));
    }

    private void assertOutOfOrder(LocalDate date, LocalDate next) {
        SettlementHeldException held = held(date);
        assertThat(held.code()).isEqualTo(Code.OUT_OF_ORDER);
        assertThat(held.details()).isEqualTo(new NextDate(next));
    }
}
