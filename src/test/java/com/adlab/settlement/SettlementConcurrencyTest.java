package com.adlab.settlement;

import static com.adlab.settlement.SettlementTestData.assertNothingStored;
import static com.adlab.settlement.SettlementTestData.charge;
import static com.adlab.settlement.SettlementTestData.positions;
import static com.adlab.settlement.SettlementTestData.receipts;
import static com.adlab.settlement.SettlementTestData.verify;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowableOfType;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.when;

import com.adlab.settlement.SettlementHeldException.Code;
import com.adlab.support.IntegrationTest;
import com.adlab.tracking.application.LogPositions;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Clock;
import java.time.Duration;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.convention.TestBean;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

@IntegrationTest
class SettlementConcurrencyTest {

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
    DataSource dataSource;

    @Autowired
    JdbcClient jdbc;

    @BeforeEach
    void setUp() {
        when(logPositions.read()).thenReturn(positions(0));
    }

    @Test
    @DisplayName("같은 날짜를 8개가 동시에 마감해도 정산은 하나이고 결과가 모두 같다")
    void sameDateConcurrently() throws Exception {
        long entry = charge(jdbc, D, 1_000);
        CountDownLatch start = new CountDownLatch(1);
        List<com.adlab.settlement.Statement> results = new ArrayList<>();
        try (ExecutorService executor = Executors.newFixedThreadPool(8)) {
            List<Future<com.adlab.settlement.Statement>> futures = new ArrayList<>();
            for (int i = 0; i < 8; i++) {
                futures.add(executor.submit(() -> {
                    start.await();
                    return settlement.finalizeDay(D, null);
                }));
            }
            start.countDown();
            for (Future<com.adlab.settlement.Statement> future : futures) {
                results.add(future.get(30, TimeUnit.SECONDS));
            }
        }

        assertThat(results).hasSize(8).containsOnly(results.getFirst());
        assertThat(count("billing_statement")).isOne();
        verify(jdbc, Map.of(D, Set.of(entry)));
    }

    @Test
    @DisplayName("위치를 잡은 뒤 앞 날짜가 더 뒤의 위치로 마감되면 위치를 다시 읽는다")
    void rereadsStaleCutoff() {
        receipts(jdbc, 0, 0, 5);
        AtomicInteger reads = new AtomicInteger();
        when(logPositions.read()).thenAnswer(invocation -> {
            int read = reads.incrementAndGet();
            if (read == 1) {
                // D+1이 낮은 위치를 받기 전에 D가 더 높은 위치로 마감된다
                settlement.finalizeDay(D, null);
                return positions(2);
            }
            return positions(5);
        });

        settlement.finalizeDay(D.plusDays(1), null);

        org.mockito.Mockito.verify(logPositions, times(3)).read();
        assertThat(jdbc.sql("SELECT next_offset FROM billing_statement_cutoff ORDER BY business_date")
                .query(Long.class).list()).containsExactly(5L, 5L);
        verify(jdbc, Map.of());
    }

    @Test
    @DisplayName("위치를 읽는 사이 더 이른 과금이 들어오면 순서를 다시 판정해 거절한다")
    void earlierChargeArrives() {
        when(logPositions.read()).thenAnswer(invocation -> {
            charge(jdbc, D.minusDays(1), 1_000);
            return positions(0);
        });

        SettlementHeldException held = catchThrowableOfType(SettlementHeldException.class,
                () -> settlement.finalizeDay(D, null));

        assertThat(held.code()).isEqualTo(Code.OUT_OF_ORDER);
        assertNothingStored(jdbc);
    }

    @Test
    @DisplayName("작은 번호의 과금이 마감 뒤에 커밋되면 다음 정산의 늦은 과금이 된다")
    void lateCommitOfSmallerId() throws SQLException {
        long slow;
        long fast;
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try (Statement statement = connection.createStatement();
                    var result = statement.executeQuery("""
                            INSERT INTO ledger (impression_id, entry_type, amount_milli_krw, currency, business_date,
                                                billing_policy, created_at)
                            VALUES ('imp-slow', 'CHARGE', 700, 'KRW', DATE '2027-01-05', 'CPM_V1', now())
                            RETURNING entry_id
                            """)) {
                result.next();
                slow = result.getLong(1);
                fast = charge(jdbc, D, 1_000);
                settlement.finalizeDay(D, null);
                connection.commit();
            } finally {
                connection.rollback();
            }
        }

        com.adlab.settlement.Statement next = settlement.finalizeDay(D.plusDays(1), null);

        assertThat(slow).isLessThan(fast);
        assertThat(next.lateCharges()).isEqualTo(new com.adlab.settlement.Statement.Amount(1, 700));
        verify(jdbc, Map.of(D, Set.of(fast), D.plusDays(1), Set.of(slow)));
    }

    @Test
    @DisplayName("마지막 쓰기에서 실패하면 네 표가 비고 다시 부르면 성공한다")
    void rollsBackAll() {
        long entry = charge(jdbc, D, 1_000);
        doThrow(new IllegalStateException("저장 실패")).when(repository).insertCutoffs(any(), any(), any());

        assertThatThrownBy(() -> settlement.finalizeDay(D, null)).hasMessage("저장 실패");
        assertNothingStored(jdbc);

        org.mockito.Mockito.reset(repository);
        settlement.finalizeDay(D, null);
        verify(jdbc, Map.of(D, Set.of(entry)));
    }

    @Test
    @DisplayName("잠금을 기다리는 동안 같은 날짜가 확정되면 그 정산을 돌려준다")
    void returnsStatementCommittedWhileWaiting() throws Exception {
        try (ExecutorService executor = Executors.newSingleThreadExecutor();
                Connection blocker = dataSource.getConnection()) {
            blocker.setAutoCommit(false);
            Future<com.adlab.settlement.Statement> result;
            try (Statement statement = blocker.createStatement()) {
                statement.execute("LOCK TABLE billing_statement IN SHARE ROW EXCLUSIVE MODE");
                result = executor.submit(() -> settlement.finalizeDay(D, null));
                awaitLockWaiter("billing_statement");
                statement.execute("""
                        INSERT INTO billing_statement (business_date, source_log, replaced_source_logs,
                            charge_count, charge_milli_krw, late_count, late_milli_krw,
                            adjustment_count, adjustment_milli_krw, total_milli_krw, total_krw, rounding_milli_krw,
                            unresolved_count, unresolved_estimated_milli_krw, unresolved_unknown_count,
                            review_note, finalized_at)
                        VALUES (DATE '2027-01-05', 'other', '{}', 7, 7000, 0, 0, 0, 0, 7000, 7, 0, 0, 0, 0,
                                NULL, now())
                        """);
                blocker.commit();
            } finally {
                blocker.rollback();
            }
            // 잠그기 전에 스냅샷이 굳으면 이 행이 보이지 않아 기본 키 위반이 난다
            assertThat(result.get(20, TimeUnit.SECONDS).charges())
                    .isEqualTo(new com.adlab.settlement.Statement.Amount(7, 7_000));
        }
        assertThat(count("billing_statement")).isOne();
    }

    @Test
    @DisplayName("첫 마감의 원장 조회가 5초를 넘게 기다려도 연결이 끊기지 않는다")
    void firstSettlementWaitsForLedger() throws Exception {
        long entry = charge(jdbc, D, 1_000);
        try (ExecutorService executor = Executors.newSingleThreadExecutor();
                Connection blocker = dataSource.getConnection()) {
            blocker.setAutoCommit(false);
            Future<com.adlab.settlement.Statement> result;
            try (Statement statement = blocker.createStatement()) {
                statement.execute("LOCK TABLE ledger IN ACCESS EXCLUSIVE MODE");
                result = executor.submit(() -> settlement.finalizeDay(D, null));
                awaitLockWaiter("ledger");
                // 드라이버의 5초 제한을 넘기는 것이 목적이라 실제로 기다린다
                Thread.sleep(Duration.ofSeconds(6));
            } finally {
                blocker.rollback();
            }
            assertThat(result.get(20, TimeUnit.SECONDS).businessDate()).isEqualTo(D);
        }
        verify(jdbc, Map.of(D, Set.of(entry)));
    }

    @Test
    @DisplayName("잠금을 5초 넘게 기다려도 연결이 끊기지 않고, 반납한 연결의 시간 제한은 5초로 돌아온다")
    void waitsLongerThanSocketTimeout() throws Exception {
        long entry = charge(jdbc, D, 1_000);
        try (ExecutorService executor = Executors.newSingleThreadExecutor();
                Connection blocker = dataSource.getConnection()) {
            blocker.setAutoCommit(false);
            Future<com.adlab.settlement.Statement> result;
            try (Statement statement = blocker.createStatement()) {
                statement.execute("LOCK TABLE billing_statement IN SHARE ROW EXCLUSIVE MODE");
                result = executor.submit(() -> settlement.finalizeDay(D, null));
                awaitLockWaiter("billing_statement");
                // 드라이버의 5초 제한을 넘기는 것이 목적이라 실제로 기다린다
                Thread.sleep(Duration.ofSeconds(6));
            } finally {
                blocker.rollback();
            }
            assertThat(result.get(20, TimeUnit.SECONDS).businessDate()).isEqualTo(D);
        }
        verify(jdbc, Map.of(D, Set.of(entry)));

        int size = ((HikariDataSource) dataSource).getMaximumPoolSize();
        List<Connection> connections = new ArrayList<>();
        try {
            for (int i = 0; i < size; i++) {
                connections.add(dataSource.getConnection());
            }
            for (Connection connection : connections) {
                assertThat(connection.getNetworkTimeout()).isEqualTo(5_000);
            }
        } finally {
            for (Connection connection : connections) {
                connection.close();
            }
        }
    }

    private void awaitLockWaiter(String table) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (jdbc.sql("""
                        SELECT count(*) FROM pg_locks
                        WHERE relation = CAST(:table AS regclass) AND NOT granted
                        """)
                .param("table", table)
                .query(Long.class).single() == 0) {
            assertThat(System.nanoTime()).as("마감이 잠금을 기다리기 시작해야 한다").isLessThan(deadline);
            Thread.sleep(20);
        }
    }

    private long count(String table) {
        return jdbc.sql("SELECT count(*) FROM " + table).query(Long.class).single();
    }

    @Nested
    @TestPropertySource(properties = "adlab.settlement.lock-timeout=1s")
    class ShortLockTimeout {

        @Autowired
        DailySettlement impatient;

        @Autowired
        DataSource pool;

        @Autowired
        JdbcClient client;

        @Test
        @DisplayName("잠금이 풀리지 않으면 IN_PROGRESS이고 다시 시도할 수 있다")
        void inProgress() throws SQLException {
            try (Connection blocker = pool.getConnection()) {
                blocker.setAutoCommit(false);
                try (Statement statement = blocker.createStatement()) {
                    statement.execute("LOCK TABLE billing_statement IN SHARE ROW EXCLUSIVE MODE");

                    SettlementHeldException held = catchThrowableOfType(SettlementHeldException.class,
                            () -> impatient.finalizeDay(D, null));

                    assertThat(held.code()).isEqualTo(Code.IN_PROGRESS);
                    assertThat(held.retryable()).isTrue();
                } finally {
                    blocker.rollback();
                }
            }
            assertNothingStored(client);
        }
    }
}
