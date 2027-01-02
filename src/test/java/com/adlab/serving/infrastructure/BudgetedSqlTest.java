package com.adlab.serving.infrastructure;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

import com.adlab.shared.Deadline;
import com.adlab.support.Fixtures;
import com.adlab.support.IntegrationTest;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.sql.DataSource;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.EmptySqlParameterSource;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.core.namedparam.SqlParameterSource;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

class BudgetedSqlTest {

    private static final SqlParameterSource NONE = EmptySqlParameterSource.INSTANCE;
    private static final RowMapper<Integer> ROW = (rs, rowNum) -> rowNum;

    @Test
    @DisplayName("남은 시간이 1ms보다 적으면 SQL을 보내지 않는다")
    void sendsNothingWithoutTime() {
        NamedParameterJdbcTemplate jdbc = mock(NamedParameterJdbcTemplate.class);
        BudgetedSql sql = new BudgetedSql(jdbc);

        for (Duration budget : List.of(Duration.ZERO, Duration.ofNanos(500_000))) {
            assertThatThrownBy(() -> sql.query(Deadline.after(budget), "SELECT 1", NONE, ROW))
                    .isInstanceOf(QueryTimeoutException.class);
            assertThatThrownBy(() -> sql.update(Deadline.after(budget), "DELETE FROM placement", NONE))
                    .isInstanceOf(QueryTimeoutException.class);
        }

        verifyNoInteractions(jdbc);
    }

    @Nested
    @IntegrationTest
    class WithDatabase {

        @Autowired
        BudgetedSql sql;

        @Autowired
        PlatformTransactionManager transactionManager;

        @Autowired
        DataSource dataSource;

        @Autowired
        JdbcClient jdbc;

        @Autowired
        Fixtures fixtures;

        @Test
        @DisplayName("보내는 SQL의 실행 시간을 남은 예산으로 제한한다")
        void limitsThatStatement() {
            long started = System.nanoTime();

            Throwable thrown = catchThrowable(() -> inTransaction(
                    () -> sql.query(after(100), "SELECT pg_sleep(2)", NONE, ROW)));

            assertThat(elapsedMs(started)).isLessThan(1_000);
            assertThat(thrown).isInstanceOf(DataAccessException.class);
            assertThat(sqlState(thrown)).isEqualTo("57014");
        }

        @Test
        @DisplayName("서버 준비 문장으로 바뀐 뒤에도 실행 시간을 남은 예산으로 제한한다")
        void limitsAfterServerPrepare() {
            String sleep = "SELECT pg_sleep(:seconds)";

            Throwable thrown = catchThrowable(() -> inTransaction(() -> {
                // 한 트랜잭션이라 같은 연결이다. pgjdbc의 prepareThreshold(기본 5)를 넘겨 실행한다
                for (int i = 0; i < 10; i++) {
                    sql.query(after(5_000), sleep, new MapSqlParameterSource("seconds", 0), ROW);
                }
                return sql.query(after(100), sleep, new MapSqlParameterSource("seconds", 2), ROW);
            }));

            assertThat(thrown).isInstanceOf(DataAccessException.class);
            assertThat(sqlState(thrown)).isEqualTo("57014");
        }

        @Test
        @DisplayName("보내는 SQL의 잠금 대기를 남은 예산으로 제한한다")
        void limitsLockWait() throws SQLException {
            fixtures.campaign("cmp-1", 1, 100);
            try (Connection other = dataSource.getConnection(); Statement statement = other.createStatement()) {
                other.setAutoCommit(false);
                statement.executeUpdate("UPDATE campaign SET priority = 9");
                try {
                    long started = System.nanoTime();

                    Throwable thrown = catchThrowable(() -> inTransaction(
                            () -> sql.query(after(100), "SELECT 1 FROM campaign FOR SHARE", NONE, ROW)));

                    assertThat(elapsedMs(started)).isLessThan(1_000);
                    assertThat(thrown).isInstanceOf(DataAccessException.class);
                    assertThat(sqlState(thrown)).isIn("57014", "55P03");
                } finally {
                    other.rollback();
                }
            }
        }

        @Test
        @DisplayName("실행 제한과 잠금 대기 제한을 모두 남은 시간 이하로 건다")
        void setsBothLimits() {
            String settings = """
                    SELECT (extract(epoch FROM current_setting('statement_timeout')::interval) * 1000)::bigint,
                           (extract(epoch FROM current_setting('lock_timeout')::interval) * 1000)::bigint
                    """;

            List<long[]> rows = inTransaction(() -> sql.query(after(5_000), settings, NONE,
                    (rs, rowNum) -> new long[] {rs.getLong(1), rs.getLong(2)}));

            assertThat(rows).hasSize(1);
            assertThat(rows.getFirst()[0]).isPositive().isLessThanOrEqualTo(5_000);
            assertThat(rows.getFirst()[1]).isPositive().isLessThanOrEqualTo(5_000);
        }

        @Test
        @DisplayName("앞 SQL에 건 제한이 아니라 지금 보낸 제한이 적용된다")
        void usesOwnLimitNotPrevious() {
            Throwable thrown = catchThrowable(() -> inTransaction(() -> {
                sql.query(after(5_000), "SELECT 1", NONE, ROW);
                return sql.query(after(100), "SELECT pg_sleep(2)", NONE, ROW);
            }));

            assertThat(sqlState(thrown)).isEqualTo("57014");
            List<Integer> rows = inTransaction(() -> {
                sql.query(after(100), "SELECT 1", NONE, ROW);
                return sql.query(after(5_000), "SELECT pg_sleep(0.3)", NONE, ROW);
            });
            assertThat(rows).hasSize(1);
        }

        @Test
        @DisplayName("트랜잭션이 끝나면 연결의 설정이 되돌아온다")
        void restoresAfterTransaction() throws SQLException {
            try (Connection connection = dataSource.getConnection()) {
                SingleConnectionDataSource single = new SingleConnectionDataSource(connection, true);
                BudgetedSql onSameConnection = new BudgetedSql(new NamedParameterJdbcTemplate(single));
                JdbcClient reader = JdbcClient.create(single);
                String settings = "SELECT current_setting('statement_timeout') || ' ' || current_setting('lock_timeout')";
                String before = reader.sql(settings).query(String.class).single();

                new TransactionTemplate(new DataSourceTransactionManager(single))
                        .executeWithoutResult(status -> onSameConnection.query(after(5_000), "SELECT 1", NONE, ROW));

                assertThat(reader.sql(settings).query(String.class).single()).isEqualTo(before);
            }
        }

        @Test
        @DisplayName("본 SQL의 조회 행과 변경 건수를 읽는다")
        void readsSecondResult() {
            String insert = """
                    INSERT INTO placement (placement_id, content_type, device_types, max_ads, max_duration_sec, fallback)
                    VALUES (:id, 'LIVE', '{}', 2, 60, 'SLATE')
                    ON CONFLICT (placement_id) DO NOTHING
                    """;
            SqlParameterSource params = new MapSqlParameterSource("id", "pl-1");

            inTransaction(() -> {
                assertThat(sql.update(after(5_000), insert, params)).isEqualTo(1);
                assertThat(sql.update(after(5_000), insert, params)).isZero();
                assertThat(sql.query(after(5_000), "SELECT placement_id FROM placement WHERE placement_id = :id",
                        params, (rs, rowNum) -> rs.getString(1))).containsExactly("pl-1");
                return null;
            });
        }

        @Test
        @DisplayName("null 값은 null로 저장한다")
        void storesNull() {
            Map<String, Object> params = new HashMap<>();
            params.put("v", null);

            inTransaction(() -> {
                jdbc.sql("CREATE TEMP TABLE null_probe (v text) ON COMMIT DROP").update();
                sql.update(after(5_000), "INSERT INTO null_probe VALUES (:v)", new MapSqlParameterSource(params));
                assertThat(jdbc.sql("SELECT count(*) FROM null_probe WHERE v IS NULL").query(Long.class).single())
                        .isOne();
                return null;
            });
        }

        private <T> T inTransaction(java.util.function.Supplier<T> work) {
            return new TransactionTemplate(transactionManager).execute(status -> work.get());
        }
    }

    private static Deadline after(long millis) {
        return Deadline.after(Duration.ofMillis(millis));
    }

    private static long elapsedMs(long startedNanos) {
        return (System.nanoTime() - startedNanos) / 1_000_000;
    }

    private static String sqlState(Throwable thrown) {
        for (Throwable cause = thrown; cause != null; cause = cause.getCause()) {
            if (cause instanceof SQLException e) {
                return e.getSQLState();
            }
        }
        return null;
    }
}
