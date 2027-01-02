package com.adlab.serving.infrastructure;

import com.adlab.shared.Deadline;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.jdbc.core.PreparedStatementCallback;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.RowMapperResultSetExtractor;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.core.namedparam.SqlParameterSource;
import org.springframework.stereotype.Component;

/**
 * SQL의 실행과 잠금 대기를 남은 예산으로 제한해 실행한다.
 * 제한을 거는 SQL을 본 SQL 앞에 붙여 DB 왕복 한 번으로 보낸다. 제한은 트랜잭션이 끝나면 풀리므로 호출자의 트랜잭션에서 실행한다.
 */
@Component
class BudgetedSql {

    private static final String BUDGET_PARAM = "budgetMs";
    private static final String SET_LIMITS = "SELECT set_config('statement_timeout', :budgetMs, true), "
            + "set_config('lock_timeout', :budgetMs, true);\n";

    private final NamedParameterJdbcTemplate jdbc;

    BudgetedSql(NamedParameterJdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /** 남은 시간이 1ms보다 적으면 보내지 않고 QueryTimeoutException. */
    <T> List<T> query(Deadline deadline, String sql, SqlParameterSource params, RowMapper<T> mapper) {
        return execute(deadline, sql, params, statement -> {
            if (!statement.getMoreResults()) {
                throw new IllegalStateException("결과 집합을 돌려주는 SQL이 아닙니다");
            }
            try (ResultSet rs = statement.getResultSet()) {
                return new RowMapperResultSetExtractor<>(mapper).extractData(rs);
            }
        });
    }

    /** 남은 시간이 1ms보다 적으면 보내지 않고 QueryTimeoutException. */
    int update(Deadline deadline, String sql, SqlParameterSource params) {
        return execute(deadline, sql, params, statement -> {
            statement.getMoreResults();
            int count = statement.getUpdateCount();
            if (count == -1) {
                throw new IllegalStateException("변경 건수를 돌려주는 SQL이 아닙니다");
            }
            return count;
        });
    }

    // 첫 결과는 제한을 건 결과이고, reader가 둘째 결과인 본 SQL의 결과를 읽는다
    private <T> T execute(Deadline deadline, String sql, SqlParameterSource params, ResultReader<T> reader) {
        // 0은 제한 없음이므로 남은 시간이 1ms보다 작으면 실행하지 않는다
        long millis = deadline.remaining().toMillis();
        if (millis <= 0) {
            throw new QueryTimeoutException("시간 예산 소진");
        }
        PreparedStatementCallback<T> callback = (PreparedStatement statement) -> {
            statement.execute();
            return reader.read(statement);
        };
        return jdbc.execute(SET_LIMITS + sql, new Budgeted(params, Long.toString(millis)), callback);
    }

    @FunctionalInterface
    private interface ResultReader<T> {
        T read(PreparedStatement statement) throws SQLException;
    }

    /** 본 SQL의 파라미터에 제한 시간을 더한다. */
    private record Budgeted(SqlParameterSource params, String millis) implements SqlParameterSource {

        @Override
        public boolean hasValue(String name) {
            return BUDGET_PARAM.equals(name) || params.hasValue(name);
        }

        @Override
        public Object getValue(String name) {
            return BUDGET_PARAM.equals(name) ? millis : params.getValue(name);
        }

        @Override
        public int getSqlType(String name) {
            return BUDGET_PARAM.equals(name) ? TYPE_UNKNOWN : params.getSqlType(name);
        }

        @Override
        public String getTypeName(String name) {
            return BUDGET_PARAM.equals(name) ? null : params.getTypeName(name);
        }
    }
}
