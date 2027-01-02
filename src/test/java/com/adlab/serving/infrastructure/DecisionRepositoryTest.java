package com.adlab.serving.infrastructure;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import com.adlab.serving.domain.AdSource;
import com.adlab.serving.domain.DecidedAd;
import com.adlab.serving.domain.Decision;
import com.adlab.serving.domain.Outcome;
import com.adlab.shared.Deadline;
import com.adlab.support.IntegrationTest;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.PreparedStatementCallback;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.core.namedparam.SqlParameterSource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

@IntegrationTest
class DecisionRepositoryTest {

    @Autowired
    DecisionRepository repository;

    @MockitoSpyBean
    NamedParameterJdbcTemplate jdbc;

    @Test
    @DisplayName("저장과 조회는 광고 수와 상관없이 각각 SQL 한 번이다")
    void usesOneStatementEach() {
        Instant now = Instant.parse("2027-01-05T03:00:00.123456Z");
        List<DecidedAd> ads = List.of(
                new DecidedAd("imp-1", 0, AdSource.DIRECT, "cmp-1", "cr-1", 100, "m1", 30),
                new DecidedAd("imp-2", 1, AdSource.DSP, "buyer-1", "cr-2", 200, "m2", 15));
        Decision decision = new Decision("dec-1", "ses-1", "brk-1", "fp", Outcome.FILLED, null, now,
                now.plusSeconds(900), now.plusSeconds(3600), 15, null, "k1", ads);
        repository.insertDecision(deadline(), decision);
        clearInvocations(jdbc);

        repository.insertAds(deadline(), "dec-1", ads);

        verify(jdbc, times(1))
                .execute(anyString(), any(SqlParameterSource.class), any(PreparedStatementCallback.class));
        clearInvocations(jdbc);

        assertThat(repository.find(deadline(), "ses-1", "brk-1")).contains(decision);
        verify(jdbc, times(1))
                .execute(anyString(), any(SqlParameterSource.class), any(PreparedStatementCallback.class));
    }

    @Test
    @DisplayName("광고가 없는 결정은 빈 목록으로 읽고 저장할 SQL이 없다")
    void handlesNoAds() {
        Instant now = Instant.parse("2027-01-05T03:00:00Z");
        Decision decision = new Decision("dec-1", "ses-1", "brk-1", "fp", Outcome.NO_FILL, "NO_ELIGIBLE_AD", now,
                now.plusSeconds(900), now.plusSeconds(3600), 60, null, "k1", List.of());
        repository.insertDecision(deadline(), decision);

        repository.insertAds(deadline(), "dec-1", List.of());

        assertThat(repository.find(deadline(), "ses-1", "brk-1")).contains(decision);
    }

    private static Deadline deadline() {
        return Deadline.after(Duration.ofSeconds(5));
    }
}
