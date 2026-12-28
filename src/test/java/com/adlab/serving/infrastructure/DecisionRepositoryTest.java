package com.adlab.serving.infrastructure;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import com.adlab.serving.domain.AdSource;
import com.adlab.serving.domain.DecidedAd;
import com.adlab.serving.domain.Decision;
import com.adlab.serving.domain.Outcome;
import com.adlab.support.IntegrationTest;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

@IntegrationTest
class DecisionRepositoryTest {

    @Autowired
    DecisionRepository repository;

    @MockitoSpyBean
    JdbcClient jdbc;

    @Test
    @DisplayName("저장과 조회는 광고 수와 상관없이 각각 SQL 한 번이다")
    void usesOneStatementEach() {
        Instant now = Instant.parse("2027-01-05T03:00:00.123456Z");
        List<DecidedAd> ads = List.of(
                new DecidedAd("imp-1", 0, AdSource.DIRECT, "cmp-1", "cr-1", 100, "m1", 30),
                new DecidedAd("imp-2", 1, AdSource.DSP, "buyer-1", "cr-2", 200, "m2", 15));
        Decision decision = new Decision("dec-1", "ses-1", "brk-1", "fp", Outcome.FILLED, null, now,
                now.plusSeconds(900), now.plusSeconds(3600), 15, null, "k1", ads);
        repository.insertDecision(decision);
        clearInvocations(jdbc);

        repository.insertAds("dec-1", ads);

        verify(jdbc, times(1)).sql(anyString());
        clearInvocations(jdbc);

        assertThat(repository.find("ses-1", "brk-1")).contains(decision);
        verify(jdbc, times(1)).sql(anyString());
    }

    @Test
    @DisplayName("광고가 없는 결정은 빈 목록으로 읽고 저장할 SQL이 없다")
    void handlesNoAds() {
        Instant now = Instant.parse("2027-01-05T03:00:00Z");
        Decision decision = new Decision("dec-1", "ses-1", "brk-1", "fp", Outcome.NO_FILL, "NO_ELIGIBLE_AD", now,
                now.plusSeconds(900), now.plusSeconds(3600), 60, null, "k1", List.of());
        repository.insertDecision(decision);

        repository.insertAds("dec-1", List.of());

        assertThat(repository.find("ses-1", "brk-1")).contains(decision);
    }
}
