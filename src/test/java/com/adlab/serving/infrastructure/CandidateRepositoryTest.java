package com.adlab.serving.infrastructure;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

import com.adlab.serving.domain.Candidate;
import com.adlab.shared.Deadline;
import com.adlab.support.Fixtures;
import com.adlab.support.IntegrationTest;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.stream.IntStream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;

@IntegrationTest
class CandidateRepositoryTest {

    private static final String PLACEMENT = "pl-1";
    private static final String DEVICE = "CTV";

    @Autowired
    CandidateRepository repository;

    @Autowired
    Fixtures fixtures;

    @Autowired
    JdbcClient jdbc;

    // Fixtures의 캠페인 기간(실행 시각 앞뒤 하루) 안에 있는 결정 시각
    private Instant decidedAt;

    @BeforeEach
    void setUp(@Autowired Clock clock) {
        decidedAt = clock.instant().truncatedTo(ChronoUnit.MICROS);
    }

    @Test
    @DisplayName("적격 후보는 캠페인 버전, 우선순위, 단가, 소재 정보를 담는다")
    void returnsEligibleCandidate() {
        ad("a", 3, 10_000, 30);

        assertThat(find()).containsExactly(
                new Candidate("cmp-a", 1, "cr-a", 3, 10_000, 30, "https://media.example/cr-a.mp4"));
    }

    @Test
    @DisplayName("ACTIVE가 아닌 캠페인과 미승인, 비활성 소재는 빠진다")
    void excludesInactiveCampaignAndCreative() {
        ad("ok", 1, 100, 30);
        ad("paused", 1, 100, 30);
        ad("draft", 1, 100, 30);
        ad("ended", 1, 100, 30);
        ad("unapproved", 1, 100, 30);
        ad("disabled", 1, 100, 30);
        update("UPDATE campaign SET status = 'PAUSED' WHERE campaign_id = 'cmp-paused'");
        update("UPDATE campaign SET status = 'DRAFT' WHERE campaign_id = 'cmp-draft'");
        update("UPDATE campaign SET status = 'ENDED' WHERE campaign_id = 'cmp-ended'");
        update("UPDATE creative SET approved = FALSE WHERE creative_id = 'cr-unapproved'");
        update("UPDATE creative SET enabled = FALSE WHERE creative_id = 'cr-disabled'");

        assertThat(creativeIds()).containsExactly("cr-ok");
    }

    @Test
    @DisplayName("starts_at이 결정 시각이면 포함하고 ends_at이 결정 시각이면 뺀다")
    void appliesHalfOpenCampaignPeriod() {
        ad("starts", 1, 100, 30);
        ad("ends", 1, 100, 30);
        ad("future", 1, 100, 30);
        setTime("starts_at", "cmp-starts", decidedAt);
        setTime("ends_at", "cmp-ends", decidedAt);
        setTime("starts_at", "cmp-future", decidedAt.plus(1, ChronoUnit.MICROS));

        assertThat(creativeIds()).containsExactly("cr-starts");
    }

    @Test
    @DisplayName("지면이나 기기가 정책과 맞지 않으면 빠진다")
    void excludesPlacementAndDeviceMismatch() {
        ad("match", 1, 100, 30);
        ad("placement", 1, 100, 30);
        ad("device", 1, 100, 30);
        newPolicy("cmp-match", "{pl-0,pl-1}", "{MOBILE,CTV}");
        newPolicy("cmp-placement", "{pl-2}", "{}");
        newPolicy("cmp-device", "{}", "{MOBILE}");

        assertThat(creativeIds()).containsExactly("cr-match");
    }

    @Test
    @DisplayName("단가와 대상은 campaign.version의 정책을 쓴다")
    void usesPolicyOfCurrentVersion() {
        ad("a", 1, 100, 30);
        update("""
                INSERT INTO campaign_policy (campaign_id, version, cpm_krw, placement_ids, device_types)
                VALUES ('cmp-a', 2, 200, '{}', '{}'), ('cmp-a', 3, 300, '{pl-2}', '{}')
                """);
        update("UPDATE campaign SET version = 2 WHERE campaign_id = 'cmp-a'");

        assertThat(find()).extracting(Candidate::campaignVersion, Candidate::cpmKrw)
                .containsExactly(tuple(2L, 200L));
    }

    @Test
    @DisplayName("priority, CPM 내림차순, creativeId의 코드값 오름차순으로 정렬한다")
    void ordersByPriorityCpmAndCreativeId() {
        ad("z", 2, 100, 10);
        ad("y", 1, 900, 10);
        fixtures.campaign("cmp-same", 1, 500);
        List.of("cr_A", "cr-a", "cr-B", "cr.c", "cr:d")
                .forEach(id -> fixtures.creative(id, "cmp-same", 10));

        assertThat(creativeIds())
                .containsExactly("cr-z", "cr-y", "cr-B", "cr-a", "cr.c", "cr:d", "cr_A");
    }

    @Test
    @DisplayName("정렬한 뒤 앞의 100건만 돌려준다")
    void limitsToHundredAfterSorting() {
        fixtures.campaign("cmp-low", 1, 100);
        IntStream.range(0, 100).forEach(i -> fixtures.creative("cr-%03d".formatted(i), "cmp-low", 10));
        ad("top", 2, 100, 10);

        List<String> ids = creativeIds();

        assertThat(ids).hasSize(100).startsWith("cr-top", "cr-000").endsWith("cr-098");
    }

    /** cmp-{name} 캠페인과 cr-{name} 소재 하나를 넣는다. */
    private void ad(String name, int priority, long cpmKrw, int durationSec) {
        fixtures.campaign("cmp-" + name, priority, cpmKrw);
        fixtures.creative("cr-" + name, "cmp-" + name, durationSec);
    }

    /** 정책은 고칠 수 없으므로 2번 버전을 추가해 현재 버전으로 만든다. */
    private void newPolicy(String campaignId, String placementIds, String deviceTypes) {
        update("INSERT INTO campaign_policy VALUES ('%s', 2, 100, '%s', '%s')"
                .formatted(campaignId, placementIds, deviceTypes));
        update("UPDATE campaign SET version = 2 WHERE campaign_id = '%s'".formatted(campaignId));
    }

    private List<Candidate> find() {
        return repository.findEligible(Deadline.after(Duration.ofSeconds(5)), PLACEMENT, DEVICE, decidedAt);
    }

    private List<String> creativeIds() {
        return find().stream().map(Candidate::creativeId).toList();
    }

    private void update(String sql) {
        jdbc.sql(sql).update();
    }

    private void setTime(String column, String campaignId, Instant time) {
        jdbc.sql("UPDATE campaign SET " + column + " = :time WHERE campaign_id = :id")
                .param("time", time.atOffset(ZoneOffset.UTC))
                .param("id", campaignId)
                .update();
    }
}
