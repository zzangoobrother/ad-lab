package com.adlab.tracking;

import static com.adlab.tracking.TrackingTestData.DECIDED_AT;
import static com.adlab.tracking.TrackingTestData.at;
import static com.adlab.tracking.TrackingTestData.count;
import static com.adlab.tracking.TrackingTestData.event;
import static com.adlab.tracking.TrackingTestData.runTogether;
import static com.adlab.tracking.TrackingTestData.servedAd;
import static com.adlab.tracking.domain.AdEventType.IMPRESSION;
import static com.adlab.tracking.domain.Disposition.BUSINESS_DUPLICATE;
import static com.adlab.tracking.domain.Disposition.CHARGED;
import static com.adlab.tracking.domain.Disposition.DUPLICATE;
import static com.adlab.tracking.domain.Disposition.REPLAYED;
import static java.util.Collections.frequency;
import static org.assertj.core.api.Assertions.assertThat;

import com.adlab.support.IntegrationTest;
import com.adlab.tracking.application.EventProcessor;
import com.adlab.tracking.application.PendingReplayer;
import com.adlab.tracking.domain.Disposition;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;

@IntegrationTest
class EventProcessorConcurrencyTest {

    private static final int THREADS = 20;

    @Autowired
    EventProcessor processor;

    @Autowired
    PendingReplayer replayer;

    @Autowired
    JdbcClient jdbc;

    @RepeatedTest(3)
    @DisplayName("같은 노출을 다른 이벤트 ID 20개로 동시에 처리해도 원장은 1건이다")
    void chargesOnceAcrossEventIds() throws Exception {
        servedAd(jdbc, "imp-1", DECIDED_AT, 10_000);

        List<Disposition> results = runTogether(THREADS,
                i -> () -> processor.process(event("e-" + i, "imp-1", IMPRESSION), at(i)));

        assertThat(frequency(results, CHARGED)).isEqualTo(1);
        assertThat(frequency(results, BUSINESS_DUPLICATE)).isEqualTo(THREADS - 1);
        assertThat(count(jdbc, "ledger")).isOne();
        assertThat(count(jdbc, "event_receipt")).isEqualTo(THREADS);
    }

    @RepeatedTest(3)
    @DisplayName("같은 이벤트 ID를 다른 위치 20개에서 동시에 처리해도 원장은 1건이다")
    void chargesOnceAcrossPositions() throws Exception {
        servedAd(jdbc, "imp-1", DECIDED_AT, 10_000);

        List<Disposition> results = runTogether(THREADS,
                i -> () -> processor.process(event("e-1", "imp-1", IMPRESSION), at(i)));

        assertThat(frequency(results, CHARGED)).isEqualTo(1);
        assertThat(frequency(results, DUPLICATE)).isEqualTo(THREADS - 1);
        assertThat(count(jdbc, "ledger")).isOne();
        assertThat(count(jdbc, "event_identity")).isOne();
    }

    @RepeatedTest(3)
    @DisplayName("같은 위치를 동시에 처리하면 예외 없이 하나만 처리하고 나머지는 REPLAYED다")
    void handlesSamePositionConcurrently() throws Exception {
        servedAd(jdbc, "imp-1", DECIDED_AT, 10_000);

        List<Disposition> results = runTogether(THREADS,
                i -> () -> processor.process(event("e-1", "imp-1", IMPRESSION), at(0)));

        assertThat(frequency(results, CHARGED)).isEqualTo(1);
        assertThat(frequency(results, REPLAYED)).isEqualTo(THREADS - 1);
        assertThat(count(jdbc, "ledger")).isOne();
        assertThat(count(jdbc, "event_receipt")).isOne();
    }

    @RepeatedTest(3)
    @DisplayName("같은 위치를 서로 다른 이벤트 ID로 동시에 처리하면 REPLAYED가 된 쪽의 기록은 남지 않는다")
    void rollsBackLoserOfSamePosition() throws Exception {
        servedAd(jdbc, "imp-1", DECIDED_AT, 10_000);

        List<Disposition> results = runTogether(THREADS,
                i -> () -> processor.process(event("e-" + i, "imp-1", IMPRESSION), at(0)));

        assertThat(frequency(results, CHARGED)).isEqualTo(1);
        assertThat(frequency(results, REPLAYED)).isEqualTo(THREADS - 1);
        assertThat(count(jdbc, "event_identity")).isOne();
        assertThat(count(jdbc, "event_receipt")).isOne();
    }

    @Timeout(30)
    @RepeatedTest(20)
    @DisplayName("미매칭 재처리와 같은 노출의 새 IMPRESSION 처리가 겹쳐도 한 번만 과금한다")
    void chargesOnceBetweenReplayAndNewEvent() throws Exception {
        processor.process(event("e-pending", "imp-1", IMPRESSION), at(0));
        servedAd(jdbc, "imp-1", DECIDED_AT, 10_000);

        runTogether(2, i -> i == 0
                ? () -> (Object) replayer.replay(1)
                : () -> processor.process(event("e-new", "imp-1", IMPRESSION), at(1)));

        assertThat(count(jdbc, "ledger")).isOne();
        assertThat(count(jdbc, "impression_event")).isOne();
        assertThat(jdbc.sql("SELECT state FROM event_identity").query(String.class).list())
                .containsExactlyInAnyOrder("CHARGED", "BUSINESS_DUPLICATE");
    }
}
