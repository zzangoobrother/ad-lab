package com.adlab.tracking;

import com.adlab.tracking.domain.AcceptedEvent;
import com.adlab.tracking.domain.AdEventType;
import com.adlab.tracking.domain.ReceiptPosition;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import org.springframework.jdbc.core.simple.JdbcClient;

/** 이벤트 처리 테스트가 함께 쓰는 결정 스냅샷, 이벤트, 조회 도구. */
public final class TrackingTestData {

    static final Instant DECIDED_AT = Instant.parse("2027-01-05T03:00:00Z");

    private TrackingTestData() {
    }

    /** 결정 1건과 광고 1개. 재생 허용 시간은 15분이다. */
    public static void servedAd(JdbcClient jdbc, String impressionId, Instant decidedAt, long cpmKrw) {
        servedAd(jdbc, impressionId, decidedAt, cpmKrw, "CPM_V1");
    }

    public static void servedAd(JdbcClient jdbc, String impressionId, Instant decidedAt, long cpmKrw,
            String billingPolicy) {
        jdbc.sql("""
                        INSERT INTO ad_decision (decision_id, session_id, break_id, fingerprint, outcome, reason,
                                                 decided_at, play_until, receive_until, remaining_sec, fallback,
                                                 signing_key_id)
                        VALUES (:decisionId, :sessionId, 'brk-1', 'fp', 'FILLED', NULL,
                                :decidedAt, :playUntil, :receiveUntil, 0, NULL, 'k1')
                        """)
                .param("decisionId", "dec-" + impressionId)
                .param("sessionId", "ses-" + impressionId)
                .param("decidedAt", decidedAt.atOffset(ZoneOffset.UTC))
                .param("playUntil", decidedAt.plus(Duration.ofMinutes(15)).atOffset(ZoneOffset.UTC))
                .param("receiveUntil", decidedAt.plus(Duration.ofDays(7)).atOffset(ZoneOffset.UTC))
                .update();
        jdbc.sql("""
                        INSERT INTO served_ad (impression_id, decision_id, slot_index, source, campaign_ref,
                                               creative_ref, cpm_krw, currency, billing_policy, media_ref,
                                               duration_sec)
                        VALUES (:impressionId, :decisionId, 0, 'DIRECT', 'cmp-1', 'cr-1', :cpmKrw, 'KRW',
                                :billingPolicy, 'https://media.example/cr-1.mp4', 30)
                        """)
                .param("impressionId", impressionId)
                .param("decisionId", "dec-" + impressionId)
                .param("cpmKrw", cpmKrw)
                .param("billingPolicy", billingPolicy)
                .update();
    }

    /** 결정 3초 뒤에 발생하고 그 1초 뒤에 받은 이벤트. */
    static AcceptedEvent event(String eventId, String impressionId, AdEventType type) {
        return event(eventId, impressionId, type, DECIDED_AT.plusSeconds(3), DECIDED_AT.plusSeconds(4));
    }

    static AcceptedEvent event(String eventId, String impressionId, AdEventType type,
            Instant occurredAt, Instant receivedAt) {
        return new AcceptedEvent(1, "pub-1", eventId, impressionId, type, occurredAt, receivedAt);
    }

    static ReceiptPosition at(long offset) {
        return new ReceiptPosition("test-log", 0, offset);
    }

    public static long count(JdbcClient jdbc, String table) {
        return jdbc.sql("SELECT count(*) FROM " + table).query(Long.class).single();
    }

    public static String state(JdbcClient jdbc, String eventId) {
        return jdbc.sql("SELECT state FROM event_identity WHERE publisher_id = 'pub-1' AND event_id = :eventId")
                .param("eventId", eventId)
                .query(String.class)
                .single();
    }

    /** 작업들을 모두 준비시킨 뒤 한꺼번에 출발시키고 결과를 모은다. 예외는 그대로 테스트 실패가 된다. */
    static <T> List<T> runTogether(int threads, java.util.function.IntFunction<Callable<T>> task) throws Exception {
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        try (ExecutorService executor = Executors.newFixedThreadPool(threads)) {
            List<Future<T>> futures = IntStream.range(0, threads)
                    .mapToObj(i -> executor.submit(() -> {
                        ready.countDown();
                        start.await();
                        return task.apply(i).call();
                    }))
                    .toList();
            ready.await(10, TimeUnit.SECONDS);
            start.countDown();
            List<T> results = new java.util.ArrayList<>();
            for (Future<T> future : futures) {
                results.add(future.get(30, TimeUnit.SECONDS));
            }
            return results;
        }
    }
}
