package com.adlab.tracking;

import static com.adlab.tracking.TrackingTestData.DECIDED_AT;
import static com.adlab.tracking.TrackingTestData.at;
import static com.adlab.tracking.TrackingTestData.count;
import static com.adlab.tracking.TrackingTestData.event;
import static com.adlab.tracking.TrackingTestData.runTogether;
import static com.adlab.tracking.TrackingTestData.servedAd;
import static com.adlab.tracking.TrackingTestData.state;
import static com.adlab.tracking.domain.AdEventType.IMPRESSION;
import static com.adlab.tracking.domain.AdEventType.START;
import static com.adlab.tracking.domain.Disposition.BUSINESS_DUPLICATE;
import static com.adlab.tracking.domain.Disposition.CHARGED;
import static com.adlab.tracking.domain.Disposition.DUPLICATE;
import static com.adlab.tracking.domain.Disposition.METRIC_ONLY;
import static com.adlab.tracking.domain.Disposition.PENDING_MATCH;
import static com.adlab.tracking.domain.Disposition.QUARANTINED;
import static com.adlab.tracking.domain.Disposition.REPLAYED;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.doAnswer;

import com.adlab.support.IntegrationTest;
import com.adlab.tracking.application.EventBatchProcessor;
import com.adlab.tracking.application.EventBatchProcessor.Input;
import com.adlab.tracking.application.EventProcessor;
import com.adlab.tracking.application.PendingReplayer;
import com.adlab.tracking.domain.AcceptedEvent;
import com.adlab.tracking.domain.Disposition;
import com.adlab.tracking.domain.ReceiptPosition;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import javax.sql.DataSource;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

@IntegrationTest
@Timeout(60)
class EventBatchProcessorTest {

    @Autowired
    EventProcessor processor;

    @Autowired
    EventBatchProcessor batchProcessor;

    @Autowired
    PendingReplayer replayer;

    @Autowired
    PlatformTransactionManager transactionManager;

    @Autowired
    JdbcClient jdbc;

    @MockitoSpyBean
    DataSource dataSource;

    @Test
    @DisplayName("미래 시각과 재생 구간 밖의 IMPRESSION은 같은 노출의 뒤 정상 이벤트를 막지 않는다")
    void terminalEventsDoNotBlock() {
        servedAd(jdbc, "imp-1", DECIDED_AT, 10_000);
        List<Disposition> results = batchProcessor.process(List.of(
                Input.of(event("e-future", "imp-1", IMPRESSION, DECIDED_AT.plusSeconds(60), DECIDED_AT), at(0)),
                Input.of(event("e-outside", "imp-1", IMPRESSION,
                        DECIDED_AT.minusSeconds(60), DECIDED_AT), at(1)),
                Input.of(event("e-ok", "imp-1", IMPRESSION), at(2))));

        assertThat(results).containsExactly(QUARANTINED, QUARANTINED, CHARGED);
        assertThat(jdbc.sql("SELECT event_id FROM impression_event").query(String.class).list())
                .containsExactly("e-ok");
        assertThat(count(jdbc, "ledger")).isOne();
    }

    @Test
    @DisplayName("지원하지 않는 정책은 원장과 노출 이벤트에 아무것도 남기지 않는다")
    void unsupportedPolicyLeavesNothing() {
        servedAd(jdbc, "imp-1", DECIDED_AT, 10_000, "CPM_V9");
        List<Disposition> results = batchProcessor.process(List.of(
                Input.of(event("e-1", "imp-1", IMPRESSION), at(0)),
                Input.of(event("e-2", "imp-1", IMPRESSION), at(1))));

        assertThat(results).containsExactly(QUARANTINED, QUARANTINED);
        assertThat(count(jdbc, "ledger")).isZero();
        assertThat(count(jdbc, "impression_event")).isZero();
    }

    @Test
    @DisplayName("해석 불가 메시지가 묶음 가운데 있어도 앞뒤를 모두 과금한다")
    void unreadableInTheMiddle() {
        servedAd(jdbc, "imp-1", DECIDED_AT, 10_000);
        servedAd(jdbc, "imp-2", DECIDED_AT, 10_000);
        List<Disposition> results = batchProcessor.process(List.of(
                Input.of(event("e-1", "imp-1", IMPRESSION), at(0)),
                Input.invalid("x".getBytes(UTF_8), "INVALID_JSON", at(1)),
                Input.of(event("e-2", "imp-2", IMPRESSION), at(2))));

        assertThat(results).containsExactly(CHARGED, QUARANTINED, CHARGED);
        assertThat(count(jdbc, "ledger")).isEqualTo(2);
    }

    @Test
    @DisplayName("커밋 뒤 offset을 커밋하지 못해 같은 묶음이 다시 와도 원장과 분류는 그대로다")
    void redeliveryChangesNothing() {
        servedAd(jdbc, "imp-1", DECIDED_AT, 10_000);
        List<Input> inputs = List.of(
                Input.of(event("e-1", "imp-1", IMPRESSION), at(0)),
                Input.of(event("e-1", "imp-1", IMPRESSION), at(1)),
                Input.of(event("e-2", "imp-1", START), at(2)),
                Input.invalid(null, "NULL_VALUE", at(3)),
                Input.of(event("e-3", "imp-9", IMPRESSION), at(4)));
        assertThat(batchProcessor.process(inputs))
                .containsExactly(CHARGED, DUPLICATE, METRIC_ONLY, QUARANTINED, PENDING_MATCH);
        List<String> before = snapshot();

        assertThat(batchProcessor.process(inputs)).containsOnly(REPLAYED);
        assertThat(snapshot()).isEqualTo(before);
    }

    @Test
    @DisplayName("이벤트 50건 묶음의 SQL 실행 횟수는 12회를 넘지 않는다")
    void statementCountDoesNotGrow() throws Exception {
        for (int i = 0; i < 20; i++) {
            servedAd(jdbc, "imp-" + i, DECIDED_AT, 10_000);
        }
        // 이미 있는 ID와 이미 있는 과금도 섞어 조회 SQL까지 모두 지나게 한다
        processor.process(event("e-0", "imp-0", IMPRESSION), at(1_000));
        List<Input> inputs = IntStream.range(0, 50)
                .mapToObj(i -> Input.of(
                        event("e-" + i, "imp-" + (i % 25), i % 3 == 0 ? START : IMPRESSION), at(i)))
                .toList();
        AtomicInteger executions = countStatements();

        batchProcessor.process(inputs);

        assertThat(executions.get()).isPositive().isLessThanOrEqualTo(12);
        assertThat(count(jdbc, "event_receipt")).isEqualTo(51);
    }

    @RepeatedTest(10)
    @DisplayName("같은 ID와 같은 노출을 역순으로 담은 묶음 두 개를 동시에 처리해도 불변식이 지켜진다")
    void reversedBatchesConcurrently() throws Exception {
        for (int i = 0; i < 20; i++) {
            servedAd(jdbc, "imp-" + i, DECIDED_AT, 10_000);
        }
        List<AcceptedEvent> events = IntStream.range(0, 60)
                .mapToObj(i -> event("e-" + i, "imp-" + (i % 20), i < 40 ? IMPRESSION : START))
                .toList();
        List<AcceptedEvent> reversed = new ArrayList<>(events);
        Collections.reverse(reversed);
        List<List<AcceptedEvent>> batches = List.of(events, reversed);

        runTogether(2, worker -> () -> batchProcessor.process(IntStream.range(0, 60)
                .mapToObj(i -> Input.of(batches.get(worker).get(i), at(worker * 100 + i)))
                .toList()));

        assertThat(count(jdbc, "event_identity")).isEqualTo(60);
        assertThat(count(jdbc, "event_receipt")).isEqualTo(120);
        assertInvariants();
        assertThat(count(jdbc, "ledger")).isEqualTo(20);
        assertThat(count(jdbc, "impression_event")).isEqualTo(40);
    }

    @Test
    @DisplayName("다른 트랜잭션이 같은 위치를 먼저 처리하면 묶음은 롤백되고 아무것도 남기지 않는다")
    void losesSamePosition() throws Exception {
        servedAd(jdbc, "imp-1", DECIDED_AT, 10_000);
        servedAd(jdbc, "imp-2", DECIDED_AT, 10_000);
        List<Input> winner = List.of(Input.of(event("e-win", "imp-1", IMPRESSION), at(0)),
                Input.of(event("e-win-2", "imp-1", START), at(1)));
        List<Input> loser = List.of(Input.of(event("e-lose", "imp-2", IMPRESSION), at(0)),
                Input.of(event("e-lose-2", "imp-2", START), at(1)));

        Future<List<Disposition>> lost = whileUncommitted(
                () -> batchProcessor.process(winner), () -> batchProcessor.process(loser));

        assertThat(lost).failsWithin(30, TimeUnit.SECONDS)
                .withThrowableThat().havingCause().isInstanceOf(IllegalStateException.class);
        assertThat(jdbc.sql("SELECT event_id FROM event_identity").query(String.class).list())
                .containsExactlyInAnyOrder("e-win", "e-win-2");
        assertThat(jdbc.sql("SELECT impression_id FROM ledger").query(String.class).list())
                .containsExactly("imp-1");
        assertThat(count(jdbc, "impression_event")).isEqualTo(2);
        assertThat(batchProcessor.process(loser)).containsOnly(REPLAYED);
        assertInvariants();
    }

    @RepeatedTest(10)
    @DisplayName("같은 위치를 담은 묶음 두 개를 동시에 처리하면 진 쪽의 흔적이 없다")
    void samePositionConcurrently() throws Exception {
        servedAd(jdbc, "imp-0", DECIDED_AT, 10_000);
        servedAd(jdbc, "imp-1", DECIDED_AT, 10_000);

        runTogether(2, worker -> () -> {
            List<Input> inputs = List.of(
                    Input.of(event("e-" + worker, "imp-" + worker, IMPRESSION), at(0)),
                    Input.of(event("s-" + worker, "imp-" + worker, START), at(1)));
            try {
                return batchProcessor.process(inputs);
            } catch (IllegalStateException e) {
                return List.of(REPLAYED);
            }
        });

        assertThat(count(jdbc, "event_receipt")).isEqualTo(2);
        assertThat(count(jdbc, "event_identity")).isEqualTo(2);
        assertThat(count(jdbc, "impression_event")).isEqualTo(2);
        assertThat(count(jdbc, "ledger")).isOne();
        assertInvariants();
    }

    @Test
    @DisplayName("한 건 처리가 먼저 선점한 ID를 다른 내용으로 담은 묶음은 커밋을 기다려 PAYLOAD_CONFLICT가 된다")
    void conflictsWithUncommittedSync() throws Exception {
        servedAd(jdbc, "imp-1", DECIDED_AT, 10_000);
        AcceptedEvent winner = event("e-1", "imp-1", IMPRESSION);
        AcceptedEvent loser = event("e-1", "imp-1", START);

        Future<List<Disposition>> result = whileUncommitted(
                () -> processor.process(winner, new ReceiptPosition("sync", 0, 1)),
                () -> batchProcessor.process(List.of(Input.of(loser, at(0)),
                        Input.of(event("e-2", "imp-1", START), at(1)))));

        assertThat(result.get(30, TimeUnit.SECONDS)).containsExactly(QUARANTINED, METRIC_ONLY);
        assertConflictKept(winner, loser, "test-log");
    }

    @Test
    @DisplayName("묶음이 먼저 선점한 ID를 다른 내용으로 받은 한 건 처리는 PAYLOAD_CONFLICT가 된다")
    void syncConflictsWithUncommittedBatch() throws Exception {
        servedAd(jdbc, "imp-1", DECIDED_AT, 10_000);
        AcceptedEvent winner = event("e-1", "imp-1", IMPRESSION);
        AcceptedEvent loser = event("e-1", "imp-1", START);

        Future<Disposition> result = whileUncommitted(
                () -> batchProcessor.process(List.of(Input.of(winner, at(0)),
                        Input.of(event("e-2", "imp-1", START), at(1)))),
                () -> processor.process(loser, new ReceiptPosition("sync", 0, 1)));

        assertThat(result.get(30, TimeUnit.SECONDS)).isEqualTo(QUARANTINED);
        assertConflictKept(winner, loser, "sync");
    }

    @RepeatedTest(20)
    @DisplayName("묶음과 미매칭 재처리가 같은 노출을 과금해도 원장은 1건이고 원래 수신 기록은 그대로다")
    void batchAndReplayer() throws Exception {
        processor.process(event("e-pending", "imp-1", IMPRESSION), at(0));
        servedAd(jdbc, "imp-1", DECIDED_AT, 10_000);

        runTogether(2, i -> i == 0
                ? () -> (Object) replayer.replay(1)
                : () -> batchProcessor.process(List.of(Input.of(event("e-new", "imp-1", IMPRESSION), at(1)),
                        Input.of(event("e-start", "imp-1", START), at(2)))));

        assertThat(count(jdbc, "ledger")).isOne();
        assertThat(jdbc.sql("SELECT state FROM event_identity WHERE type = 'IMPRESSION'").query(String.class).list())
                .containsExactlyInAnyOrder(CHARGED.name(), BUSINESS_DUPLICATE.name());
        assertThat(jdbc.sql("SELECT disposition FROM event_receipt WHERE log_offset = 0")
                .query(String.class).single()).isEqualTo(PENDING_MATCH.name());
        assertInvariants();
    }

    /**
     * {@code first}를 실행하고 커밋하지 않은 채로 {@code second}를 시작한다. {@code second}가 잠금을 기다리는
     * 것을 확인한 뒤 커밋한다.
     */
    private <T> Future<T> whileUncommitted(Runnable first, java.util.concurrent.Callable<T> second) throws Exception {
        CountDownLatch written = new CountDownLatch(1);
        CountDownLatch commit = new CountDownLatch(1);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<?> holder = executor.submit(() -> new TransactionTemplate(transactionManager)
                    .executeWithoutResult(status -> {
                        first.run();
                        written.countDown();
                        awaitUnchecked(commit);
                    }));
            assertThat(written.await(10, TimeUnit.SECONDS)).isTrue();
            Future<T> result = executor.submit(second);
            await().atMost(10, TimeUnit.SECONDS).until(() -> jdbc.sql("""
                            SELECT count(*) FROM pg_stat_activity
                            WHERE datname = current_database() AND wait_event_type = 'Lock'
                            """)
                    .query(Long.class).single() > 0);
            commit.countDown();
            holder.get(10, TimeUnit.SECONDS);
            return result;
        } finally {
            commit.countDown();
            executor.shutdown();
        }
    }

    private static void awaitUnchecked(CountDownLatch latch) {
        try {
            latch.await(30, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    private void assertConflictKept(AcceptedEvent winner, AcceptedEvent loser, String loserLog) {
        assertThat(jdbc.sql("SELECT payload_hash FROM event_identity WHERE event_id = 'e-1'")
                .query(String.class).single()).isEqualTo(winner.payloadHash());
        assertThat(state(jdbc, "e-1")).isEqualTo(CHARGED.name());
        assertThat(jdbc.sql("""
                        SELECT convert_from(raw_payload, 'UTF8') FROM event_receipt
                        WHERE source_log = :log AND reason = 'PAYLOAD_CONFLICT'
                        """)
                .param("log", loserLog)
                .query(String.class).single()).isEqualTo(loser.canonicalPayload());
        assertInvariants();
    }

    // 노출당 과금 1건, 금액과 정책은 스냅샷과 같고, 업무일과 노출 이벤트의 주인은 CHARGED 이벤트다
    private void assertInvariants() {
        assertThat(jdbc.sql("""
                        SELECT count(*) - count(DISTINCT impression_id) FROM ledger WHERE entry_type = 'CHARGE'
                        """).query(Long.class).single()).isZero();
        assertThat(jdbc.sql("""
                        SELECT count(*) FROM ledger l
                        LEFT JOIN served_ad s ON s.impression_id = l.impression_id
                        LEFT JOIN event_identity i
                               ON i.impression_id = l.impression_id AND i.state = 'CHARGED'
                        LEFT JOIN impression_event e
                               ON e.impression_id = l.impression_id AND e.type = 'IMPRESSION'
                        WHERE l.amount_milli_krw IS DISTINCT FROM s.cpm_krw
                           OR l.billing_policy IS DISTINCT FROM s.billing_policy
                           OR l.business_date IS DISTINCT FROM (i.occurred_at AT TIME ZONE 'Asia/Seoul')::date
                           OR e.event_id IS DISTINCT FROM i.event_id
                        """).query(Long.class).single()).isZero();
        assertThat(jdbc.sql("SELECT count(*) FROM event_identity WHERE state = 'CHARGED'")
                .query(Long.class).single()).isEqualTo(count(jdbc, "ledger"));
        assertThat(jdbc.sql("""
                        SELECT count(*) - count(DISTINCT (source_log, partition_no, log_offset)) FROM event_receipt
                        """).query(Long.class).single()).isZero();
    }

    private List<String> snapshot() {
        return jdbc.sql("""
                        SELECT r::text FROM event_receipt r
                        UNION ALL SELECT i::text FROM event_identity i
                        UNION ALL SELECT e::text FROM impression_event e
                        UNION ALL SELECT l::text FROM ledger l
                        ORDER BY 1
                        """).query(String.class).list();
    }

    // 이 뒤에 빌려 간 연결에서 실행한 SQL을 센다
    private AtomicInteger countStatements() throws Exception {
        AtomicInteger executions = new AtomicInteger();
        doAnswer(call -> proxy(Connection.class, call.callRealMethod(), executions))
                .when(dataSource).getConnection();
        return executions;
    }

    private static <T> T proxy(Class<T> type, Object target, AtomicInteger executions) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type},
                (self, method, args) -> {
                    if (Statement.class.isAssignableFrom(type) && method.getName().startsWith("execute")) {
                        executions.incrementAndGet();
                    }
                    Object result = invoke(method, target, args);
                    Class<?> returned = method.getReturnType();
                    return result != null && Statement.class.isAssignableFrom(returned)
                            ? proxy(returned, result, executions)
                            : result;
                }));
    }

    private static Object invoke(Method method, Object target, Object[] args) throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }
}
