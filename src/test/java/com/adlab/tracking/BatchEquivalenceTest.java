package com.adlab.tracking;

import static com.adlab.tracking.TrackingTestData.DECIDED_AT;
import static com.adlab.tracking.TrackingTestData.event;
import static com.adlab.tracking.TrackingTestData.servedAd;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

import com.adlab.support.IntegrationTest;
import com.adlab.tracking.application.EventBatchProcessor;
import com.adlab.tracking.application.EventBatchProcessor.Input;
import com.adlab.tracking.application.EventProcessor;
import com.adlab.tracking.domain.AcceptedEvent;
import com.adlab.tracking.domain.AdEventType;
import com.adlab.tracking.domain.Disposition;
import com.adlab.tracking.domain.ReceiptPosition;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;

/** 고정된 상태에서는 묶음 처리의 결과가 한 건씩 처리한 결과와 같다. */
@IntegrationTest
class BatchEquivalenceTest {

    private static final int EVENTS = 300;
    // 업무 시간대(서울)의 자정 2분 전. 같은 노출의 이벤트가 업무일을 넘나든다
    private static final Instant NEAR_MIDNIGHT = Instant.parse("2027-01-05T14:58:00Z");

    @Autowired
    EventProcessor processor;

    @Autowired
    EventBatchProcessor batchProcessor;

    @Autowired
    JdbcClient jdbc;

    private record Outcome(List<Disposition> dispositions, List<String> receipts, List<String> identities,
            List<String> impressionEvents, List<String> ledger) {
    }

    @ParameterizedTest
    @ValueSource(longs = {1, 2, 3, 4, 5})
    @DisplayName("무작위 이벤트 목록을 어떤 묶음 크기로 처리해도 모든 표가 한 건씩 처리한 결과와 같다")
    void matchesOneByOne(long seed) {
        List<Input> inputs = generate(new Random(seed));
        seedState();
        List<Disposition> expectedDispositions = inputs.stream().map(this::processOne).toList();
        Outcome expected = outcome(expectedDispositions);
        assertEveryClassification(expected);

        for (int size : new int[] {2, 7, 50, inputs.size()}) {
            truncate();
            seedState();
            List<Disposition> actual = new ArrayList<>();
            for (int from = 0; from < inputs.size(); from += size) {
                actual.addAll(batchProcessor.process(inputs.subList(from, Math.min(from + size, inputs.size()))));
            }
            assertThat(outcome(actual)).as("묶음 크기 %d", size).isEqualTo(expected);
        }
    }

    private Disposition processOne(Input input) {
        if (input.event() != null) {
            return processor.process(input.event(), input.position());
        }
        boolean replayed = jdbc.sql("""
                        SELECT EXISTS (SELECT 1 FROM event_receipt WHERE source_log = :log AND partition_no = :partition
                                                                  AND log_offset = :offset)
                        """)
                .param("log", input.position().sourceLog())
                .param("partition", input.position().partition())
                .param("offset", input.position().offset())
                .query(Boolean.class)
                .single();
        processor.quarantineRaw(input.raw(), input.reason(), input.position());
        return replayed ? Disposition.REPLAYED : Disposition.QUARANTINED;
    }

    private List<Input> generate(Random random) {
        List<Input> inputs = new ArrayList<>();
        List<AcceptedEvent> sent = new ArrayList<>();
        for (int i = 0; i < EVENTS; i++) {
            // 일부는 앞에서 쓴 위치를 다시 쓰고, 일부는 시작 상태가 이미 처리한 위치(1000번대)를 쓴다
            int roll = random.nextInt(100);
            long offset = roll < 4 && i > 0 ? random.nextInt(i) : roll < 8 ? 1_000 + random.nextInt(5) : i;
            ReceiptPosition position = new ReceiptPosition("test-log", random.nextInt(2), offset);
            if (random.nextInt(100) < 5) {
                byte[] raw = random.nextBoolean() ? ("broken-" + i).getBytes(UTF_8) : null;
                String reason = random.nextBoolean() ? "INVALID_JSON" : "NUL\u0000REASON";
                inputs.add(Input.invalid(raw, reason, position));
                continue;
            }
            AcceptedEvent next;
            int kind = random.nextInt(100);
            if (kind < 12 && !sent.isEmpty()) {
                // 재전송: 내용은 같고 받은 시각만 다르다
                AcceptedEvent old = sent.get(random.nextInt(sent.size()));
                next = event(old.eventId(), old.impressionId(), old.type(), old.occurredAt(),
                        old.receivedAt().plusSeconds(random.nextInt(3)));
            } else if (kind < 18 && !sent.isEmpty()) {
                // 같은 ID, 다른 내용
                next = randomEvent(random, sent.get(random.nextInt(sent.size())).eventId());
            } else if (kind < 22) {
                // 시작 상태에 이미 있는 ID
                next = randomEvent(random, "e-old-" + random.nextInt(4));
            } else {
                next = randomEvent(random, "e-" + i);
            }
            sent.add(next);
            inputs.add(Input.of(next, position));
        }
        return inputs;
    }

    private AcceptedEvent randomEvent(Random random, String eventId) {
        int impression = random.nextInt(24);
        AdEventType type = random.nextInt(100) < 55
                ? AdEventType.IMPRESSION : AdEventType.values()[random.nextInt(AdEventType.values().length)];
        Instant decidedAt = decidedAt(impression);
        int timing = random.nextInt(100);
        Instant occurredAt = decidedAt.plusSeconds(random.nextInt(400));
        Instant receivedAt = occurredAt.plusSeconds(1);
        if (timing < 6) {
            receivedAt = occurredAt.minusSeconds(6);
        } else if (timing < 9) {
            receivedAt = occurredAt.minusSeconds(5);
        } else if (timing < 13) {
            occurredAt = decidedAt.minusSeconds(6);
            receivedAt = occurredAt.plusSeconds(1);
        } else if (timing < 17) {
            occurredAt = decidedAt.plusSeconds(15 * 60 + 6);
            receivedAt = occurredAt.plusSeconds(1);
        }
        return event(eventId, "imp-" + impression, type, occurredAt, receivedAt);
    }

    private static Instant decidedAt(int impression) {
        return impression < 6 ? NEAR_MIDNIGHT : DECIDED_AT;
    }

    /**
     * 노출 0~14는 정상, 15~16은 미지원 정책, 17~18은 금액이 다른 기존 과금, 19는 같은 기존 과금,
     * 20~23은 결정이 없다. 이미 처리한 식별 정보와 수신 위치도 둔다.
     */
    private void seedState() {
        for (int i = 0; i < 20; i++) {
            servedAd(jdbc, "imp-" + i, decidedAt(i), 10_000 + i, i == 15 || i == 16 ? "CPM_V9" : "CPM_V1");
        }
        for (int i = 17; i < 20; i++) {
            jdbc.sql("""
                            INSERT INTO ledger (impression_id, entry_type, amount_milli_krw, currency, business_date,
                                                billing_policy, created_at)
                            VALUES (:id, 'CHARGE', :amount, 'KRW', DATE '2027-01-05', 'CPM_V1', :createdAt)
                            """)
                    .param("id", "imp-" + i)
                    .param("amount", i == 19 ? 10_019 : 1)
                    .param("createdAt", DECIDED_AT.atOffset(ZoneOffset.UTC))
                    .update();
        }
        for (int i = 0; i < 4; i++) {
            processor.process(event("e-old-" + i, "imp-" + i, AdEventType.START),
                    new ReceiptPosition("old-log", 0, i));
        }
        for (int i = 0; i < 5; i++) {
            for (int partition = 0; partition < 2; partition++) {
                processor.quarantineRaw(null, "SEEDED", new ReceiptPosition("test-log", partition, 1_000 + i));
            }
        }
    }

    private void truncate() {
        jdbc.sql("""
                TRUNCATE TABLE event_receipt, event_identity, impression_event, ledger, served_ad, ad_decision
                RESTART IDENTITY CASCADE
                """).update();
    }

    private Outcome outcome(List<Disposition> dispositions) {
        return new Outcome(dispositions,
                // 해석하지 못한 메시지의 수신 시각은 처리 시각이라 비교하지 않는다
                rows("""
                        SELECT concat_ws('|', source_log, partition_no, log_offset, disposition, publisher_id,
                                         event_id, coalesce(encode(raw_payload, 'hex'), '-'), coalesce(reason, '-'),
                                         CASE WHEN event_id IS NOT NULL THEN received_at END)
                        FROM event_receipt ORDER BY source_log, partition_no, log_offset
                        """),
                rows("""
                        SELECT concat_ws('|', publisher_id, event_id, state, coalesce(reason, '-'), payload_hash,
                                         impression_id, type, received_at, occurred_at, schema_version)
                        FROM event_identity ORDER BY publisher_id, event_id
                        """),
                rows("""
                        SELECT concat_ws('|', impression_id, type, occurred_at, publisher_id, event_id)
                        FROM impression_event ORDER BY impression_id, type
                        """),
                rows("""
                        SELECT concat_ws('|', impression_id, entry_type, amount_milli_krw, currency, billing_policy,
                                         business_date)
                        FROM ledger ORDER BY impression_id
                        """));
    }

    private List<String> rows(String sql) {
        return jdbc.sql(sql).query(String.class).list();
    }

    private void assertEveryClassification(Outcome outcome) {
        assertThat(outcome.dispositions()).contains(Disposition.values());
        for (String reason : List.of("PAYLOAD_CONFLICT", "FUTURE_OCCURRED_AT", "OUTSIDE_PLAY_WINDOW",
                "UNSUPPORTED_BILLING_POLICY", "CHARGE_MISMATCH", "INVALID_JSON", "NUL?REASON")) {
            assertThat(outcome.receipts()).as(reason).anyMatch(row -> row.contains(reason));
        }
        assertThat(outcome.ledger()).anyMatch(row -> row.endsWith("2027-01-06"));
    }
}
