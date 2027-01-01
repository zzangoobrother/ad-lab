# 일별 정산과 마감 구현 계획

> **작업 에이전트에게:** superpowers:subagent-driven-development로 Task마다 실행한다. 단계는 체크박스로 추적한다.

**목표:** 원장을 `Asia/Seoul` 날짜별로 한 번 확정하고, 빠진 이벤트가 있으면 숫자로 드러내며 확정을 미룬다.

**구조:** Kafka의 파티션별 시작·끝 offset과 `event_receipt`의 행 수를 견주어 처리 완료를 판정한다. 확정은 `REPEATABLE READ` 트랜잭션 하나에서 원장 행을 배정 표에 넣고 합계를 저장한다. worker의 처리 코드는 바꾸지 않는다.

**기술:** Java 21, Spring Boot 4.2, JdbcClient, PostgreSQL 18.7, Kafka AdminClient, Testcontainers. 새 의존성은 없다.

**설계:** [2027-01-01-daily-settlement-design.md](../specs/2027-01-01-daily-settlement-design.md). 이 계획과 함께 읽는다.

## 모든 Task에 적용되는 것

- 주석, 문서, 테스트의 `@DisplayName`은 한국어, 이름은 영어. 회사 이름, 개인 경로, 비밀값을 넣지 않는다.
- **커밋, push, PR을 하지 않는다.** 사용자가 말할 때만 한다.
- `EventBatchProcessor`, `RawEventListener`의 처리 순서와 SQL, `ledger` 표는 바꾸지 않는다. 허용하는 변경은 Task 1에 적은 이름 추출뿐이다.
- 금액은 `long` milli-KRW로만 더한다. 현재 시각은 주입한 `Clock`에서만 얻는다.
- 기존 테스트 409건의 단언을 약하게 고치지 않는다.
- 테스트를 먼저 쓰고, 실패하는 것을 확인한 뒤 구현한다.
- Task마다 `./gradlew :test --tests '<새 테스트>'`, 끝에 `./gradlew test`(전체)를 돌린다. 기대: 실패 0.

## 파일

| 파일 | 할 일 |
|---|---|
| `src/main/resources/db/migration/V2__daily_settlement.sql` | 표 4개, 부분 인덱스, 미해결 뷰, 수정 금지 트리거 |
| `billing/BusinessCalendar.java` | 업무일과 마감 가능 시각. `EventProcessor.businessDate`도 이것을 쓴다 |
| `tracking/application/LogPositions.java`, `LogPositionsUnavailableException.java` | 토픽의 현재 위치를 묻는 인터페이스 |
| `tracking/kafka/KafkaLogPositions.java` | 그 구현 |
| `tracking/kafka/SourceLogs.java` | `<토픽>@<토픽 ID>` 문자열. `RawEventListener`와 함께 쓴다 |
| `settlement/SettlementProperties.java` | `adlab.settlement.*` |
| `settlement/DailySettlement.java` | 마감 절차와 트랜잭션 |
| `settlement/SettlementRepository.java` | 정산의 모든 SQL |
| `settlement/SettlementHeldException.java`, `Statement.java`, `Review.java` 등 | 결과와 보류 |
| `ops/OpsSettlementController.java` | API. `OpsAuthenticator.authenticate`가 package-private이라 `ops`에 둔다 |
| `bench/settle.py`, `bench/test_settle.py` | 측정. `run.py`는 불러 쓰고 고치지 않는다 |

Java 경로는 `src/main/java/com/adlab/` 기준이다.

## 리뷰에서 특히 볼 것

설계가 직접 말하지 않았지만 쓰는 사람이 부딪힐 만한 경우다. 오른쪽 Task의 테스트로 고정한다.

| 경우 | 기대 | Task |
|---|---|---|
| 미해결 이벤트가 1만 건 쏟아짐 | 마감이 시간 안에 끝나고 응답은 종류별 건수만 담는다 | 3 |
| 정정이 과금보다 커서 합계가 음수 | 저장되고 반올림 차이가 맞다 | 2 |
| 이미 지나간, 마감한 적 없는 이른 날짜를 요청 | `OUT_OF_ORDER`와 먼저 마감할 날짜. 500이 아니다 | 2 |
| 날짜가 `2027-13-01`이거나 `+999999999-12-31` | 400. 날짜 계산이 넘쳐 500이 되지 않는다 | 4 |
| 토픽이 없거나 Kafka가 답하지 않음 | 10초 안에 503이고 DB 잠금을 잡지 않는다 | 1, 4 |

---

## Task 1: 표, 업무일, Kafka 위치

**파일:** 만들기 `V2__daily_settlement.sql`, `BusinessCalendar`, `LogPositions`, `LogPositionsUnavailableException`, `KafkaLogPositions`, `SourceLogs`. 고치기 `EventProcessor.businessDate`(위임), `RawEventListener.sourceLog`(문자열 조합만 `SourceLogs`로). 테스트 `SchemaTest`(추가), `billing/BusinessCalendarTest`, `tracking/kafka/KafkaLogPositionsTest`.

**제공하는 것**

```java
public final class BusinessCalendar {
    public static LocalDate dateOf(Instant occurredAt);      // Asia/Seoul
    public static Instant closableAt(LocalDate businessDate); // D+2 00:00 Asia/Seoul
}
public interface LogPositions {
    record PartitionRange(int partition, long start, long end) {}
    record Snapshot(String sourceLog, List<PartitionRange> partitions) {} // partition 오름차순
    Snapshot read(); // 실패하면 LogPositionsUnavailableException
}
```

`KafkaLogPositions`는 worker 역할에서만 만든다. `KafkaAdmin`의 설정으로 `Admin`을 열어 토픽 설명(ID, 파티션) → 시작 offset → 끝 offset → **토픽 설명 다시** 순서로 읽고 닫는다. 앞뒤의 토픽 ID가 다르면 그사이 토픽을 다시 만든 것이라 옛 ID에 새 offset이 붙으므로 실패로 본다. 전체 제한은 10초다. 시작을 먼저 읽으면, 그사이 지워진 메시지는 "지워짐"이 아니라 "처리 대기"로 보여 보류된다(안전한 쪽).

**표.** 모든 표에 `reject_mutation()` 트리거(UPDATE, DELETE)를 단다.

- `billing_statement`: `business_date date PK`, `source_log text`, `replaced_source_logs text[]`, `charge_count`·`charge_milli_krw`, `late_count`·`late_milli_krw`, `adjustment_count`·`adjustment_milli_krw`, `total_milli_krw`, `total_krw`, `rounding_milli_krw`, `unresolved_count`, `unresolved_estimated_milli_krw`, `unresolved_unknown_count`(이상 bigint), `review_note text NULL`, `finalized_at timestamptz`. `review_note` 말고는 NOT NULL.
  CHECK: `total_milli_krw = charge + late + adjustment`, `rounding_milli_krw = total_milli_krw - total_krw * 1000`, `rounding_milli_krw BETWEEN -500 AND 500`.
- `billing_statement_entry`: `entry_id bigint PK`, `statement_date date NOT NULL`. 외래 키 없음.
- `billing_statement_cutoff`: PK `(business_date, source_log, partition_no)`, `next_offset bigint`, `lost_count bigint`. 모두 NOT NULL, 0 이상.
- `billing_statement_issue`: PK `(source_log, partition_no, log_offset, state)`, `statement_date date`, `reason text NULL`, `impact text`(`NONE`·`MISMATCH`·`ESTIMATED`·`UNKNOWN_AMOUNT`), `estimated_milli_krw bigint NULL`.

**인덱스와 뷰.** 아래 SQL은 경계 사례로 동작을 확인했다. 그대로 쓴다. 조회 API, 마감, 운영자의 직접 조회가 이 뷰 하나를 쓴다.

```sql
CREATE INDEX ix_event_receipt_unresolved ON event_receipt (received_at) WHERE disposition IN ('QUARANTINED', 'PENDING_MATCH');
CREATE VIEW billing_unresolved_receipt AS
SELECT c.source_log, c.partition_no, c.log_offset, c.state, c.reason, c.publisher_id, c.event_id,
       CASE WHEN c.identified THEN c.impression_id END AS impression_id,
       (CASE WHEN c.identified THEN least(c.occurred_at, c.received_at) ELSE c.received_at END
           AT TIME ZONE 'Asia/Seoul')::date AS issue_date,
       CASE WHEN NOT c.identified THEN 'UNKNOWN_AMOUNT'
            WHEN c.type <> 'IMPRESSION' THEN 'NONE'
            WHEN c.reason = 'CHARGE_MISMATCH' THEN 'MISMATCH'
            WHEN EXISTS (SELECT 1 FROM ledger l
                         WHERE l.impression_id = c.impression_id AND l.entry_type = 'CHARGE') THEN 'NONE'
            WHEN s.impression_id IS NOT NULL THEN 'ESTIMATED'
            ELSE 'UNKNOWN_AMOUNT' END AS impact,
       s.cpm_krw AS snapshot_milli_krw
FROM (SELECT r.source_log, r.partition_no, r.log_offset, r.publisher_id, r.event_id, r.received_at,
             CASE WHEN r.disposition = 'QUARANTINED' THEN r.disposition ELSE i.state END AS state,
             CASE WHEN r.disposition = 'QUARANTINED' THEN r.reason ELSE i.reason END AS reason,
             r.event_id IS NOT NULL AND r.reason IS DISTINCT FROM 'PAYLOAD_CONFLICT' AS identified,
             i.impression_id, i.type, i.occurred_at
      FROM event_receipt r
      LEFT JOIN event_identity i ON i.publisher_id = r.publisher_id AND i.event_id = r.event_id
      WHERE r.disposition = 'QUARANTINED'
         OR (r.disposition = 'PENDING_MATCH' AND i.state IN ('PENDING_MATCH', 'QUARANTINED'))) c
LEFT JOIN served_ad s ON c.identified AND s.impression_id = c.impression_id
WHERE NOT EXISTS (SELECT 1 FROM billing_statement_issue b
                  WHERE b.source_log = c.source_log AND b.partition_no = c.partition_no
                    AND b.log_offset = c.log_offset AND b.state = c.state);
```

- [ ] `SchemaTest`에 추가: 네 표의 UPDATE·DELETE 거절, 같은 `entry_id` 두 번 배정 거절, CHECK 세 개의 위반 거절.
- [ ] `BusinessCalendarTest`: `dateOf(2027-01-05T14:59:59.999999Z)` = 2027-01-05, `dateOf(2027-01-05T15:00:00Z)` = 2027-01-06, `closableAt(2027-01-05)` = `2027-01-06T15:00:00Z`.
- [ ] `KafkaLogPositionsTest`: 새 토픽은 파티션 6개가 모두 (0, 0). 3건을 보내면 끝의 합이 3. `Admin.deleteRecords`로 앞 2건을 지우면 그 파티션의 시작이 2. `sourceLog`가 리스너가 남긴 수신 기록의 것과 같다. 없는 토픽은 10초 안에 `LogPositionsUnavailableException`. offset을 읽는 사이 토픽 ID가 바뀌면 같은 예외(설명 조회를 가로채 다른 ID를 준다).
- [ ] 구현하고 전체 테스트를 통과시킨다.

## Task 2: 마감 핵심

**파일:** 만들기 `SettlementProperties`, `DailySettlement`, `SettlementRepository`, `Statement`, `Review`, `SettlementHeldException`. 테스트 `settlement/SettlementTestData`, `settlement/DailySettlementTest`, `settlement/SettlementConcurrencyTest`.

**쓰는 것:** Task 1의 `BusinessCalendar`, `LogPositions`(테스트에서는 가짜로 바꿔 위치를 정한다).

**제공하는 것**

```java
@ConfigurationProperties("adlab.settlement")
public record SettlementProperties(@DefaultValue("30s") Duration catchUpTimeout,
        @DefaultValue("30s") Duration lockTimeout, @DefaultValue("10m") Duration socketTimeout) {}

public record Statement(LocalDate businessDate, Amount charges, Amount lateCharges, Amount adjustments,
        long totalMilliKrw, long totalKrw, long roundingMilliKrw, Unresolved unresolved, long lostMessages,
        List<String> replacedSourceLogs, String reviewNote, Instant finalizedAt) {
    record Amount(long count, long milliKrw) {}
    record Unresolved(long count, long estimatedMilliKrw, long unknownAmountCount) {}
}

@Component @ConditionalOnRole("worker")
public class DailySettlement {
    public Statement finalizeDay(LocalDate date, Review review); // review는 null 가능, Task 3부터 쓴다
}

public record Review(String token, String note) {} // 둘 다 필수. note는 앞뒤 공백을 뺀 1~500자, NUL 없음

public class SettlementHeldException extends RuntimeException {
    public enum Code { TOO_EARLY, OUT_OF_ORDER, UNPROCESSED_EVENTS, REVIEW_REQUIRED, IN_PROGRESS }
    public Code code();
    public boolean retryable();
    public Object details();
}
```

**트랜잭션에서 지킬 순서.** 순서가 바뀌면 조용히 틀린다.

1. `TransactionTemplate`, `ISOLATION_REPEATABLE_READ`. 첫 일로 연결의 `setNetworkTimeout`을 `socketTimeout`으로 늘린다. 잠금 대기가 5초를 넘으면 드라이버가 연결을 끊기 때문이다.
2. `SET LOCAL lock_timeout`, `SET LOCAL client_connection_check_interval = '1s'`. **`set_config()`를 쓰지 않는다.** 조회문이라 잠그기 전에 스냅샷이 굳는다.
3. `LOCK TABLE billing_statement IN SHARE ROW EXCLUSIVE MODE`. 시간 초과는 `IN_PROGRESS`.
4. 여기서부터 조회한다. 확정된 정산이 있으면 그것을 돌려준다.
   **날짜 순서를 처음부터 다시 판정한다.** 첫 마감이면 원장의 가장 이른 업무일도 다시 읽는다. 잠그기 전에는 비어 있던 원장에 그사이 더 이른 과금이 들어올 수 있다. 순서가 아니면 `OUT_OF_ORDER`.
   직전 정산이 기준 위치를 잡기 전에 본 것과 다르면 들고 있는 위치가 오래된 것이다. 롤백하고 처음부터 다시 한다(최대 3회, 넘으면 `IN_PROGRESS`). 원장이 비었을 때 D와 D+1을 함께 요청하면 둘 다 사전 검사를 통과하므로 실제로 생긴다.
5. 처리 대기·지워짐 → 미해결(Task 3) → 배정 → 정산 → 기준 위치 → 미해결 기록 순으로 쓴다.
6. 확정한 결과는 저장한 행을 다시 읽어 만든다. 처음 응답과 나중 응답이 같아진다.

**빠진 메시지 세기.** `base`는 직전 정산의 토픽이 지금과 같고 그 파티션의 기준 위치가 있으면 그 값, 아니면(첫 마감, 새 토픽, 추가된 파티션) 0이다.

```sql
SELECT p.partition_no,
       greatest(p.log_start, p.base) - p.base
           - count(r.log_offset) FILTER (WHERE r.log_offset < greatest(p.log_start, p.base)) AS lost,
       p.log_end - greatest(p.log_start, p.base)
           - count(r.log_offset) FILTER (WHERE r.log_offset >= greatest(p.log_start, p.base)) AS waiting
FROM unnest(CAST(:partitions AS integer[]), CAST(:bases AS bigint[]),
            CAST(:starts AS bigint[]), CAST(:ends AS bigint[])) AS p (partition_no, base, log_start, log_end)
LEFT JOIN event_receipt r ON r.source_log = :sourceLog AND r.partition_no = p.partition_no
    AND r.log_offset >= p.base AND r.log_offset < p.log_end
GROUP BY p.partition_no, p.base, p.log_start, p.log_end
ORDER BY p.partition_no
```

트랜잭션 전에 이 조회를 0.5초 간격으로 불러 `waiting`의 합이 0이 되기를 `catchUpTimeout`까지 기다리고, 트랜잭션에서 한 번 더 확인한다. 첫 마감은 모든 수신 기록을 세므로 이 조회도 늘린 `socketTimeout`으로 부르되, 30초 약속이 깨지지 않게 `SET LOCAL statement_timeout`을 남은 대기 시간으로 둔다. 시간이 다하면 `UNPROCESSED_EVENTS`이고, 세지 못했으면 `details`에 그렇게 적는다. 끝 offset이 `base`보다 작으면 Kafka가 되감긴 것이므로 `LogPositionsUnavailableException`이다.

**배정과 합계**

```sql
WITH assigned AS (
    INSERT INTO billing_statement_entry (entry_id, statement_date)
    SELECT l.entry_id, :date FROM ledger l
    WHERE l.business_date <= :date
      AND NOT EXISTS (SELECT 1 FROM billing_statement_entry e WHERE e.entry_id = l.entry_id)
    RETURNING entry_id)
SELECT count(*) FILTER (WHERE l.entry_type = 'CHARGE' AND l.business_date = :date) AS charge_count,
       coalesce(sum(l.amount_milli_krw) FILTER (WHERE l.entry_type = 'CHARGE' AND l.business_date = :date), 0)::bigint AS charge_milli_krw,
       count(*) FILTER (WHERE l.entry_type = 'CHARGE' AND l.business_date < :date) AS late_count,
       coalesce(sum(l.amount_milli_krw) FILTER (WHERE l.entry_type = 'CHARGE' AND l.business_date < :date), 0)::bigint AS late_milli_krw,
       count(*) FILTER (WHERE l.entry_type = 'ADJUSTMENT') AS adjustment_count,
       coalesce(sum(l.amount_milli_krw) FILTER (WHERE l.entry_type = 'ADJUSTMENT'), 0)::bigint AS adjustment_milli_krw
FROM assigned JOIN ledger l USING (entry_id)
```

반올림은 `BigDecimal`의 `HALF_UP`으로 총액에 한 번만 한다.

**테스트 도구.** `SettlementTestData.verify(jdbc, Map<LocalDate, Set<Long>> expected)`가 마감 테스트마다 불린다. 날짜별 기대 `entry_id` 집합은 **테스트가 원장을 넣을 때 만든 정답**이며, 다음을 단언한다: 배정된 집합과 양방향으로 같다, 정산의 구분별 건수·금액이 배정된 행을 다시 더한 값과 같다, 원장 합계 = 정산 합계 + 배정되지 않은 합계.

- [ ] `DailySettlementTest`
  - 금액: 9,999 × 3 → 총액 29,997, 30원, 차이 -3. 10,000 × 123,456 → 1,234,560원, 차이 0(원장은 `generate_series`로 넣는다). 총액 500 → 1원, -500 → -1원, -1,499 → -1원. 정정이 과금보다 커서 음수인 날.
  - 경계: 23:59:59.999999와 00:00:00에 발생한 노출을 `EventProcessor`로 과금하면 각각 다른 정산에 들어간다. `closableAt`의 1마이크로초 전은 `TOO_EARLY`, 정각은 통과.
  - 순서: 첫 마감은 원장의 가장 이른 날만 된다. 하루를 건너뛰면 `OUT_OF_ORDER`이고 `details`에 먼저 마감할 날짜. 첫 정산보다 이른 날짜도 `OUT_OF_ORDER`. 과금이 없는 날은 0원 정산. 원장이 비었으면 요청한 날짜로 마감된다.
  - 늦은 과금과 정정: 확정한 정산은 그대로, 다음 정산에 한 번, 그다음에는 없다.
  - 처리 대기: 끝이 3인데 수신 기록이 2건이면 `UNPROCESSED_EVENTS`, 파티션별 건수, 네 표 모두 빈 채. 기다리는 동안 마지막 수신 기록이 들어오면 마감된다.
  - 다음 마감은 지난 기준 위치부터 센다. 추가된 파티션은 0부터 센다.
  - 다시 부르면 `LogPositions.read()`를 부르지 않고 같은 결과.
- [ ] `SettlementConcurrencyTest`
  - 같은 날짜 8개 동시 → 정산 1건, 8개 결과가 모두 같다.
  - 오래된 기준 위치: 빈 원장에서 D+1을 마감한다. 가짜 `LogPositions`의 첫 `read()`가 낮은 위치를 정해 두고, 돌려주기 전에 더 높은 위치로 D를 마감한다 → D+1은 위치를 다시 읽고, 저장된 기준 위치가 D보다 작지 않다. 순서를 강제하므로 우연에 기대지 않는다.
  - 더 이른 과금: 빈 원장에서 D를 마감하는데, `read()` 안에서 D-1의 과금을 커밋한다 → `OUT_OF_ORDER`, 네 표는 빈 채.
  - 작은 번호의 과금이 늦게 커밋됨: 연결 하나가 과금을 넣고 커밋하지 않은 채, 다른 과금을 커밋하고 D를 마감한다. 그 뒤 커밋하면 D+1에 늦은 과금으로 들어간다.
  - 마지막 쓰기에서 예외 → 네 표가 비고, 다시 부르면 성공(`@MockitoSpyBean SettlementRepository`).
  - 다른 연결이 `billing_statement`를 잠근다. `pg_locks`에서 마감이 기다리기 시작한 것을 확인하고 **그때부터** 6초 뒤에 푼다 → 마감이 성공한다. 끝난 뒤 풀의 모든 연결에서 `getNetworkTimeout()`이 5,000이다.
  - `lockTimeout`을 1초로 준 구성에서 잠금이 안 풀리면 `IN_PROGRESS`, `retryable`.
- [ ] 구현하고 전체 테스트를 통과시킨다.

## Task 3: 미해결 이벤트와 확인

**파일:** 만들기 `ReviewDetails`. 고치기 `DailySettlement`, `SettlementRepository`. 테스트 `settlement/SettlementReviewTest`.

**제공하는 것**

```java
public record ReviewDetails(String reviewToken, List<IssueCount> issues, long estimatedMilliKrw,
        long unknownAmountCount, List<LostMessages> lostMessages, List<String> replacedSourceLogs) {
    record IssueCount(String state, String reason, String impact, long count) {}
    record LostMessages(int partition, long count) {}
}
```

- 대상은 `billing_unresolved_receipt`에서 `issue_date <= D`인 것이다. `estimatedMilliKrw`는 `ESTIMATED`인 행을 노출마다 한 번만 더한다.
- `impact`가 `NONE`이 아닌 것, 지워진 메시지, 교체된 토픽 중 하나라도 있으면 확인이 필요하다. 요청의 토큰이 **이 스냅샷에서 계산한 토큰과 같을 때만** 마감하고 `review_note`에 사유를 저장한다. 토큰이 없거나 다르면 `REVIEW_REQUIRED`와 새 토큰이다. `NONE`뿐이면 보류하지 않고 기록만 한다. 다만 **토큰을 보냈는데 지금 토큰과 다르면 확인할 것이 없어졌더라도 `REVIEW_REQUIRED`다.** 사람이 본 것과 달라졌기 때문이다. 이때 새 토큰을 보내거나 본문 없이 다시 부르면 마감된다.
- 교체된 토픽: 직전 정산이 있으면 그 `source_log`가 지금과 다를 때, 첫 마감이면 수신 기록에 지금 토픽도 `sync`도 아닌 `source_log`가 있을 때다. 첫 마감의 조회는 표 전체를 읽지 않도록 기본 키를 건너뛰며 읽는다(재귀 CTE).
- 토큰은 SHA-256 16진수다. 입력은 날짜, 지금 `source_log`, 교체된 `source_log`들, 파티션별 지워진 건수, 대상 행마다의 (위치, `state`, `reason`, `impact`, `snapshot_milli_krw`)이며 모두 정렬한다. 행이 많을 수 있으므로 행들의 해시는 SQL에서 만들고 Java로 목록을 읽지 않는다.
- 확정할 때 `issue_date <= D`인 대상을 모두(`NONE` 포함) `billing_statement_issue`에 넣는다. `estimated_milli_krw`는 `ESTIMATED`일 때만 단가, 나머지는 NULL이다.

- [ ] `SettlementReviewTest`
  - 미매칭, 미래 시각, 재생 구간 밖, 해석 실패, 내용 충돌, 지표 이벤트의 격리를 `EventProcessor`로 만들고 종류별 건수, 영향, 예상 금액을 단언한다.
  - 먼저 온 `START`와 같은 ID의 `IMPRESSION`(내용 충돌)은 `UNKNOWN_AMOUNT`로 보류된다. 중복 수신은 세지 않는다. 같은 노출의 격리 2건은 예상 금액을 한 번만 더한다.
  - 이미 다른 이벤트로 과금된 노출: 재생 구간 밖의 격리는 `NONE`이라 보류하지 않고, `CHARGE_MISMATCH`는 `MISMATCH`라 보류한다.
  - 확인할 대상이 있는 마감에서 마지막 쓰기(미해결 기록)에 예외 → 네 표가 모두 비고, 같은 토큰으로 다시 부르면 성공한다.
  - 지표 이벤트의 격리만 있으면 확인 없이 마감되고 `unresolved.count`에 남는다.
  - 발생 시각이 2099년인 격리도 받은 날짜의 정산에 나온다. 2000년인 격리가 있어도 첫 마감 날짜는 원장에서 가장 이른 날이다.
  - 맞는 토큰과 사유로 마감된다. 토큰을 받은 뒤 (가) 미해결이 하나 늘거나 (나) 결정이 생겨 단가를 알게 되거나 (다) 토픽이 또 바뀌거나 (라) 미매칭이 재처리로 모두 과금돼 확인할 것이 없어지면 옛 토큰을 거절하고 새 토큰을 준다. (라)에서 본문 없이 다시 부르면 마감된다.
  - 확인한 미매칭은 다음 마감에서 묻지 않는다. 재처리로 과금되면 다음 정산의 늦은 과금이 되고, `CHARGE_MISMATCH`가 되면 다시 묻는다.
  - 지워진 메시지: 시작 120, 끝 150, 직전 100이고 100~119 중 15건을 처리했으면 5건. 첫 마감에서 시작이 2이고 기록이 없으면 2건. 확인해도 처리 대기가 있으면 `UNPROCESSED_EVENTS`.
  - 토픽 교체: 확인해야 마감되고 다음 마감에서는 묻지 않는다. `sync` 기록은 교체로 보지 않는다.
  - 미해결 1만 건: `issues`는 종류 수만큼이고 마감이 10초 안에 끝난다.
- [ ] 구현하고 전체 테스트를 통과시킨다.

## Task 4: API와 실제 Kafka 흐름

**파일:** 만들기 `OpsSettlementController`. 고치기 `DailySettlement`(`view` 추가), `application.yml`(주석에 설정 추가). 테스트 `ops/OpsSettlementApiTest`, `tracking/kafka/SettlementFlowTest`, `ops/OpsRoleTest`(추가).

`public DailyView view(LocalDate date)`는 읽기 전용 `REPEATABLE READ`에서 확정 전 현황을 만든다. 확정했으면 저장된 `Statement`를 쓴다. 컨트롤러는 두 경우 모두 응답 전용 record로 바꾸면서 `status`와 `currency`(`KRW`)를 붙인다.

확정 응답(200). `PROVISIONAL`은 `lateCharges`, `lostMessages`, `replacedSourceLogs`, `reviewNote`, `finalizedAt` 대신 `unsettledEarlier`(`{count, milliKrw}`)와 `issues`(종류별 건수)를 담는다.

```json
{"businessDate":"2027-01-05","status":"FINALIZED","currency":"KRW",
 "charges":{"count":3,"milliKrw":29997},"lateCharges":{"count":0,"milliKrw":0},
 "adjustments":{"count":0,"milliKrw":0},"totalMilliKrw":29997,"totalKrw":30,"roundingMilliKrw":-3,
 "unresolved":{"count":0,"estimatedMilliKrw":0,"unknownAmountCount":0},
 "lostMessages":0,"replacedSourceLogs":[],"reviewNote":null,"finalizedAt":"2027-01-07T01:00:00Z"}
```

보류(409)는 공통 오류의 네 필드에 `details`를 더한다: `{"code":"OUT_OF_ORDER","message":"...","requestId":"...","retryable":false,"details":{"nextDate":"2027-01-04"}}`. 컨트롤러 안의 `@ExceptionHandler`로 만들고 `ApiError`는 바꾸지 않는다. Kafka 위치를 못 읽으면 503 `SETTLEMENT_UNAVAILABLE`, `retryable: true`.

요청 본문은 `{"reviewToken": "...", "reviewNote": "..."}`이고 생략할 수 있다. 컨트롤러가 `Review(token, note)`로 바꾼다.

날짜는 2000-01-01부터 2100-01-01까지(둘 다 포함) 받고 벗어나면 400 `INVALID_REQUEST`다. `AcceptedEvent`가 허용하는 시각(UTC 2000-01-01 이상 2100-01-01 미만)이 가질 수 있는 `Asia/Seoul` 날짜와 같다.

- [ ] `OpsSettlementApiTest`: 위 본문 그대로의 응답, 두 번째 호출이 바이트까지 같음, 보류 코드 5개와 503의 상태·코드·`retryable`, 토큰 없이 401, 잘못된 날짜 두 가지와 토큰만 있고 사유가 없는 본문은 400, 확인이 필요한 마감을 409 응답의 토큰으로 다시 보내 200과 저장된 사유를 받음. 잠정 조회는 당일 과금·정정의 합계, 이전 날짜의 배정되지 않은 금액, 미해결 종류별 건수가 넣은 데이터와 같고 아무것도 저장하지 않음.
- [ ] `OpsRoleTest`: serving만 켜면 두 경로 모두 404.
- [ ] `SettlementFlowTest`(가짜 없이): 과거 날짜의 이벤트를 Kafka에 보낸다 → 리스너가 꺼져 있으면 `UNPROCESSED_EVENTS` → 켜면 마감되고 금액이 맞다 → Kafka 위치를 못 읽게 해도 같은 날짜는 같은 결과 → `Admin.deleteRecords`로 처리 전에 지운 메시지가 `lostMessages`로 드러난다.
- [ ] 구현하고 전체 테스트를 통과시킨다.

## Task 5: 측정 도구

**파일:** 만들기 `bench/settle.py`, `bench/test_settle.py`. 고치기 `bench/README.md`(M5 절). `run.py`는 `import`로만 쓴다. `Run.app`의 `extra`로 `--adlab.ops.token=<실행 때 만든 값>`을 주고, 비교용 jar는 `session.app_jar`를 바꿔 준다.

```bash
python3 bench/settle.py close  [--reps 3] [--smoke]
python3 bench/settle.py drain --before-jar <변경 전 jar> [--reps 3] [--smoke]
```

시작 전과 조건이 끝날 때 `run.preflight`, `measure.interference`를 그대로 쓴다.

**데이터.** 오늘(KST)의 3일 전을 A, 2일 전을 B로 한다. 결정과 단가는 `COPY`로, 이벤트는 `AcceptedEventCodec`과 같은 JSON을 노출 ID를 키로 해 `kafka-console-producer`로 넣는다. 단가는 `run.CPMS`를 섞고, 노출마다 이벤트는 하나다. 정답(노출 → 날짜, 단가)은 만들 때 정한다.

**`close`.** 앞 조건의 원장이 뒤 조건에 섞이지 않게 인프라를 셋으로 나눈다.

| 인프라 | 원장 | 조건 (차례로 3회씩) |
|---|---|---|
| 1 | A 10만 건 | `close-100k` |
| 2 | A 100만 건 | `close-1m` → `kill-1m` → A를 마감하고 B에 100만 건을 더 쌓아 `history-1m` |
| 3 | A 100만 건 | `overlap-1m`. 회차마다 오늘 이벤트 약 8만 건이 쌓이므로 그때의 원장 크기를 결과에 적는다 |

- `close-*`, `history-1m`: 마감 요청부터 응답까지의 시간.
- `kill-1m`: 마감을 보내고 `pg_stat_activity`에서 배정 SQL이 `active`인 것을 본 직후 worker를 `kill -9`. 옛 연결이 사라질 때까지와 `pg_locks`에서 `billing_statement`의 잠금이 사라질 때까지의 시간을 각각 잰다. 그 뒤 정산 표가 비어 있어야 표본으로 센다. 이미 확정돼 있으면 신호 전에 커밋된 것이므로 버리고 다시 하며(추가 3회까지), 버린 횟수를 적는다. 표본이면 worker를 다시 띄워 마감한다.
- `overlap-1m`: `run.run_load`로 3,000 EPS 30초를 걸고, `before_observing`에서 5초째에 A의 마감을 보내는 스레드를 띄운다. `series=True`, `accepted_before`에는 기존 원장 건수를 준다. 처리 완료 시각은 `run_load`가 돌려준 표본에서 `settled_at`(아래)으로 구한다. 기존 `measure.completed_at`은 커밋 offset까지 기다리고 원장이 정답 **이상**이면 통과시켜 이 기준과 다르다. 부하가 계획대로 걸리지 않았으면(`event_outcome`의 `short`, `reasons`) 그 회차는 통과로 세지 않고 표시한다. 오늘 이벤트는 **응답이 모두 202여도** 토픽을 읽어 `audit.audit`으로 검산한다. 같은 노출을 다른 이벤트 ID로도 보내므로, 수락한 이벤트 하나가 사라져도 원장만 보면 드러나지 않는다(`accepted_not_stored`). 토픽은 A를 쌓은 뒤의 파티션별 끝 offset부터 읽는다. 마감이 부하 도중에 끝났는지도 적는다.

반복 사이에는 트리거를 끈 세션(`session_replication_role = replica`)에서 그 날짜의 정산 행만 지우고 `VACUUM ANALYZE`한다.

**`drain`.** 회차마다 변경 전·후 jar의 순서를 바꾸고, **jar 하나마다 새 인프라**에서 돌린다. 표, 인덱스, 커밋 offset이 섞이지 않는다. 그 jar로 앱을 한 번 띄워 자기 마이그레이션과 토픽을 만들고 내린 뒤 20만 건을 쌓고, `OffsetProbe`를 0.2초 간격으로 읽으며 worker(consumer 3개, 묶음 200)를 띄운다. 처음 늘어난 표본부터 20만에 닿은 표본까지의 증가량 / 시간.

**판정**(순수 함수, DB 없이 단위 테스트)

```python
def verify(expected, ledger, entries, statements):
    """expected: {impression: (date, milli)}, ledger: [(entry_id, impression, type, milli, date)],
    entries: [(entry_id, statement_date)],
    statements: {date: {'charge'|'late'|'adjustment': (count, milli), 'total_milli': int, 'total_krw': int}}
    저장된 총액은 구분별 합과 따로 확인한다. 원장 합계 = 저장된 총액의 합 + 배정되지 않은 합계
    -> {'missing': [...], 'unexpected': [...], 'duplicated': [...], 'wrong_statement': [...], 'wrong_totals': [...], 'difference_milli_krw': int}"""
def all_received(receipts, messages): ... # 수신 기록 수 = 토픽 메시지 수
def settled_at(samples, truth, messages): ... # 수신 기록 수 = messages(부하가 끝난 뒤 토픽의 최종 메시지 수)이고
                                          # 원장 건수 = truth인 첫 표본의 시각. 없으면 None
def drain_rate(samples, total): ...      # [(초, 커밋 합)] -> 건/초, 끝나지 않았으면 None
def verdict(results): ...                # 아래 기준의 통과 여부. 모든 조건에 all_received가 참이어야 한다
```

기준은 설계 문서의 표를 상수로 옮긴다: `close-1m` 중앙값 30초 이하, `kill-1m` 3회 모두 차이 0, `drain` 중앙값 감소 5% 이하, `overlap-1m`은 누락·중복 0이고 마지막 응답 뒤 5초 안에 처리 완료이며 오늘 이벤트가 A의 정산에 없음. `history-1m`은 기준 없음.

- [ ] `test_settle.py`: 금액이 같은 두 행이 서로 바뀐 경우, 배정이 하나 빠진 경우, 날짜가 틀린 경우, 저장된 총액만 틀린 경우를 `verify`가 잡는다. `settled_at`은 원장이 정답보다 많거나, 마지막 중복 이벤트가 아직 도착하지 않은 표본(원장은 이미 정답과 같음)을 완료로 보지 않는다. `drain_rate`가 앞의 대기 시간을 빼고 계산한다. 기준의 경계값(30.0초, 5.0%). 부하가 모자란 `overlap-1m`, 수신 기록이 모자란 결과, 표본이 3회가 안 되는 `kill-1m`은 통과가 아니다.
- [ ] `cd bench && python3 -m unittest`가 기존 82건과 함께 통과한다.
- [ ] `--smoke`(1만 건, 1회)로 두 명령이 끝까지 돌고 검산 차이가 0이다. 수치는 쓰지 않는다.

## Task 6: 측정 (메인 스레드)

- [ ] 변경 전 jar는 `374673d`를 저장소 밖 임시 폴더에 clone해 빌드한다. SHA-256을 결과에 남긴다.
- [ ] 전원 연결, 다른 컨테이너·테스트 없음을 확인하고 `drain`, `close`를 3회씩 잰다.
- [ ] 무효만 다시 잰다. 유효하지만 못 미친 결과는 그대로 둔다. 기준을 고치지 않는다.

## Task 7: 문서

- [ ] `docs/performance/2027-01-daily-settlement.md`와 `results/m5-summary.json`. 값은 중앙값(최소~최대), 못 미친 것 포함.
- [ ] `docs/adr/0010-settle-by-membership.md`(배정 표, 날짜마다 정산 하나), `0011-completeness-from-receipts.md`(checkpoint 표를 두지 않음), ADR 목록.
- [ ] `README.md`: 해법, 결과 표, 구현한 범위, 한계(정산이 없다는 문장과 보존 기간 문장), 테스트 수. 묶음 처리의 한계를 쟀으면 "재지 못했다"는 문장도 고친다.
- [ ] `docs/spec/decisions.md`: FR-10을 구현함으로 옮기고, `version` 없음·동기 요청·checkpoint 없음을 명세와 다른 점에 적는다. 수신 기록의 보존 조건도 적는다.
- [ ] `docs/test-report.md`: 불변식과 테스트 대응, 확인하지 않은 것, 테스트 수. `docs/operations.md`: 마감 절차, 보류 코드별 점검, `billing_unresolved_receipt` 조회.
- [ ] 설계 문서의 상태를 "구현함"으로 고친다.
- [ ] 저장소 밖의 제출 문서에 반영할 문장은 저장소에 적지 않고 사용자에게 따로 알린다.

## 리뷰

Task 1~4를 마치고 한 번, Task 5와 7을 마치고 각각 한 번 Codex 리뷰를 받는다. 대상마다 최대 3회다. 마지막에 전체 테스트를 새로 돌린 결과를 테스트 리포트에 적는다.
