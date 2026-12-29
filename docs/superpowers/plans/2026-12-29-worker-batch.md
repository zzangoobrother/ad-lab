# worker 묶음 처리 계획

**목표:** worker가 이벤트를 묶어 처리하게 해 과금 처리량을 올린다. 다른 트랜잭션과 경쟁하지 않으면 한 건씩 처리할 때와 결과가 같아야 한다.

**근거 명세:** `docs/spec/decisions.md`, `docs/performance/2027-01-core-flow.md`(M1)

## 원인

2026-12-29에 `kafka-3000` 조건(consumer 3개)에서 consumer 스레드의 스택을 965번 찍었다. 배터리 전원의 진단용 실행이라 처리량 수치는 쓰지 않고 비율만 본다.

| Kafka poll을 뺀 시간 | 비중 |
|---|---|
| SQL 왕복(이벤트당 7~8번) | 약 69% |
| DB 커밋 | 약 15% |
| offset 커밋 | 약 14% |
| 앱 코드 | 약 1% |

표본의 거의 전부가 소켓 응답을 기다리고 있었다. 다른 비용이 그대로라면 커밋 비용을 모두 없애도 계산상 약 1.4배다. SQL 왕복까지 줄이려면 여러 이벤트를 SQL 한 번으로 처리해야 한다.

## 결정

- `@KafkaListener`를 batch로 바꾸고, poll 한 번에 읽은 것을 한 트랜잭션으로 처리한다. offset은 그 트랜잭션이 커밋된 뒤 한 번 커밋한다(`AckMode.BATCH`).
- 묶음 크기는 `adlab.kafka.max-batch`로 정하고 `max.poll.records`에 넣는다. 범위는 1~1000이고 벗어나면 기동에 실패한다. 기본값은 200이다. 진단용 1회 실행에서 50·200·500 모두 consumer 3개로 3,000 EPS를 따라갔고, worker를 강제 종료하고 다시 켠 뒤 쌓인 약 15,000건을 따라잡기까지 50은 7.2초, 200과 500은 6.7초가 걸렸다(대부분 세션 만료를 기다린 시간). 500의 이득이 보이지 않아 실패할 때 되돌리는 양이 적은 200으로 했다.
- 묶음이 1건이면 지금의 `EventProcessor.process`를 그대로 부른다. `max-batch=1`은 한 건씩 처리하고 offset도 한 건마다 커밋하는 비교 조건이다. 리스너와 오류 처리 경로는 batch이므로 예전 코드와 완전히 같지는 않다.
- 메시지가 적을 때 묶음이 차기를 기다리지 않는다. `fetch.min.bytes` 기본값(1)을 유지한다.
- 묶음 처리 중 어떤 예외든 나면 전체를 롤백하고, 같은 묶음을 한 건씩 `process`로 처리한다. 건너뛰는 메시지는 없다.
  - 리스너가 받은 원본 `ConsumerRecord` 목록을 그 순서대로 돈다. 정렬하거나 중복을 뺀 목록의 번호를 쓰지 않는다.
  - 실패하면 **실패한 원본 레코드를 받는 생성자**로 `BatchListenerFailedException`을 던진다. Spring Kafka는 그 레코드 앞의 offset을 커밋하고 그 레코드부터 다시 준다. 재시도는 지금처럼 횟수 제한이 없다.
  - 처리 전에 하는 준비(토픽 ID 조회)가 실패하면 아무것도 처리하지 않은 상태이므로 **목록의 첫 레코드**로 예외를 던진다. 중간 레코드로 던지면 처리하지 않은 앞의 메시지가 넘어간다.
- `sync` 수락 방식과 `PendingReplayer`는 바꾸지 않는다.

## 보장하는 것

- **고정된 상태에서의 동등성:** 처리하는 동안 다른 트랜잭션이 관련 결정과 원장을 바꾸지 않고, 같은 수신 위치·이벤트 ID·노출별 이벤트를 쓰지도 않으면 모든 표의 결과가 한 건씩 처리할 때와 같다. 경쟁이 있으면 아래 불변식을 보장한다.
- **동시 실행에서의 불변식:** 노출당 과금은 1건이다. 그 과금의 금액·정책은 결정 스냅샷과 같고, 업무일은 `CHARGED`가 된 이벤트의 발생 시각과 같다. 수신 위치마다 기록이 하나다. 롤백된 묶음은 어떤 표에도 흔적을 남기지 않는다.
- 처리 도중 결정이 복구되면 어느 이벤트가 `PENDING_MATCH`가 되고 어느 이벤트가 과금되는지는 한 건씩 처리할 때와 다를 수 있다. 스냅샷을 조회하는 시점이 다르기 때문이다. 한 건씩 처리할 때도 시점에 따라 달라지던 것이다.

## 묶음 처리 순서

입력은 `(위치, 이벤트)` 또는 `(위치, 원문, 해석 실패 이유)`의 목록이다. "먼저"는 입력 순서다. 여러 행을 넣는 SQL은 키 순으로 정렬해 넣어 교착을 줄인다. 격리 수준은 지금과 같은 `READ COMMITTED`다.

**충돌한 기존 행은 INSERT가 끝난 뒤 별도의 SELECT 문으로 읽는다.** 한 문장(CTE)으로 합치면 충돌을 기다리는 동안 커밋된 행이 보이지 않는다. 읽은 결과가 모자라면 추측하지 않고 묶음을 롤백한다.

각 단계는 앞 단계에서 판정이 끝나지 않은 이벤트만 다룬다.

1. 이미 있는 수신 위치를 한 번에 조회해 `REPLAYED`로 끝낸다. 묶음 안에 같은 위치가 또 있으면 뒤의 것도 `REPLAYED`다.
2. 해석하지 못한 메시지는 `QUARANTINED`로 끝낸다. 원문과 이유를 남기고, 이유의 NUL은 `?`로 바꾼다.
3. 남은 이벤트에서 `(publisher_id, event_id)`마다 먼저 온 것 하나를 `event_identity`에 넣는다(`ON CONFLICT DO NOTHING RETURNING`). 돌아온 것이 이 묶음이 **선점한 이벤트**다.
4. 선점하지 못한 이벤트와 묶음 안에서 뒤에 온 같은 ID는 `payload_hash`를 비교해 끝낸다. 같으면 `DUPLICATE`, 다르면 `QUARANTINED/PAYLOAD_CONFLICT`이고 canonical payload를 남긴다. 기존 식별 정보는 고치지 않는다.
5. 선점한 이벤트의 결정 스냅샷을 한 번에 조회하고, 지금의 `resolve`와 같은 순서로 이벤트마다 판정한다. `FUTURE_OCCURRED_AT`, `PENDING_MATCH`, `OUTSIDE_PLAY_WINDOW`에 해당하면 끝낸다. `IMPRESSION`은 이어서 과금 정책을 확인하고 `UNSUPPORTED_BILLING_POLICY`면 끝낸다.
6. **5를 모두 통과한 `IMPRESSION`만** 과금 후보다. 후보 가운데 노출마다 먼저 온 것을 `ledger`에 넣는다(`RETURNING`). 돌아온 노출의 그 이벤트가 `CHARGED`다. 나머지 후보는 원장의 금액·통화·정책을 결정 스냅샷과 비교해 다르면 `QUARANTINED/CHARGE_MISMATCH`로 끝내고, 같으면 `BUSINESS_DUPLICATE`다.
7. `impression_event`에 넣는 후보는 6에서 `CHARGED`나 `BUSINESS_DUPLICATE`가 된 `IMPRESSION`과, 5를 통과한 다른 종류의 이벤트다. `(impression_id, type)`마다 먼저 온 후보를 넣는다. 다른 종류는 자기 행이 들어갔으면 `METRIC_ONLY`, 아니면 `BUSINESS_DUPLICATE`다.
8. 선점한 이벤트의 `state`와 `reason`을 한 번에 고친다.
9. `REPLAYED`가 아닌 모든 입력의 수신 기록을 한 번에 넣는다. 넣은 수가 기대와 다르면 다른 트랜잭션이 같은 위치를 먼저 처리한 것이므로, 묶음을 롤백하고 한 건씩 처리한다.
10. 커밋한 뒤에만 처리 지표를 센다.

원장을 `impression_event`보다 먼저 쓰는 순서는 지금과 같다.

## Task 1: 묶음 처리

**파일**
- 만들기: `src/main/java/com/adlab/tracking/application/EventBatchProcessor.java`, `src/test/java/com/adlab/tracking/EventBatchProcessorTest.java`, `src/test/java/com/adlab/tracking/BatchEquivalenceTest.java`
- 고치기: `TrackingRepository`, `LedgerRepository`(여러 행 조회·저장 추가), `RawEventListener`, `KafkaConfig`, `KafkaSettings`, `src/test/java/com/adlab/tracking/kafka/*`(리스너 시그니처 변경분)

**통과해야 할 테스트**
- **동등성(핵심):** 같은 이벤트 목록을 한 DB 상태에서는 한 건씩, 같은 초기 상태에서는 크기 2·7·50·전체 묶음으로 처리한 뒤 `event_receipt`(위치·분류·이유·원문, 해석된 이벤트의 수신 시각), `event_identity`(상태·이유·해시·수신 시각·발생 시각), `impression_event`, `ledger`(노출·금액·정책·업무일)가 같다. 목록은 고정 seed 여러 개로 무작위 생성하고 다음을 섞는다: 같은 ID 재전송, 같은 ID·다른 내용, 다른 ID·같은 노출, 모든 이벤트 종류, 결정이 없는 노출, 미래 시각, 재생 구간 밖, 지원하지 않는 정책, 해석 불가 메시지, 이미 처리한 위치, 금액이 다른 기존 과금. 각 분류가 한 번 이상 나왔는지도 단언한다.
- 판정이 끝난 이벤트가 뒤의 정상 이벤트를 막지 않는다: 같은 노출에 미래 시각, 재생 구간 밖의 `IMPRESSION`이 먼저 오고 정상 `IMPRESSION`이 뒤에 오면 정상 이벤트가 과금되고 `impression_event`에 남는다. 지원하지 않는 정책은 원장과 `impression_event`에 아무것도 남기지 않는다.
- 동시 실행(모두 제한 시간 안에 끝나고, 위의 불변식 전체를 단언한다):
  - 묶음 두 개가 같은 ID들과 같은 노출들을 역순으로 담는다. 원장과 `impression_event`의 주인이 `CHARGED` 이벤트와 같다.
  - 같은 수신 위치에 서로 다른 이벤트를 담은 묶음 두 개. 진 쪽의 식별 정보, 원장, 노출 이벤트가 남지 않는다.
  - 묶음과 `sync` 방식이 같은 ID를 다른 내용으로 처리한다. 이긴 쪽의 해시가 남고 진 쪽은 `PAYLOAD_CONFLICT`와 원문이 남는다.
  - 묶음과 `PendingReplayer`가 같은 노출을 과금한다. 원장은 1건이고, 원래의 `PENDING_MATCH` 수신 기록은 바뀌지 않는다.
- 묶음 가운데 하나가 DB 오류를 내면 앞의 것은 커밋되고 그 메시지부터 다시 처리한다. 오류가 풀리면 모두 과금되고 빠지는 것이 없다. 파티션 여러 개가 섞인 poll에서도 확인한다.
- 토픽 ID 조회가 목록 중간에서 실패해도 앞의 메시지가 넘어가지 않는다.
- 지금 `insertCharge`를 가로채 DB 오류를 내는 세 테스트(`holdsOffsetAcrossRestart`, `holdsOffsetAcrossRebalance`, `retriesDatabaseErrors`)는 묶음 저장과 한 건 저장에 모두 오류가 나게 고친다. 한 건만 전달된 poll로 우연히 통과하지 않도록, 여러 건이 한 번에 전달됐고 묶음이 롤백됐는지도 단언한다.
- 묶음 커밋 뒤 offset 커밋 전에 멈춘 상황(같은 묶음 재전달)에서 원장과 분류가 그대로다.
- 해석 불가 메시지가 묶음 가운데 있어도 앞뒤가 모두 과금된다.
- 이벤트 50건 묶음의 SQL 실행 횟수가 건수에 비례하지 않는다(상한 12회).
- `max-batch=1`은 한 건씩 처리하는 경로를 쓴다. 범위 밖 값은 기동 실패다.
- 기존 테스트 345건이 그대로 통과한다. 기존 테스트의 단언을 약하게 고치지 않는다.

## Task 2: 측정

측정 도구에 실험 `m4`를 더한다. M1의 이벤트 실험을 그대로 쓰고 묶음 크기만 바꾼다. 전원을 연결하고 다른 작업이 없을 때 조건마다 3회 잰다.

| 조건 | 비교하는 것 |
|---|---|
| 3,000 EPS, consumer 3·6개, `max-batch` 1과 기본값 | 개선 전후. 같은 jar, 같은 날, 순서를 섞어 잰다 |
| 1,000 EPS, consumer 3개, 1과 기본값 | 도착률을 따라가는지 |
| 3,000 EPS에서 worker `kill -9`, 기본값, 세션 10초 | 묶음 처리 도중 종료돼도 누락·중복·금액 오류가 없는지 |

판정은 지금과 같이 원장 전체 검산이다. 개선되지 않거나 나빠진 값도 그대로 적는다.

## 하지 않는 것

파티션 수 변경, `sync` 방식 개선, 결정 API 개선, `session.timeout.ms` 기본값 변경.
