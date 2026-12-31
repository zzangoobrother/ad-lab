# 테스트 리포트

무엇을 어떤 테스트로 확인했고 무엇은 확인하지 않았는지를 적은 문서다. 개인 프로젝트이며 DSP는 Mock(`mock-dsp`), 데이터는 합성 데이터다.

## 1. 결론

| 항목 | 값 |
|---|---|
| 자동 테스트 | 409건(앱 393건, mock-dsp 16건). 실패 0, 오류 0, 건너뜀 0 |
| 실행 | 2027-01-01 02:38\~02:40(KST), 새로 clone한 폴더에서 `./gradlew test`. 그 뒤로는 문서만 바뀐다 |
| 측정 도구의 파이썬 단위 테스트 | 82건 통과(2027-01-01, `bench/`에서 `python3 -m unittest`) |

- 통합 테스트는 Testcontainers의 PostgreSQL과 Kafka를 쓴다.
- worker를 강제로 끝내는 시험은 자동 테스트에 없다. [측정](performance/2026-12-30-worker-batch.md#강제-종료)에서 확인했다.

## 2. 불변식

표의 테스트는 `클래스.메서드`다. "지키는 곳"의 소문자 이름은 DB 제약이다.

| 불변식 | 지키는 곳 | 검증하는 테스트 |
|---|---|---|
| 노출당 과금은 1건 | `ux_charge_per_impression` | `SchemaTest.rejectsSecondChargeForImpression`, `EventProcessorConcurrencyTest.chargesOnceAcrossEventIds`, `EventProcessorConcurrencyTest.chargesOnceAcrossPositions`, `EventProcessorTest.detectsBusinessDuplicate`, `HttpToLedgerTest.chargesEachAdOnce` |
| 결정만으로 과금하지 않고, 노출 이벤트가 과금한다 | 원장에 쓰는 곳은 `EventProcessor`, `EventBatchProcessor` | `EventProcessorTest.recordsMetricOnly`, `EventProcessorTest.chargesImpression`, `PlayerApiTest.playsNoFill` |
| 원장 금액 = 결정 때 저장한 단가 | `served_ad.cpm_krw`, `served_ad`의 `UPDATE` 차단, `CHARGE_MISMATCH` 판정 | `EventProcessorTest.usesSnapshotPrice`, `EventProcessorTest.quarantinesChargeAmountMismatch`, `PendingReplayerTest.quarantinesChargeMismatchOnReplay`, `HttpToLedgerTest.chargesEachAdOnce` |
| 원장과 캠페인 정책은 수정·삭제할 수 없다 | `tr_ledger_immutable`, `tr_campaign_policy_immutable` | `SchemaTest.rejectsMutationOfPolicyAndLedger` |
| 저장을 확인하기 전에는 202가 없다 | `KafkaEventIntake`(broker 확인 대기) | `KafkaEventIntakeTest.timesOut`, `KafkaEventIntakeTest.reportsFailures`, `KafkaIntakeFailureTest.failsFastWithoutBroker`, `AdEventApiTest.intakeFailures` |
| 처리에 실패한 메시지를 건너뛰지 않는다 | 무제한 재시도, 실패한 레코드 앞까지만 offset 커밋 | `RawEventListenerReplayTest.retriesDatabaseErrors`, `RawEventListenerReplayTest.holdsOffsetAcrossRestart`, `RawEventListenerReplayTest.holdsOffsetAcrossRebalance`, `BatchFailureTest.commitsBeforeFailedRecord`, `RawEventListenerTest.stopsAtFailedRecordAcrossPartitions` |
| 해석할 수 없는 메시지는 원문을 남기고 뒤를 계속 처리한다 | `EventProcessor.quarantineRaw` | `PoisonMessageTest.quarantinesAndContinues`, `EventBatchProcessorTest.unreadableInTheMiddle` |
| 같은 수신 위치는 내용과 관계없이 한 번만 처리한다. 다른 위치에서 온 같은 발행자·이벤트 ID는 내용이 같으면 중복, 다르면 격리한다 | `event_receipt`, `event_identity`의 기본 키 | `EventProcessorTest.replaysSamePosition`, `EventProcessorTest.detectsTransferDuplicate`, `EventProcessorTest.quarantinesConflictingPayload`, `EventBatchProcessorTest.redeliveryChangesNothing` |
| 묶음 처리와 한 건 처리의 분류·과금 결과가 같다(경쟁이 없을 때) | 두 경로가 판정 코드를 함께 쓴다 | `BatchEquivalenceTest.matchesOneByOne` |
| 한 세션의 한 광고 구간에 결정은 하나 | `ux_decision_break` | `SchemaTest.rejectsSecondDecisionForBreak`, `AdDecisionConcurrencyTest.sameRequestConcurrently`, `AdDecisionApiTest.retryReturnsSameBody` |
| 저장 직전에 바뀐 조건의 광고는 내보내지 않는다 | 잠금과 재확인(`AdDecisionService`) | `DecisionGuardTest.pausedCampaign`, `DecisionGuardTest.changedPrice`, `DecisionGuardTest.unapprovedCreative`, `DecisionGuardTest.shrunkPlacement` |
| 변조·만료된 토큰이나 다른 노출의 토큰은 받지 않는다 | HMAC 서명, 수신 기한, 노출 ID 확인 | `TrackingTokenCodecTest.rejectsAnySingleCharacterChange`, `AdEventApiTest.invalidTokens` |

확인의 빈 곳은 다음과 같다.

- **결정만으로 과금하지 않음:** 광고가 채워진 결정 직후에 원장이 비어 있는지를 바로 확인하는 테스트는 없다. 위 테스트는 노출이 아닌 이벤트는 과금하지 않는다는 것, 광고가 없으면 원장이 없다는 것까지 본다.
- **원장 금액:** 금액이 `served_ad`의 단가와 같다는 것은 DB 제약이 아니다.
- **원장 수정 차단:** `TRUNCATE`는 트리거가 막지 않는다. 확인하는 테스트도 없다.
- **202:** producer의 `acks=all`, idempotence 설정 값을 단언하는 테스트는 없다.
- **건너뛰지 않음:** 테스트가 넣는 실패는 DB 오류와 토픽 ID 조회 실패다. 모든 예외를 다시 시도하게 한 분류 설정을 다른 예외로 확인하는 테스트는 없다.

## 3. 장애와 경쟁 시나리오

| 상황 | 기대 | 테스트 |
|---|---|---|
| 같은 결정 요청이 동시에 20개 | 결정 1건, 같은 노출 ID | `AdDecisionConcurrencyTest.sameRequestConcurrently` |
| 같은 키에 다른 내용이 동시에 옴 | 하나만 저장, 나머지는 409 | `AdDecisionConcurrencyTest.differentRequestsConcurrently` |
| DB 연결 거절, 쉬고 있던 연결에서 DB 무응답 | 1초 안에 503. 직전 0.5초 안에 쓴 연결은 확인하지 않았다 | `DatabaseOutageTest.refused`, `DatabaseOutageTest.stalled` |
| 캠페인 행이 잠겨 있음 | 예산 2초에서 3초 안에 503, 남은 행 없음 | `DecisionGuardTest.lockContention` |
| DB 구간에 자리가 없음 | 예산 500ms에서 0.45\~1.5초에 503 | `DecisionAdmissionLimitTest.unavailableWithinBudget` |
| 커밋 뒤 응답 실패, 커밋 지연 | 503, 재시도하면 저장된 결정 | `DecisionGuardTest.failureAfterCommit`, `DecisionGuardTest.slowCommit` |
| DSP 무입찰·지연·본문 흘리기·오류·잘못된 응답 | 직접 광고만 내보내고 원인 구분 | `DspFallbackTest.partial`, `DspFallbackTest.noFill`, `DspClientTest.dripTimesOutAndCancels` |
| DSP 오류가 이어짐, 동시 호출 초과 | 서킷 열림, 상한에서 거절 | `DspFallbackTest.circuitOpens`, `DspClientTest.opensCircuit`, `DspClientTest.bulkhead` |
| 광고 API의 503·무응답·연결 거절 | 플레이어가 재생을 이어 감 | `PlayerFallbackTest.fallsBackOnUnavailable`, `PlayerFallbackTest.fallsBackOnNoResponse`, `PlayerFallbackTest.fallsBackOnConnectionRefused` |
| 같은 수신 위치를 두 처리가 동시에 다룸 | 진 쪽의 흔적 없음 | `EventProcessorConcurrencyTest.rollsBackLoserOfSamePosition`, `EventBatchProcessorTest.samePositionConcurrently` |
| 같은 ID·같은 노출을 역순으로 담은 묶음 둘 | 교착 없이 불변식 유지 | `EventBatchProcessorTest.reversedBatchesConcurrently` |
| 미매칭 재처리와 새 처리가 겹침 | 원장 1건 | `EventProcessorConcurrencyTest.chargesOnceBetweenReplayAndNewEvent`, `EventBatchProcessorTest.batchAndReplayer` |
| consumer group offset을 처음으로 되돌림 | 원장 건수와 합계 그대로 | `RawEventListenerReplayTest.keepsLedgerAfterRewind` |
| 토픽을 다시 만듦 | 새 노출 과금 | `TopicRecreationTest.chargesAfterRecreatedWhileStopped`, `TopicRecreationTest.chargesAfterRecreatedWhileRunning` |
| 원장 저장 실패 | 수신·식별 기록도 남지 않음 | `EventProcessorTest.rollsBackWhenLedgerInsertFails` |

"토픽을 다시 만듦"의 테스트가 통과해도 worker를 켠 채 다시 만드는 모든 경우를 보장하지는 않는다([ADR 0008](adr/0008-receipt-position-with-topic-id.md)).

## 4. 측정 요약

아래 수치는 노트북 한 대에서 앱, 컨테이너, 부하 발생기를 함께 돌린 값이며 운영 성능이 아니다. 3회의 중앙값이다. EPS는 초당 이벤트 수, RPS는 초당 요청 수다.

| 항목 | 결과 | 근거 |
|---|---|---|
| 수락 방식 | 1,000 EPS까지는 요청 안에서 처리해도 충분했다. 3,000 EPS에서는 그 방식이 계획한 부하를 받지 못했다 | [M1](performance/2027-01-core-flow.md#m1-수락-방식) |
| 광고 결정 | 750 RPS까지 503 없음(p99 63ms). 1,000 RPS에서 503 1.1%, 약 80%가 DSP를 못 부름 | [M2a](performance/2027-01-core-flow.md#m2a-광고-결정의-처리-한계) |
| DSP 500ms 지연(500 RPS) | p99는 격리 끔 111ms, 켬 22ms. 503은 양쪽 모두 0% | [M2b](performance/2027-01-core-flow.md#m2b-dsp-장애-격리-500-rps) |
| worker 묶음 처리(3,000 EPS, consumer 3개) | 원장 증가 647 → 2,724건/초(4.2배 이상, 새 한계는 재지 못함), 과금 완료 81.0 → 0.2초 | [묶음 처리](performance/2026-12-30-worker-batch.md) |
| worker 강제 종료(3,000 EPS, 3회) | 누락·중복·예상 밖 과금·금액 오류 0 | [강제 종료](performance/2026-12-30-worker-batch.md#강제-종료) |

강제 종료의 정답은 "202를 받았거나 토픽에 남은 노출"이다. 종료 직전에 관측한 적체는 50\~55건이었고, 묶음 트랜잭션 도중에 죽었는지는 알 수 없다.

## 5. 리뷰와 테스트에서 찾아 고친 것

모든 지적과 처리는 [리뷰 기록](ai-review-log.md)에 있다.

### 5.1 테스트는 통과했지만 잘못된 금액을 숨김

- **증상:** 이미 있는 과금의 금액이 결정 단가와 달라도 정상 중복으로 넘겼다. 이중 과금은 막았지만 틀린 금액은 드러나지 않았다.
- **고친 방법:** 기존 행의 금액, 통화, 정책을 결정 스냅샷과 견주고 다르면 `CHARGE_MISMATCH`로 격리한다.
- **다시 확인:** `EventProcessorTest.quarantinesChargeAmountMismatch`, `EventProcessorTest.quarantinesChargePolicyMismatch`
- 근거: [리뷰 기록](ai-review-log.md) "Task 5 앞부분"

### 5.2 저장할 수 없는 값이 파티션을 막음

- **증상:** DB가 저장할 수 없는 시각이나 ID가 오면 끝없이 다시 시도해 뒤의 정상 이벤트까지 멈출 수 있었다.
- **고친 방법:** 이벤트를 만들 때 ID 형식과 시각 범위를 검증한다.
- **다시 확인:** `AcceptedEventTest.validatesIds`, `AcceptedEventTest.validatesTimes`
- 근거: [리뷰 기록](ai-review-log.md) "Task 5 앞부분"

### 5.3 200ms 예산에 빠진 구간

- **증상:** SQL 두 개를 실행하는 메서드에 시간 제한을 한 번만 걸었고, 토큰 서명과 응답 생성은 예산 밖이었다.
- **고친 방법:** 조회를 SQL 한 번으로 합치고, 응답을 만든 뒤까지 예산을 확인한다.
- **다시 확인:** `DecisionGuardTest.slowSigning`
- 근거: [리뷰 기록](ai-review-log.md) "Task 3"

### 5.4 worker가 도착률을 따라가지 못함

- **증상:** 기능 테스트와 리뷰를 거친 뒤에도 1,000 EPS에서 과금이 밀렸다. 높은 부하를 걸어 보고서야 드러났다.
- **원인:** 이벤트마다 SQL을 7\~8번 왕복하고 커밋했다.
- **고친 방법:** 묶음 처리([ADR 0007](adr/0007-batch-worker-with-single-fallback.md))
- **다시 확인:** 3,000 EPS의 전후 측정, `BatchEquivalenceTest.matchesOneByOne`, `EventBatchProcessorTest.statementCountDoesNotGrow`
- 근거: [묶음 처리 측정](performance/2026-12-30-worker-batch.md)

### 5.5 측정 도구가 틀린 수치를 낼 수 있었음

- **증상:** 전체 측정 전에 도구를 리뷰했더니, 본 부하가 모두 실패해도 워밍업 데이터로 통과할 수 있었고, 서킷이 1초 안에 열리는데 "장애 직후"를 5초로 잡아 격리 효과가 좋게 나올 수 있었다.
- **고친 방법:** 본 부하만 따로 검산하고, 처음 차단된 호출을 관측한 구간으로 전후를 나눴다. 서킷이 열린 시각 자체는 아니다.
- **다시 확인:** `bench/`의 파이썬 단위 테스트
- 근거: [리뷰 기록](ai-review-log.md) "Task 8"

## 6. 검증하지 않은 것과 한계

**환경**

- 운영 환경의 성능은 모른다. 모든 측정은 노트북 한 대의 값이고 본 부하는 30초다. 장시간 안정성은 모른다.
- 실제 DSP와 연동하지 않았다. 실제 발행자나 플레이어도 아니며 `PlayerSimulator`로 확인했다.
- 측정은 자동 테스트에 들어 있지 않다. 느려지는 회귀는 자동으로 잡히지 않는다.

**장애**

- broker가 1대라 복제, broker 장애, 디스크 손실은 확인하지 않았다.
- collector와 DB의 강제 종료는 시험하지 않았다.
- worker 강제 종료가 묶음 트랜잭션 도중을 끊었는지는 확인하지 못했다.
- 늘 실패하는 메시지가 파티션을 막았을 때의 알림이나 우회 장치는 없다.
- 적체가 Kafka 보존 기간을 넘겨 메시지가 지워지는 경우는 시험하지 않았다. 막는 장치도 없다.
- 운영 중 토픽을 다시 만드는 경우는 절차로만 막는다.

**처리량**

- 묶음 처리의 새 한계는 재지 않았다.
- 결정 API가 1,000 RPS에서 목표를 만족하지 못한 원인은 확정하지 않았다.
- Redis 후보 캐시의 효과는 재지 않았다.

**범위**

- 일별 정산과 마감, 대사, 예산·빈도 제한, 캠페인 관리 API는 만들지 않았다([결정 기록](spec/decisions.md#범위)).

측정의 전체 한계는 [핵심 흐름](performance/2027-01-core-flow.md#한계와-모르는-것)과 [묶음 처리](performance/2026-12-30-worker-batch.md#한계) 문서에 있다.
