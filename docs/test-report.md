# 테스트 리포트

무엇을 어떤 테스트로 확인했고 무엇은 확인하지 않았는지를 적은 문서다. 개인 프로젝트이며 DSP는 Mock(`mock-dsp`), 데이터는 합성 데이터다.

## 1. 결론

| 항목 | 값 |
|---|---|
| 자동 테스트 | 521건(앱 505건, mock-dsp 16건). 실패 0, 오류 0, 건너뜀 0 |
| 실행 | 2027-01-02 전체 실행(`./gradlew test`) |
| 측정 도구의 파이썬 단위 테스트 | 211건 통과(2027-01-02, `bench/`에서 `python3 -m unittest`) |
| 일별 마감(원장 100만 건) | 2.55초(3회의 중앙값). 처음 측정에서는 600초 안에 끝나지 않아 고친 뒤 다시 쟀다([측정](performance/2027-01-daily-settlement.md#결론)) |

- 통합 테스트는 Testcontainers의 PostgreSQL과 Kafka를 쓴다.
- worker를 강제로 끝내는 시험은 자동 테스트에 없다. [묶음 처리 측정](performance/2026-12-30-worker-batch.md#강제-종료)과 [정산 측정](performance/2027-01-daily-settlement.md#강제-종료)에서 확인했다.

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
| 원장 한 행은 많아야 한 정산에 들어간다 | `billing_statement_entry`의 기본 키 | `SchemaTest.rejectsSecondAssignmentOfEntry`, `SettlementConcurrencyTest.sameDateConcurrently`, `DailySettlementTest.lateChargesAndAdjustments` |
| 아직 처리하지 않은 메시지가 토픽에 남아 있으면 마감하지 않는다(이미 지워진 것은 확인 후 마감) | 기준 위치까지의 수신 기록 수(`DailySettlement`) | `DailySettlementTest.holdsUnprocessed`, `DailySettlementTest.holdsWhenSnapshotHasWaiting`, `DailySettlementTest.holdsWhenCountTimesOut`, `SettlementFlowTest.settlesThroughKafka` |
| 확정한 정산은 바뀌지 않는다 | 정산 네 표의 수정·삭제 차단 트리거 | `SchemaTest.rejectsMutationOfSettlementTables`, `DailySettlementTest.returnsStoredStatement`, `OpsSettlementApiTest.finalizes` |
| 늦은 과금과 정정은 다음 정산에 한 번 들어간다 | 배정되지 않은 원장 행을 모두 배정 | `DailySettlementTest.lateChargesAndAdjustments`, `SettlementConcurrencyTest.lateCommitOfSmallerId` |
| 과금에 영향이 있는 미해결 기록은 확인해야 마감한다 | 확인 토큰(`billing_unresolved_receipt`) | `SettlementReviewTest.summarizesIssues`, `SettlementReviewTest.mismatchNeedsReview`, `SettlementReviewTest.rejectsTokenAfterNewIssue`, `SettlementReviewTest.chargedImpressionNeedsNoReview` |
| 원 단위 반올림은 총액에 한 번만 한다 | `DailySettlement`, `ck_billing_statement_rounding` | `DailySettlementTest.roundsTotalOnce`, `DailySettlementTest.roundsHalfUp`, `SchemaTest.rejectsInconsistentStatement` |

확인의 빈 곳은 다음과 같다.

- **결정만으로 과금하지 않음:** 광고가 채워진 결정 직후에 원장이 비어 있는지를 바로 확인하는 테스트는 없다. 위 테스트는 노출이 아닌 이벤트는 과금하지 않는다는 것, 광고가 없으면 원장이 없다는 것까지 본다.
- **원장 금액:** 금액이 `served_ad`의 단가와 같다는 것은 DB 제약이 아니다.
- **원장 수정 차단:** `TRUNCATE`는 트리거가 막지 않는다. 정산 표도 같다. 확인하는 테스트도 없다.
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
| 서킷 경계(최근 200건, 실패율 50%) | 200건이 차기 전에는 열리지 않고, 성공 200건 뒤 실패 99건으로도 열리지 않음 | `DspClientTest.circuitThreshold`, `DspClientTest.circuitSlidingWindow` |
| 보내기 직전에 남은 시간이 50ms보다 적음 | 부르지 않고 `no_time`, 결정 사유는 `DSP_REJECTED`, 서킷에 세지 않음 | `DspClientTest.skipsBelowMinimum`, `DspClientTest.sendsAtExactMinimum`, `DspClientTest.skipsWithoutIsolation`, `DspMetricsTest.recordsNoTime`, `DspFallbackTest.skipsDspWithoutTime` |
| DSP를 부를 수 없는 예산 설정 | 기동 실패 | `DspPropertiesTest.rejectsBadMinimum`, `DspBidderTest.rejectsImpossibleBudget` |
| 제한 시간을 본 SQL과 함께 보냄 | 그 SQL의 실행과 잠금 대기에 제한이 걸리고, 남은 시간이 없으면 보내지 않음. JDBC 실행 호출은 조회 3번, 저장 5번 이하 | `BudgetedSqlTest`, `DecisionRoundTripTest.keepsRoundTripsPerTransaction` |
| 광고 API의 503·무응답·연결 거절 | 플레이어가 재생을 이어 감 | `PlayerFallbackTest.fallsBackOnUnavailable`, `PlayerFallbackTest.fallsBackOnNoResponse`, `PlayerFallbackTest.fallsBackOnConnectionRefused` |
| 같은 수신 위치를 두 처리가 동시에 다룸 | 진 쪽의 흔적 없음 | `EventProcessorConcurrencyTest.rollsBackLoserOfSamePosition`, `EventBatchProcessorTest.samePositionConcurrently` |
| 같은 ID·같은 노출을 역순으로 담은 묶음 둘 | 교착 없이 불변식 유지 | `EventBatchProcessorTest.reversedBatchesConcurrently` |
| 미매칭 재처리와 새 처리가 겹침 | 원장 1건 | `EventProcessorConcurrencyTest.chargesOnceBetweenReplayAndNewEvent`, `EventBatchProcessorTest.batchAndReplayer` |
| consumer group offset을 처음으로 되돌림 | 원장 건수와 합계 그대로 | `RawEventListenerReplayTest.keepsLedgerAfterRewind` |
| 토픽을 다시 만듦 | 새 노출 과금 | `TopicRecreationTest.chargesAfterRecreatedWhileStopped`, `TopicRecreationTest.chargesAfterRecreatedWhileRunning` |
| 원장 저장 실패 | 수신·식별 기록도 남지 않음 | `EventProcessorTest.rollsBackWhenLedgerInsertFails` |
| 같은 날짜를 8개가 동시에 마감 | 정산 1건, 같은 결과 | `SettlementConcurrencyTest.sameDateConcurrently` |
| 위치를 읽은 뒤 앞 날짜가 더 뒤의 위치로 마감됨 | 위치를 다시 읽고 마감 | `SettlementConcurrencyTest.rereadsStaleCutoff` |
| 위치를 읽는 사이 더 이른 업무일의 과금이 들어옴 | 순서를 다시 판정해 거절 | `SettlementConcurrencyTest.earlierChargeArrives` |
| 마감 중간의 쓰기 실패 | 아무것도 남지 않고 다시 부르면 성공 | `SettlementConcurrencyTest.rollsBackAll`, `SettlementReviewTest.rollsBackIssues` |
| 작은 번호의 원장 행이 마감 뒤에 커밋됨 | 다음 정산의 늦은 과금 | `SettlementConcurrencyTest.lateCommitOfSmallerId` |
| 마감이 잠금을 기다림 | 먼저 확정한 결과를 돌려주거나 `IN_PROGRESS`. 5초 넘게 기다려도 연결 유지 | `SettlementConcurrencyTest.returnsStatementCommittedWhileWaiting`, `SettlementConcurrencyTest.ShortLockTimeout.inProgress`, `SettlementConcurrencyTest.waitsLongerThanSocketTimeout` |
| 처리하기 전에 메시지가 지워짐 | 건수를 알려 주고 확인해야 마감 | `SettlementReviewTest.countsLostMessages`, `DailySettlementTest.countsNewPartitionFromZero`, `SettlementFlowTest.settlesThroughKafka` |
| 정산 사이에 토픽이 교체됨 | 확인해야 마감 | `SettlementReviewTest.replacedTopic`, `SettlementReviewTest.rejectsTokenAfterTopicChangesAgain` |
| 마감 때 broker가 답하지 않거나 위치를 읽는 사이 토픽이 바뀜 | 위치 읽기 실패 | `KafkaLogPositionsTest.failsWhenBrokerDoesNotAnswer`, `KafkaLogPositionsTest.failsWhenTopicIsRecreatedDuringRead` |

"토픽을 다시 만듦"의 테스트가 통과해도 worker를 켠 채 다시 만드는 모든 경우를 보장하지는 않는다([ADR 0008](adr/0008-receipt-position-with-topic-id.md)).

## 4. 측정 요약

아래 수치는 노트북 한 대에서 앱, 컨테이너, 부하 발생기를 함께 돌린 값이며 운영 성능이 아니다. 3회의 중앙값이다. EPS는 초당 이벤트 수, RPS는 초당 요청 수다.

| 항목 | 결과 | 근거 |
|---|---|---|
| 수락 방식 | 1,000 EPS까지는 요청 안에서 처리해도 충분했다. 3,000 EPS에서는 그 방식이 계획한 부하를 받지 못했다 | [M1](performance/2027-01-core-flow.md#m1-수락-방식) |
| 광고 결정(변경 전 첫 측정) | 750 RPS까지 503 없음(p99 63ms). 1,000 RPS에서 503 1.1%, 약 80%가 DSP를 못 부름 | [M2a](performance/2027-01-core-flow.md#m2a-광고-결정의-처리-한계) |
| 광고 결정 1,000 RPS, 같은 날의 변경 전 → 후 | 전체: 광고를 다 채움 27.3% → 94.2%, 503 9.4% → 4.5%, p99 233 → 224ms(기준 미달). 네트워크 멈춤 제외: 31.6% → 100%, 503 2.7% → 0%, p99 203 → 64ms(기준 통과) | [1,000 RPS](performance/2027-01-decision-throughput.md#정상-dsp-1000-rps) |
| DSP 장애, 변경 후(500ms 지연 500·1,000 RPS, HTTP 500) | 전체 판정은 세 조건 모두 미통과. 멈춤 제외는 500 RPS의 두 조건이 통과하고 1,000 RPS 지연은 미통과 | [DSP 장애](performance/2027-01-decision-throughput.md#dsp-장애) |
| DSP 500ms 지연(500 RPS), 상한 40·서킷 50건일 때 | p99는 격리 끔 111ms, 켬 22ms. 503은 양쪽 모두 0% | [M2b](performance/2027-01-core-flow.md#m2b-dsp-장애-격리-500-rps) |
| 일별 마감 | 원장 10만 건 0.23초, 100만 건 2.55초, 100만 건을 마감한 위의 새 100만 건 3.92초 | [측정](performance/2027-01-daily-settlement.md#측정) |
| 3,000 EPS를 받는 중의 100만 건 마감 | 5.58초, 누락·중복 0 | [측정](performance/2027-01-daily-settlement.md#측정) |
| 100만 건 배정 도중 `kill -9` | 다시 마감하면 행 단위 검산 차이 0건, 금액 차이 0(3회) | [강제 종료](performance/2027-01-daily-settlement.md#강제-종료) |
| 적체 20만 건 처리 속도(중복 없음, consumer 3개). 정산 추가 전 → 후 | 23,241 → 23,152건/초. 차이를 확인하지 못했다 | [처리 속도](performance/2027-01-daily-settlement.md#처리-속도의-전후) |
| worker 묶음 처리(3,000 EPS, consumer 3개) | 원장 증가 647 → 2,724건/초(4.2배 이상, 새 한계는 재지 못함), 과금 완료 81.0 → 0.2초 | [묶음 처리](performance/2026-12-30-worker-batch.md) |
| worker 강제 종료(3,000 EPS, 3회) | 누락·중복·예상 밖 과금·금액 오류 0 | [강제 종료](performance/2026-12-30-worker-batch.md#강제-종료) |

묶음 처리의 강제 종료는 정답이 "202를 받았거나 토픽에 남은 노출"이다. 종료 직전에 관측한 적체는 50\~55건이었고, 묶음 트랜잭션 도중에 죽었는지는 알 수 없다.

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

### 5.6 큰 원장의 마감이 끝나지 않음

- **증상:** 기능 테스트와 리뷰를 거친 코드였지만 측정에서 원장 100만 건의 마감이 3회 모두 600초 안에 끝나지 않았다. 10만 건은 28.5초였다.
- **원인:** 배정 표가 비었다는 통계가 있으면 원장 한 행마다 배정 표를 훑는 실행 계획이 나왔다. 같은 SQL이 그 표를 채우므로 시간이 건수의 제곱으로 늘었다. `EXPLAIN ANALYZE`로 확인했다.
- **고친 방법:** 자기가 채우는 표를 조회하는 INSERT 두 개의 앞뒤에서만 중첩 반복을 끈다.
- **다시 확인:** `DailySettlementTest.assignsFastWithEmptyTableStatistics`(10만 건이 30.6초에서 0.48초), 같은 조건과 기준의 재측정
- 근거: [처음 측정의 실패](performance/2027-01-daily-settlement.md#처음-측정의-실패)

### 5.7 마감은 됐는데 406이 나갈 수 있었음

- **증상:** JSON이 아닌 응답을 요구하면 마감이 커밋된 뒤 406이 나갈 수 있었다.
- **고친 방법:** 마감 API에 응답 형식을 정해 마감하기 전에 거절한다.
- **다시 확인:** `OpsSettlementApiTest.rejectsOtherResponseTypes`
- 근거: [리뷰 기록](ai-review-log.md)

### 5.8 1,000 RPS에서 DSP를 부르지 못함

- **증상:** 첫 측정의 1,000 RPS에서 DSP가 정상인데도 결정의 약 80%가 DSP를 부르지 못했다.
- **원인(진단):** DB 자리 16개가 거의 다 찼고, 앱의 대기를 DSP 시간 초과로 셌고, 서킷의 50건 창은 1,000 RPS에서 0.05초였고, 동시 호출 상한 40에 여유가 없었다.
- **고친 방법:** 제한 시간을 본 SQL과 한 번에 보내고, 남은 시간이 50ms보다 적으면 DSP를 부르지 않고, 서킷 창을 200건으로, 상한을 80으로 늘렸다.
- **다시 확인:** 위 3장의 테스트와 전후 측정. 전체 값은 여전히 기준에 못 미쳤다.
- 근거: [1,000 RPS 측정](performance/2027-01-decision-throughput.md)

### 5.9 측정 도구가 앱의 실패를 무효로 뺄 수 있었음

- **증상:** 새 측정 도구에서 부하 중에 앱이 죽은 회차가 불통과가 아니라 무효로 빠질 수 있었다.
- **고친 방법:** 그런 회차는 값 없는 불통과로 남긴다.
- **다시 확인:** `bench/test_decide.py`. 마지막 리뷰의 지적 2건은 고친 뒤 다시 리뷰받지 않았다.
- 근거: [리뷰 기록](ai-review-log.md) "광고 결정 1,000 RPS"

## 6. 검증하지 않은 것과 한계

**환경**

- 운영 환경의 성능은 모른다. 모든 측정은 노트북 한 대의 값이고 본 부하는 30초다. 장시간 안정성은 모른다.
- 실제 DSP와 연동하지 않았다. 실제 발행자나 플레이어도 아니며 `PlayerSimulator`로 확인했다.
- 측정은 자동 테스트에 들어 있지 않다. 느려지는 회귀는 자동으로 잡히지 않는다.
- `DspFallbackTest`는 흔들릴 수 있다. 결정 예산 200ms를 그대로 써서, DSP를 부르기 전 처리가 약 65ms를 넘으면 `DSP_REJECTED`가 되어 실패할 수 있다.

**장애**

- broker가 1대라 복제, broker 장애, 디스크 손실은 확인하지 않았다.
- collector와 DB의 강제 종료는 시험하지 않았다.
- 마감 중에 DB나 broker가 죽는 경우는 시험하지 않았다.
- 마감의 커밋 직전·직후를 맞춘 강제 종료는 시험하지 않았다. 자동 테스트의 예외와 재요청으로만 확인했다.
- worker 강제 종료가 묶음 트랜잭션 도중을 끊었는지는 확인하지 못했다.
- 늘 실패하는 메시지가 파티션을 막았을 때의 알림이나 우회 장치는 없다.
- 보존 기간 만료로 메시지가 지워지는 경우는 시험하지 않았다. 레코드를 직접 지워 마감이 건수를 드러내는 것만 확인했다. 지워지는 것을 막는 장치는 없고 되살리지도 못한다.
- 운영 중 토픽을 다시 만드는 경우는 절차로만 막는다. 마감은 직전 정산이나 옛 토픽의 수신 기록이 있을 때만 바뀐 사실을 알리고, 사라진 건수는 알 수 없다.

**처리량**

- 중복 없는 적체 20만 건의 처리 속도는 초당 약 2만 3천 건이다. 계속 받을 수 있는 수락 한계는 여전히 모른다.
- 결정 API의 1,000 RPS는 네트워크 멈춤까지 넣은 전체 값이 기준에 못 미쳤다. Docker Desktop의 멈춤이 왜 생기는지는 밝히지 않았고, 리눅스 서버에서는 재지 않았다.
- 500ms 지연, 1,000 RPS의 변경 후 2회차에서 멈춤 기록이 없는 구간에 503 271건이 몰린 원인은 확인하지 못했다.
- 격리를 끈 비교는 새 설정(상한 80, 서킷 200건)으로 다시 재지 않았다.
- Redis 후보 캐시의 효과는 재지 않았다.

**범위**

- 외부 리포트 대사, 예산·빈도 제한, 캠페인 관리 API는 만들지 않았다([결정 기록](spec/decisions.md#범위)).
- 마감의 자동 실행, 격리한 이벤트의 재처리, `ADJUSTMENT`를 쓰는 API는 없다. 운영 토큰이 하나라 누가 확인했는지는 남지 않는다.
- 원장이 쌓일수록 마감이 느려진다. 이미 마감한 행이 없을 때와 100만 행일 때만 견주었다. 확인하지 않은 미해결 기록이 많으면 느려지며 6만 건까지만 확인했다.

측정의 전체 한계는 [핵심 흐름](performance/2027-01-core-flow.md#한계와-모르는-것)과 [묶음 처리](performance/2026-12-30-worker-batch.md#한계), [일별 정산](performance/2027-01-daily-settlement.md#한계), [1,000 RPS 측정](performance/2027-01-decision-throughput.md) 문서에 있다.
