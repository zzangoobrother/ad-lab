# 광고 결정 1,000 RPS 구현 계획

> **작업 에이전트에게:** superpowers:subagent-driven-development로 Task마다 실행한다. 단계는 체크박스로 추적한다.

**목표:** DSP가 정상일 때 1,000 RPS의 결정이 DSP를 부르고 200ms 예산 안에 끝나게 하고, 변경 전후를 같은 조건에서 잰다.

**구조:** 제한 시간을 본 SQL과 한 번의 왕복으로 보내는 도우미를 세 저장소가 쓴다. DSP 호출은 보내기 직전에 남은 시간을 보고, 서킷은 최근 200건으로 판단한다. 측정은 기존 `run.py`의 결정 실험을 재사용하는 `decide.py`로 한다.

**기술:** Java 21, Spring Boot 4.2, NamedParameterJdbcTemplate, PostgreSQL 18.7, Resilience4j, Testcontainers, k6, Python 표준 라이브러리. 새 의존성은 없다.

**설계:** [2027-01-02-decision-throughput-design.md](../specs/2027-01-02-decision-throughput-design.md). 이 계획과 함께 읽는다. 기준과 판정 규칙은 설계가 원본이다.

## 모든 Task에 적용되는 것

- 주석, 문서, 테스트의 `@DisplayName`은 한국어, 이름은 영어. 회사 이름, 개인 경로, 비밀값을 넣지 않는다.
- **커밋, push, PR을 하지 않는다.** 사용자가 말할 때만 한다.
- 트랜잭션 경계, 잠금 순서(지면 → 캠페인 → 소재), SQL 본문, 응답 형식, API의 사유 목록은 바꾸지 않는다.
- worker, collector, 정산 코드는 건드리지 않는다.
- 기존 테스트의 단언을 약하게 고치지 않는다. 바꿔도 되는 기대값은 각 Task에 적은 것뿐이다.
- 테스트를 먼저 쓰고, 실패하는 것을 확인한 뒤 구현한다.
- Task 1~3은 끝에 `./gradlew test`(전체)를 돌린다. 기대: 실패 0.

## 먼저 살필 입력

| 입력 | 기대 | 확인하는 곳 |
|---|---|---|
| 앞 SQL의 제한이 더 크거나 작다 | 지금 보낸 값만 적용된다 | Task 1 |
| `null`인 열(`reason`, `fallback`)을 저장한다 | 전과 같이 `null`로 들어간다 | Task 1 |
| 요청을 만드는 동안 시간이 준다 | 보내지 않고, 서킷에 세지 않는다 | Task 2 |
| half-open에서 시간 부족으로 보내지 않는다 | 허가를 반납해 다시 닫힐 수 있다 | Task 2 |
| `min-budget`이 `max-budget`과 같다 | 기동에 실패한다 | Task 2 |

## 파일

| 파일 | 할 일 |
|---|---|
| `serving/infrastructure/BudgetedSql.java` (새 파일) | 제한 시간을 본 SQL 앞에 붙여 한 번에 보낸다 |
| `serving/infrastructure/{Decision,Placement,Candidate}Repository.java` | `Deadline`을 첫 인자로 받고 `BudgetedSql`을 쓴다. `applyTimeout`은 지운다 |
| `serving/application/AdDecisionService.java` | `applyTimeout` 호출 8곳을 없애고 `deadline`을 넘긴다 |
| `serving/dsp/{DspProperties,DspBidder,DspClient}.java` | 최소 예산, 서킷 건수, 상한 |
| `shared/AdMetrics.java` | `adlab.dsp.call`의 결과에 `no_time` 추가 |
| `bench/rtt.py`, `bench/decide.py`, `bench/test_decide.py` (새 파일) | 네트워크 멈춤 기록, M6 측정과 판정 |
| `bench/{run,measure}.py`, `bench/serving.js`, `bench/compose.yml`, `bench/test_run.py` | 데우는 단계, 요청 번호와 직접 광고 기록, 모의 DSP 힙, 왕복 시험 컨테이너 |

경로의 앞부분은 `src/main/java/com/adlab/`이다.

---

### Task 1: 제한 시간을 본 SQL과 한 번에 보낸다

**Files:**
- Create: `serving/infrastructure/BudgetedSql.java`
- Modify: `DecisionRepository`, `PlacementRepository`, `CandidateRepository`, `AdDecisionService`
- Test: `src/test/java/com/adlab/serving/infrastructure/BudgetedSqlTest.java`(새 파일), `src/test/java/com/adlab/serving/api/DecisionRoundTripTest.java`(새 파일), 기존 `DecisionRepositoryTest`, `CandidateRepositoryTest`, `PlacementRepositoryTest`, `DecisionGuardTest`는 새 서명에 맞춘다

**Interfaces (만드는 것):**

```java
@Component
class BudgetedSql {
    BudgetedSql(NamedParameterJdbcTemplate jdbc)
    /** 남은 시간이 1ms보다 적으면 보내지 않고 QueryTimeoutException. */
    <T> List<T> query(Deadline deadline, String sql, SqlParameterSource params, RowMapper<T> mapper)
    int update(Deadline deadline, String sql, SqlParameterSource params)
}

// 저장소의 새 서명. Deadline이 첫 인자이고 나머지는 지금과 같다
Optional<Decision> DecisionRepository.find(Deadline, String sessionId, String breakId)
Optional<Placement> DecisionRepository.lockPlacement(Deadline, String placementId)
Map<String, LockedCampaign> DecisionRepository.lockCampaigns(Deadline, List<String> campaignIds)
Map<String, LockedCreative> DecisionRepository.lockCreatives(Deadline, List<String> creativeIds)
boolean DecisionRepository.insertDecision(Deadline, Decision)
void DecisionRepository.insertAds(Deadline, String decisionId, List<DecidedAd> ads)
Optional<Placement> PlacementRepository.find(Deadline, String placementId)
List<Candidate> CandidateRepository.findEligible(Deadline, String placementId, String deviceType, Instant decidedAt)
```

붙이는 SQL은 정확히 이것이고, 이름은 본 SQL의 파라미터와 겹치지 않게 `budgetMs`로 한다.

```sql
SELECT set_config('statement_timeout', :budgetMs, true), set_config('lock_timeout', :budgetMs, true);
```

`PreparedStatement.execute()` 뒤 `getMoreResults()`로 첫 결과를 넘기고, 둘째 결과를 `query`는 `getResultSet()`, `update`는 `getUpdateCount()`로 읽는다. `query`에서 둘째 결과가 결과 집합이 아니거나 `update`에서 건수가 -1이면 `IllegalStateException`이다. `insertAds`의 위치 파라미터는 `impressionId0`처럼 번호를 붙인 이름으로 바꾼다. 빈 목록이면 지금처럼 SQL을 보내지 않는다.

- [ ] **1. 실패하는 테스트 `BudgetedSqlTest`** (`@IntegrationTest`, `TransactionTemplate` 안에서 실행)

| 테스트 | 단언 |
|---|---|
| `limitsThatStatement` | `query(Deadline.after(100ms), "SELECT pg_sleep(2)", ...)`가 실패하고, 원인 `SQLException`의 `SQLState`가 `57014`이며 1초 안에 끝난다 |
| `limitsLockWait` | 다른 연결이 잠근 행을 `FOR SHARE`로 읽으면 `57014`나 `55P03`으로 1초 안에 실패한다 |
| `setsBothLimits` | 보낸 SQL 안에서 읽은 `current_setting`의 `statement_timeout`과 `lock_timeout`이 둘 다 0보다 크고 남은 시간 이하다 |
| `usesOwnLimitNotPrevious` | 5초로 한 번 실행한 뒤 100ms로 `pg_sleep(2)` → `57014`. 100ms로 한 번 실행한 뒤 5초로 `pg_sleep(0.3)` → 성공. 두 경우는 다른 트랜잭션 |
| `restoresAfterTransaction` | 트랜잭션 전후에 같은 연결의 두 설정이 모두 같다 |
| `readsSecondResult` | 조회 행과 값, `INSERT`의 1, `ON CONFLICT DO NOTHING`의 0 |
| `storesNull` | `Map`에 `null`을 넣어 저장하면 열이 `null` |
| `sendsNothingWithoutTime` | **단위 테스트.** `NamedParameterJdbcTemplate` 대역으로, 남은 시간이 0과 0.5ms일 때 `QueryTimeoutException`이고 대역을 **한 번도 부르지 않는다** |

- [ ] **2. 실패 확인:** `./gradlew :test --tests '*BudgetedSqlTest'`. 기대: 컴파일 실패(클래스 없음)
- [ ] **3. `BudgetedSql` 구현.** 2의 명령이 통과한다
- [ ] **4. 실패하는 테스트 `DecisionRoundTripTest`**

  `@TestConfiguration`의 `BeanPostProcessor`로 `DataSource`를 감싸, `PreparedStatement`의 `execute*` 호출을 `Connection.commit`마다 끊어 센다. 결정 API를 직접 광고 1개 + `ExternalBidder` 대역의 DSP 광고 1개로 한 번 부른다.

  단언: 응답이 200 `FILLED`이고 광고의 출처가 `DIRECT`, `DSP` 순서다. 커밋은 2번이고, 첫 커밋까지 **3회 이하**, 둘째 커밋까지 **5회 이하**다. 지금 코드에서는 6회와 10회라 실패한다.
- [ ] **5. 저장소 3개와 `AdDecisionService`를 새 서명으로 바꾼다.** `applyTimeout`을 지운다. 기존 테스트는 인자만 맞춘다(`any(Deadline.class)` 추가, 저장소 테스트는 `Deadline.after(Duration.ofSeconds(5))`). `DecisionRepositoryTest.usesOneStatementEach`는 스파이를 `JdbcClient`에서 `NamedParameterJdbcTemplate`으로 바꾸고, 저장과 조회가 각각 `execute`를 **정확히 한 번** 부른다는 단언을 유지한다. 그 밖의 단언은 바꾸지 않는다
- [ ] **6. 확인:** `grep -rn applyTimeout src`가 비어 있고, `./gradlew test` 실패 0

---

### Task 2: 시간이 모자라면 DSP를 부르지 않는다

**Files:**
- Modify: `serving/dsp/DspProperties.java`, `DspBidder.java`, `DspClient.java`, `shared/AdMetrics.java`, `src/main/resources/application.yml`(선택 설정 주석)
- Test: `DspClientTest`, `DspBidderTest`, `DspMetricsTest`, `FakeDsp`, `AdMetricsFailureTest`, `DspPropertiesTest`(새 파일), `DspFallbackTest`

**Interfaces:**
- `DspProperties`에 `@DefaultValue("50ms") Duration minBudget`을 `reserve` 바로 뒤에 더한다
- `DspClient.bidBy`가 시간 부족이면 `new BidResult.Rejected("no_time")`을 돌려준다
- `AdMetrics.DSP_RESULTS`에 `"no_time"`을 더한다

**동작:**
- 검사는 `DspClient.exchange`에서 `HttpRequest`를 만든 뒤, `inflight`를 올리기 **직전 한 곳**이다. `deadline - nanoTime()`이 0 이하이거나 `minBudget`보다 작으면 `Outcome(Rejected("no_time"), false)`다. 정확히 `minBudget`이면 보낸다. 이미 0 이하면 요청을 만들지 않고 같은 결과를 준다. 보내기 전의 `Timeout` 반환 두 곳은 이것으로 바뀐다. 이미 만료된 호출도 지표가 `timeout`이 아니라 `no_time`이 된다.
- `countable=false`라 지금 코드가 서킷 허가를 반납하고 동시 호출 허가도 반납한다.
- `DspBidder`는 `base-url`이 비었거나 자리·길이가 없을 때만 `NOT_CALLED`다. 남은 예산이 `reserve` 이하인 경우도 클라이언트에 맡겨 `REJECTED`가 되게 한다. 서킷과 상한을 먼저 보는 지금 순서는 그대로라, `no_time` 지표는 둘을 통과한 호출에만 남는다. `tmax`로 음수를 만들지 않는다(최소 1).
- 설정 검증: `DspProperties`의 생성자에서 `minBudget`이 음수이거나 `minBudget >= maxBudget`이면 `IllegalArgumentException`. `DspBidder` 생성자가 `ServingProperties`를 받아 `reserve + minBudget >= budget`이면 `IllegalStateException`. `base-url`이 비어 있어도 검사한다. 메시지에 설정 이름과 값을 적는다.

- [ ] **1. 생성자를 직접 부르는 곳을 맞춘다.** `FakeDsp.properties`, `DspClientTest.properties`, `DspMetricsTest`의 `ftp://nowhere`, `DspBidderTest.bidder`(`ServingProperties`도 넘긴다. 예산은 10초). 모두 `minBudget`을 `Duration.ZERO`로 준다. 20ms·50ms 예산의 시간 초과를 **보낸 뒤의** 시간 초과로 계속 검증하기 위해서다
- [ ] **2. 실패하는 테스트**

| 테스트 | 단언 |
|---|---|
| `DspClientTest.sendsAtExactMinimum` | `minBudget` 50ms, `FakeClock`으로 보내기 직전 50ms 남음 → 호출 1건 |
| `DspClientTest.skipsBelowMinimum` | 진입 때 80ms, 보내기 직전 49ms → `Rejected("no_time")`, 호출 0, 서킷 표본 0, 허가 전부 반납 |
| `DspClientTest.skipsWithoutIsolation` | 격리를 꺼도 같은 결과 |
| `DspMetricsTest.recordsNoTime` | `no_time` 1, `timeout` 0, `adlab.dsp.inflight` 표본 0 |
| `DspPropertiesTest` | `min=max` 실패, `min>max` 실패, 음수 실패, 기본값 성공 |
| `DspBidderTest.rejectsImpossibleBudget` | `reserve` 85ms, `minBudget` 50ms일 때 결정 예산 135ms면 생성 실패, 136ms면 성공. `base-url`이 비어도 135ms면 실패 |
| `DspFallbackTest.skipsDspWithoutTime` | 조회가 오래 걸려 DSP 몫이 50ms 미만이 되게 하면 직접 광고만 `PARTIAL`, 사유 `DSP_REJECTED`, 모의 DSP 호출 0 |

- [ ] **3. 기대값을 바꾸는 기존 테스트 (이것뿐이다)**

| 테스트 | 전 → 후 |
|---|---|
| `DspBidderTest.notCalled`의 85ms, -1ms | `NOT_CALLED` → `REJECTED` (나머지 세 줄은 그대로) |
| `DspBidderTest.expiredBeforeSend` | `TIMEOUT` → `REJECTED` |
| `DspClientTest.expiredBeforeSend`, `expiredWhilePreparing` | `Timeout` → `Rejected("no_time")` |
| `DspMetricsTest.ignoresCallsNotSent` | `timeout` 1 → `no_time` 1, `timeout` 0 |
| `AdMetricsFailureTest`의 `hasSize(7)` | 8 |

- [ ] **4. 구현하고 확인:** `./gradlew :test --tests 'com.adlab.serving.dsp.*' --tests '*DspFallbackTest' --tests '*AdMetrics*'` 통과, 이어서 `./gradlew test` 실패 0

---

### Task 3: 서킷 200건, 동시 호출 상한 80

**Files:**
- Modify: `DspClient.java`(서킷 설정), `DspProperties.java`(`maxConcurrent` 기본값 `80`)
- Test: `DspClientTest`, `DspBidderTest`, `DspMetricsTest`, `DspFallbackTest`

**값:** `slidingWindowSize(200)`, `minimumNumberOfCalls(200)`. 실패율 50, 열림 `openStateDuration`, 반열림 3건은 그대로다.

- [ ] **1. 경계 테스트를 새 값으로 바꾸고 실패를 확인한다**

```java
@DisplayName("서킷 경계: 200건이 차야 판단하고, 실패율 50%에서 열린다")
void circuitThreshold() {
    assertState(0, 199, State.CLOSED);
    assertState(0, 200, State.OPEN);
}

@DisplayName("서킷 경계: 최근 200건만 본다. 1,000 RPS에서 0.1초의 끊김(99건)으로는 열리지 않는다")
void circuitSlidingWindow() {
    assertState(200, 99, State.CLOSED);
    assertState(200, 100, State.OPEN);
}
```

- [ ] **2. 서킷을 여는 데 20건을 쓰던 테스트를 200건으로 맞춘다.** 여는 건수 말고는 단언을 바꾸지 않는다

| 테스트 | 바꾸는 것 |
|---|---|
| `opensCircuit`, `openThenHalfOpen`, `DspBidderTest.mapsResults`, `DspMetricsTest.recordsRejectionsAndInflight`, `DspFallbackTest.circuitOpens` | 여는 건수 200 |
| `halfOpenPermitsDoNotLeak` | 여는 건수 200, 반열림 호출을 기다리는 `awaitCalls(21)`은 `awaitCalls(201)` |
| `countsTimeoutAndInvalid` | 워밍업 뒤 서킷을 초기화한다. 성공 100, `Invalid` 50, `Timeout` 50(건당 20ms 예산)의 결과를 하나씩 확인하고, 마지막 한 건 전에는 `CLOSED`, 뒤에는 `OPEN` |
| `isolationDisabled` | 연속 실패 30건 → 201건, 뒤의 `awaitCalls(32)` → `awaitCalls(203)`. 30건으로는 격리를 끈 것과 아직 판단하지 않은 것을 구분할 수 없다 |

- [ ] **3. `DspClientTest.defaultLimits`:** 설정을 주지 않은 `DspProperties`의 `maxConcurrent`가 80, `minBudget`이 50ms다(Spring `Binder`로 빈 설정을 바인딩)
- [ ] **4. 구현하고 확인:** `./gradlew test` 실패 0

---

### Task 4: 측정 도구 M6

Java를 건드리지 않으므로 Task 1과 함께 진행할 수 있다.

**Files:**
- Create: `bench/rtt.py`, `bench/decide.py`, `bench/test_decide.py`
- Modify: `bench/run.py`, `bench/measure.py`, `bench/serving.js`, `bench/compose.yml`, `bench/test_run.py`, `bench/README.md`

**기존 도구에서 바꾸는 것:**
- `compose.yml`: `mock-dsp`에 `JAVA_TOOL_OPTIONS: "-Xmx512m"`. 서비스 `rtt-echo` 추가(이미지 `postgres:18.7-alpine`, 명령 `sh -c 'while true; do nc -l -p 7777 -e cat; done'`, 포트 `127.0.0.1:17777:7777`, `mem_limit: 32m`)
- `run.decision_experiment(run, condition, seconds_warm, seconds, steps=(), beside=None)`: `steps`는 목표 부하로 데우기 전에 돌릴 `(rate, seconds)` 목록이고 단계마다 다른 `RUN`(`step-<rate>`)을 쓴다. `beside`는 본 부하 동안만 여는 컨텍스트 관리자다. 기본값이면 지금과 똑같이 동작한다
- `first_block`에 반올림하지 않은 `upper_ms_exact`를 더한다
- `measure.dsp_attempts`: `no_time`도 보내지 않은 거절로 센다
- `serving.js`: `DEC` 줄 끝에 반복 번호(`iterationInTest`)와 직접 광고 포함 여부(`ads`에 `source`가 `DIRECT`인 것이 있으면 1)를 더한다. `measure.parse_decisions`는 지금처럼 앞의 다섯 값만 돌려주고, 뒤의 두 값은 `decide.py`가 읽는다
- `run.preflight`가 보는 포트에 `17777`을 더한다

**`rtt.py`:** `python3 rtt.py <포트> <출력 파일>`. 200바이트를 보내고 그대로 받는 왕복을 2ms 쉬며 되풀이한다. SIGTERM을 받으면 `{"count", "p50_ms", "p99_ms", "max_ms", "stalls": [[시작 epoch ms, 끝 epoch ms], ...]}`를 쓰고 끝낸다. 50ms를 넘은 왕복이 `stalls`다. 끝낼 때 진행 중이던 왕복이 50ms를 넘었으면 그것도 넣는다. 별도 프로세스라 도구의 다른 일이 멈춤으로 보이지 않는다.

**`decide.py`의 순수 함수** (`requests`는 `(시작 ms, 응답 ms, 상태, outcome, reason, 번호, 직접 광고 여부)` 목록. 통계는 앞의 다섯 값을 `measure.decision_stats`에 넘겨 구한다):

```python
GUARD_BEFORE_MS, GUARD_AFTER_MS, MAX_EXCLUDED = 200, 1500, 0.25
def excluded_windows(stalls): ...            # [(시작-200, 끝+1500)], 겹치면 합친다
def outside(requests, windows): ...          # 시작 시각이 어느 구간에도 없는 요청(양 끝 포함해 뺀다)
def normal_problems(stats): ...              # FILLED_none 비율 < 0.99, 200이 아닌 응답 > 0.001, p95 > 100, p99 > 200
def fault_problems(stats, requests): ...     # 200이 아닌 응답 > 0.001, 200 응답 중 직접 광고가 없는 것 > 0
def whole_only_problems(result, fault): ...  # dropped > 0, generator_limit이나 generator_limit_warm이 있음, serving이 죽음. 장애면 upper_ms_exact가 없거나 > 1000, 보낸 호출 수를 읽지 못했거나(None) > 500
def round_invalid(result, stalls, fault): ...# 아래의 무효 조건
```

**무효 조건** (지금 도구의 `invalid_reasons`에 더한다)
- 뺀 요청의 비율이 0.25를 넘는다. 왕복 기록이 없다. 모의 DSP가 죽었다
- 장애 조건에서 **멈춤 자체**(`stalls`의 시작~끝)가 본 부하 첫 1초와 겹친다. 앞뒤로 넓힌 제외 구간으로 보지 않는다
- 단계를 시작하기 전에 그 `RUN`의 결정이 DB에 있다. 한 `RUN` 안에서 번호가 겹치거나 기록한 번호의 수가 요청 수와 다르다

본 부하나 데우는 단계가 목표보다 적게 나간 것(`generator_limit`, `generator_limit_warm`, 단계마다의 `measure.load_shortfall`)은 지금 도구처럼 무효가 아니라 **불통과**다. 느려진 앱 때문일 수 있어 다시 재면 나쁜 결과가 빠진다. 앱 없이 모의 DSP만 데우는 단계가 실패하면 지금의 `check_mock`처럼 측정을 멈춘다.

**회차:** 조건 4개(`normal-1000`, `delay-500`, `delay-1000`, `error-500`) × jar 2개(`before`, `after`) × 3회. 회차마다 새 인프라 → 모의 DSP를 앱 없이 1,000 RPS 8초 두 번 → 앱 기동 → 250 RPS 10초 → 500 RPS 10초 → 목표 부하 30초 → 본 부하 30초. 홀수 회차는 before를, 짝수 회차는 after를 먼저 잰다.

| | before | after |
|---|---|---|
| jar | `--before-jar`로 받은 것 | 지금 빌드한 앱 jar |
| `--adlab.dsp.max-concurrent` | 40 | 80 |
| `--adlab.dsp.min-budget` | 주지 않음 | 50ms |

`APP_ARGUMENTS`에 이미 `max-concurrent=40`이 있으므로 뒤에 붙이지 않고 **그 항목을 바꾼 목록**을 만든다. `Session`에 `app_arguments`(기본값 `APP_ARGUMENTS`)를 두고 `Run.app()`과 `describe()`가 같은 목록을 쓴다.

- 회차마다 적용한 인자, 두 jar의 SHA-256, 왕복 기록 전체, 전체와 멈춤 제외의 통계와 판정, DSP 호출 수, 커밋 뒤 503 건수(503을 받은 요청 번호 중 그 세션의 결정이 DB에 있는 것)를 남긴다. 연결 오류는 섞지 않는다.
- 무효 회차는 이유와 함께 `replaced/`로 옮기고 다시 잰다. 조건·jar마다 추가 시도는 3번까지이고, 그래도 무효면 그 조건은 "판정 못 함"이다.
- 앱을 내린 뒤 모의 DSP가 `GET /mock-dsp/v1/stats`에 200을 주고 로그에 `OutOfMemoryError`가 없는지 본다.
- 잠금, 시작 전 확인, 컨테이너·볼륨의 안전 확인, 결과 재사용 규칙은 `settle.py`가 `run.py`의 것을 쓰는 방식을 그대로 따른다. 구성 해시에 두 jar, `decide.py`, `rtt.py`, **측정 날짜**를 넣어, 코드나 날짜가 다른 회차를 `--resume`이 섞지 않게 한다. `before`와 `after`의 SHA가 같으면 시작하지 않는다.
- 요약 `m6-summary.json`: 조건·jar마다 전체와 멈춤 제외 각각의 p50/p95/p99, `FILLED` 비율, 503 비율, DSP 호출 수, 서킷이 열린 상한, 멈춤 횟수와 뺀 비율의 중앙값·최소·최대, 회차별 판정과 무효 이유. `after`는 3회가 모두 통과해야 통과다. `before`는 값만 적는다.
- 명령: `python3 bench/decide.py --before-jar <jar> [--smoke] [--resume]`. `--smoke`는 `normal-1000`과 `delay-500`만 짧게 1회, 배터리 허용, 판정하지 않음.

- [ ] **1. 순수 함수의 실패하는 테스트 `test_decide.py`:** 경계값마다 한 건씩. 구간 합치기, 시작이 정확히 경계인 요청, 비율이 정확히 0.99·0.001·0.25, p95가 정확히 100, 상한이 1000.0과 1000.4, 호출 500과 501, 연결 오류(`HTTP_0`)가 200이 아닌 응답에 들어감, DSP 광고만 있는 `PARTIAL`은 장애 조건에서 불통과, `dropped`가 0이어도 `generator_limit`이 있으면 불통과, DSP 호출 수가 `None`이면 불통과이고 0건은 통과, 데우는 단계의 부하 부족은 유효한 불통과, 두 jar의 실행 명령과 환경 기록에 `max-concurrent`가 정확히 한 번씩 들어감, 멈춤이 1,100ms에 시작하면 유효하고 900ms면 무효, 번호가 겹치면 무효, 요청이 0건이면 통과가 아님, 회차 순서, 날짜가 바뀌면 재사용하지 않음
- [ ] **2. 구현하고 확인:** `cd bench && python3 -m unittest` 통과. 기존 테스트의 단언은 바꾸지 않는다
- [ ] **3. `rtt.py`를 컨테이너로 확인:** 부하 없이 5초 돌려 `count > 500`. `docker pause`로 `rtt-echo`를 200ms쯤 멈추면 `stalls`에 1건이 남는다
- [ ] **4. Task 3이 끝난 뒤 `--smoke` 통과.** 끝나고 컨테이너, 볼륨, 프로세스가 남지 않는다

---

### Task 5: 측정과 문서

- [ ] **1. 준비:** `./gradlew test` 전체 통과 → 두 jar 빌드. 변경 전 jar는 `87a1a6b`를 별도 폴더에 복제해 빌드하고, 저장소를 바꾸지 않는다
- [ ] **2. 코드와 도구를 Codex로 리뷰**하고, 타당한 지적을 고친다. **측정은 리뷰가 끝난 코드로 한다**
- [ ] **3. 본 측정:** 전원 연결, 다른 컨테이너와 Java 작업이 없을 때 `python3 bench/decide.py --before-jar ...`. 24회, 약 1시간
- [ ] **4. 결과가 기준에 못 미치면 그대로 적는다.** 기준이나 제외 규칙을 고치지 않는다. 도구나 코드의 결함이 원인이면 결함과 첫 결과를 함께 적고, 고친 뒤 24회를 모두 다시 잰다
- [ ] **5. 문서**

| 문서 | 내용 |
|---|---|
| `docs/performance/2027-01-decision-throughput.md`, `results/m6-summary.json` | 질문, 환경, 조건, 전체와 멈춤 제외, 판정, 무효 회차, 한계 |
| `docs/performance/2027-01-core-flow.md` | 수치는 그대로. M2a의 "가능성"에 확인한 원인과 새 문서 링크만 더한다 |
| `docs/adr/0005`, `0006` | 바꾼 값과 이유, 바꾸기 전 값 |
| `docs/operations.md` | `min-budget`, 상한 80, 서킷 200건, 기동 실패 조건, `no_time` 지표 |
| `README.md`, `docs/test-report.md`, `docs/spec/decisions.md`, `docs/ai-review-log.md`, `bench/README.md` | 결과 표, 새 테스트, 건수, 리뷰 기록 |

- [ ] **6. 문서를 Codex로 리뷰**하고, 수치를 `m6-summary.json`과 대조한다
- [ ] **7. 제출 문서에 반영할 문장**은 저장소에 적지 않고 사용자에게 따로 알린다

## 순서

Task 1과 4를 함께 시작한다. Task 2와 3은 같은 파일을 고치므로 1 → 2 → 3 차례로 한다. 4의 마지막 단계와 5는 3이 끝난 뒤다.
