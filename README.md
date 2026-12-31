# ad-lab

광고 결정, 재생 이벤트 수락, 과금 원장 기록을 구현한 개인 프로젝트다. 공개 자료를 참고한 개인 설계이며 특정 회사의 시스템이 아니다. DSP(광고주를 대신해 광고 자리에 입찰하는 외부 서버)는 이 저장소의 가짜 서버이고, 데이터는 모두 합성 데이터다. OpenRTB와 VAST는 일부만 구현했다. Java 21, Spring Boot, PostgreSQL, Kafka로 만들었다.

**노출 하나에는 한 번만 과금한다.**

## 푸는 문제

재생기는 광고를 보여 준 뒤 "노출됐다"는 이벤트를 보낸다. 이 이벤트는 그대로 믿고 한 번씩 더하면 안 된다.

- 응답을 못 받은 재생기는 같은 이벤트를 다시 보낸다. ID를 바꿔 보낼 수도 있다.
- 처리하던 worker가 중간에 죽으면 같은 메시지를 다시 읽는다. 두 번 더하면 광고주에게 두 번 청구한다.
- 받았다고 답해 놓고 잃어버리면 청구가 빠진다.

## 해법

- 결정(어떤 광고를 어떤 단가로 내보낼지)을 DB에 커밋한 뒤에만 추적 토큰을 준다([ADR 0001](docs/adr/0001-commit-decision-before-token.md)).
- 노출당 `CHARGE` 1건은 DB 유니크 인덱스로 지킨다([ADR 0002](docs/adr/0002-charge-once-with-unique-index.md)).
- Kafka broker가 저장을 확인한 뒤에만 202를 준다. 202는 과금 완료를 뜻하지 않는다([ADR 0003](docs/adr/0003-accept-after-broker-ack.md)).
- 처리에 실패한 메시지는 건너뛰지 않는다. DB에 커밋한 뒤에 offset을 커밋한다([ADR 0004](docs/adr/0004-never-skip-failed-messages.md)).

**결과:** 초당 3,000건의 이벤트를 걸자 worker가 밀려, 원장이 초당 647건씩 늘었고 마지막 응답 뒤 81.0초가 더 걸렸다. 시간의 대부분이 DB와 Kafka의 응답 대기임을 확인하고, 메시지를 묶어 처리하게 고쳐 같은 조건에서 다시 쟀다. 원장 증가는 초당 2,724건(4.2배 이상), 과금 완료는 0.2초가 됐다. 묶음 처리는 들어오는 속도를 따라갔으므로 새 처리 한계는 재지 못했다. 한편 광고 결정은 초당 1,000건 목표를 온전히 만족하지 못했다. 노트북 한 대의 값이며 운영 성능이 아니다([전후 측정](docs/performance/2026-12-30-worker-batch.md)).

## 구성

```mermaid
flowchart LR
    player["재생기"] -->|"광고 결정"| serving
    player -->|"재생 이벤트"| collector
    subgraph app["광고 앱 (역할을 나눠 실행 가능)"]
        serving["serving<br/>결정"]
        collector["collector<br/>수락"]
        worker["worker<br/>분류·과금"]
    end
    dsp["가짜 DSP"]
    kafka[["Kafka"]]
    db[("PostgreSQL")]
    serving --> db
    serving -->|"남는 자리 입찰"| dsp
    collector -->|"저장 확인 뒤 202"| kafka
    kafka --> worker
    worker --> db
```

`serving`, `collector`, `worker`는 한 jar의 역할이며 설정 `adlab.roles`로 켠다. 기본은 한 프로세스가 모두 맡는다.

## 노출 하나가 한 번만 과금되기까지

```mermaid
sequenceDiagram
    participant P as 재생기
    participant S as serving
    participant C as collector
    participant K as Kafka
    participant W as worker
    participant D as PostgreSQL
    P->>S: 광고 결정 요청
    S->>D: 결정과 광고 조건 커밋
    S-->>P: 광고, impressionId, 추적 토큰
    P->>C: 노출 이벤트와 토큰
    C->>C: 토큰 서명·기한 확인
    C->>K: 이벤트 저장
    K-->>C: 저장 확인
    C-->>P: 202 ACCEPTED
    K->>W: 메시지 묶음
    W->>D: 분류, CHARGE, 수신 위치를 한 트랜잭션으로 커밋
    W->>K: offset 커밋
    Note over W,K: DB 커밋 뒤 offset 커밋 전에 죽으면
    K->>W: 같은 메시지를 다시 전달
    W->>D: 수신 위치가 이미 있음 (REPLAYED, 원장 변화 없음)
```

Kafka 전달은 at-least-once다. 같은 메시지를 다시 읽는 것은 막지 않고, 다시 읽어도 원장이 늘지 않게 한다. 중복은 세 겹으로 거른다. 수신 위치(토픽, 파티션, offset), 발행자별 이벤트 ID, 노출당 `CHARGE` 1건 제약이다.

## 결과

**아래는 노트북 한 대에 앱, DB, Kafka, 부하 발생기를 함께 올려 잰 값이며 운영 성능이 아니다.** 조건마다 3회의 중앙값이고, 본 부하는 30초다.

| 확인한 것 | 결과 | 근거 |
|---|---|---|
| 3,000 EPS(초당 이벤트), consumer 3개의 원장 증가. 한 건씩 → 묶음 200 | 647 → 2,724건/초(4.2배 이상, 새 한계는 재지 못함) | [전후 측정](docs/performance/2026-12-30-worker-batch.md#측정) |
| 같은 조건에서 마지막 응답 뒤 과금 완료까지 | 81.0초 → 0.2초 | [전후 측정](docs/performance/2026-12-30-worker-batch.md#측정) |
| 500·1,000 EPS에서 요청 안 직접 처리와 Kafka 방식의 202 응답 | p99 6.4\~10.6ms로 비슷. 이 규모만으로는 Kafka가 필요하다는 근거가 없다 | [M1](docs/performance/2027-01-core-flow.md#m1-수락-방식) |
| 광고 결정 750 RPS(초당 요청) | 503 없음, p99 63.2ms | [M2a](docs/performance/2027-01-core-flow.md#m2a-광고-결정의-처리-한계) |
| 광고 결정 1,000 RPS (**목표 미달**) | p99 200.5ms, 503 1.1%, 결정의 약 80%가 DSP를 부르지 못함 | [M2a](docs/performance/2027-01-core-flow.md#m2a-광고-결정의-처리-한계) |
| DSP 500ms 지연, 500 RPS. 격리(동시 호출 상한·서킷) 끔 → 켬 | p99 111 → 22ms, DSP 호출 15,001 → 76건. 503은 양쪽 모두 0%. 켠 동안에는 DSP 광고를 채우지 못한다 | [M2b](docs/performance/2027-01-core-flow.md#m2b-dsp-장애-격리-500-rps) |
| 500 EPS에서 worker를 `kill -9`하고 5초 뒤 재시작 | 누락·중복·예상 밖 과금·금액 오류 0(6회). 첫 커밋까지 40.5초(`session.timeout.ms` 45초), 5.5초(10초) | [M3](docs/performance/2027-01-core-flow.md#m3-worker-강제-종료-500-eps) |
| 3,000 EPS, 묶음 처리에서 worker 강제 종료 | 누락·중복·예상 밖 과금·금액 오류 0(3회). 다만 종료 직전 적체가 50\~55건뿐이었다 | [강제 종료](docs/performance/2026-12-30-worker-batch.md#강제-종료) |
| 한 건씩 처리와 묶음 처리의 저장 결과 비교 | 고정 seed 5개, 각 300건에서 네 표의 분류·과금 필드가 같음(다른 트랜잭션과 경쟁하지 않을 때) | [확인 방법](docs/performance/2026-12-30-worker-batch.md#과금이-같다는-것을-확인한-방법) |

강제 종료 결과의 정답은 "202를 받았거나 토픽에 남은 노출"이다. 그 밖의 요청까지 저장됐다는 뜻은 아니다. 묶음 처리 전의 코드는 태그 `worker-one-by-one`에 있다. 전후 표의 "한 건씩"은 지금 코드에서 묶음 크기를 1로 둔 것이라 그 태그의 코드와 완전히 같지는 않다.

자동 테스트 409건(앱 393건, 가짜 DSP 16건)은 2027-01-01의 전체 실행에서 실패 0이다. 무엇을 어떤 테스트로 확인했는지는 [테스트 리포트](docs/test-report.md)에 있다.

## 빠른 실행

JDK 21, Docker(Compose 포함), `curl`, `jq`, `openssl`이 필요하다. 5433, 9092, 8093, 8080 포트를 비운 뒤 저장소 루트에서 실행한다.

```bash
./gradlew :bootJar :mock-dsp:bootJar
docker compose up -d --build --wait

cat > .env.local <<EOF
export ADLAB_CLIENTS_PLAYER=$(openssl rand -hex 16)
export ADLAB_TOKEN_ACTIVEKEYID=k1
export ADLAB_TOKEN_KEYS_K1=$(openssl rand -hex 32)
export ADLAB_OPS_TOKEN=$(openssl rand -hex 16)
EOF
source .env.local
java -jar build/libs/ad-lab-0.0.1-SNAPSHOT.jar --spring.profiles.active=local
```

데모 데이터를 넣고 광고 결정, 노출 이벤트, 원장 확인까지 해 보는 절차는 [운영 안내](docs/operations.md#로컬-실행)에 있다.

## 구현한 범위

| 영역 | 내용 |
|---|---|
| 결정 | 지면·기기 검증, 직접 광고 선택, 남는 자리의 DSP 입찰, 결정 저장과 추적 토큰. 같은 재생 세션·광고 구간의 재요청은 저장한 결정으로 응답 |
| 시간 예산과 격리 | 결정 200ms 예산, DB 구간 동시 실행 상한, DSP 시간 제한·동시 호출 상한·Circuit Breaker |
| 수락 | 토큰 확인, broker 저장 확인 뒤 202. 비교용으로 요청 안에서 처리하는 `sync` 방식 |
| 과금 | 분류(중복, 격리, 미매칭), 노출당 `CHARGE` 1건, 추가만 하는 원장, 묶음 처리와 한 건 처리 전환 |
| 운영 | 이벤트·결정·원장 조회 API, 미매칭 이벤트의 수동 재처리, Prometheus 지표 |
| 가짜 DSP | 지연, 오류, 잘못된 응답 주입 |

## 한계

- 모든 측정은 노트북 한 대의 값이다. broker는 1대이고 본 부하는 30초다. broker 장애, 장시간 안정성, 여러 대로 나눠 띄운 구성은 모른다.
- 묶음 처리의 새 처리 한계는 재지 않았다. 광고 결정이 1,000 RPS에서 밀린 원인은 확정하지 않았다.
- 광고 결정은 초당 1,000건 목표를 온전히 만족하지 못했다. 그 목표도 장비 때문에 처음의 5,000건에서 낮춘 값이다([확정 결정](docs/spec/decisions.md)).
- 강제 종료는 worker만 시험했다. collector와 DB의 강제 종료는 시험하지 않았다.
- Kafka의 보존 기간(기본 7일)을 넘긴 메시지는 처리하지 못했어도 지워질 수 있다. worker가 그보다 오래 멈춰 있으면 202를 준 이벤트도 과금되지 않을 수 있다. 토픽의 보존 기간은 따로 정하지 않았다.
- 앱의 `session.timeout.ms`는 Kafka 기본값(45초)이라, worker가 죽으면 그만큼 처리가 멈출 수 있다.
- 추적 토큰은 서버가 발급한 노출인지만 확인한다. 광고가 실제로 화면에 나왔는지는 확인하지 못한다.
- 미매칭 이벤트의 재처리는 수동이다. 격리한 이벤트를 다시 처리하는 API는 없다.
- 운영 지표(actuator)는 인증 없이 같은 포트로 열린다. `local` 프로파일은 `127.0.0.1`에만 연다.
- 캠페인 관리 API, 일별 정산과 마감, 예산·빈도 제한, 대사, VAST 응답 생성은 없다.

## 테스트 실행

```bash
./gradlew test
```

JDK 21과 Docker가 필요하다. Testcontainers로 PostgreSQL과 Kafka를 직접 띄우고, 가짜 DSP는 별도 프로세스로 띄운다. 위의 로컬 실행과는 별개다. 측정 도구의 검산 테스트는 `cd bench && python3 -m unittest -v`로 따로 돌린다.

## AI 사용

코드와 테스트는 대부분 AI가 썼다. 무엇을 맡겼고 결과를 어떻게 확인했으며 어디까지 확인하지 못했는지는 [AI를 쓴 개발 과정](docs/ai-workflow.md)에 있다.

## 문서

| 문서 | 내용 |
|---|---|
| [결정 기록(ADR)](docs/adr/README.md) | 중요한 선택, 검토한 대안, 치른 값 |
| [테스트 리포트](docs/test-report.md) | 불변식과 테스트의 대응, 검증하지 않은 것 |
| [운영 안내](docs/operations.md) | 실행, API, 설정, 지표, 점검 절차 |
| [핵심 흐름 성능 측정](docs/performance/2027-01-core-flow.md) | 수락 방식, 결정 한계, DSP 장애, 강제 종료 |
| [worker 묶음 처리 측정](docs/performance/2026-12-30-worker-batch.md) | 원인 찾기와 전후 비교 |
| [명세 기준과 확정 결정](docs/spec/decisions.md) | 범위와 명세에서 바꾼 것 |
| [측정 도구](bench/README.md) | 조건, 판정 기준, 다시 돌리는 법 |
| [AI를 쓴 개발 과정](docs/ai-workflow.md), [AI 리뷰 기록](docs/ai-review-log.md) | 역할, 검증 방법, 리뷰 지적과 처리 |
