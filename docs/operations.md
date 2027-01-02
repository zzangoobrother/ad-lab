# 운영 안내

앱을 띄우고, 쓰고, 문제가 생겼을 때 점검하는 절차다. 명령과 경로는 저장소 루트를 기준으로 한다. 프로젝트 소개는 [README](../README.md)를 본다. 이 저장소의 실행 구성은 로컬 확인용이며 운영 배포 구성이 아니다.

## 요구 사항

- JDK 21
- Docker (Docker Compose 포함)
- 아래 예시 명령에는 `curl`, `jq`, `openssl`도 필요하다.

## 테스트

```bash
./gradlew test
```

테스트는 Testcontainers로 PostgreSQL과 Kafka를 직접 띄우므로 Docker가 실행 중이어야 한다. 아래의 로컬 실행과는 별개다.

## 로컬 실행

모든 명령은 저장소 루트에서 실행한다. 5433, 9092, 8093, 8080 포트가 비어 있어야 한다.

### 1. 빌드와 인프라

```bash
./gradlew :bootJar :mock-dsp:bootJar
docker compose up -d --build --wait
```

PostgreSQL(5433), Kafka(9092), 가짜 DSP(8093)가 뜬다. 모두 `127.0.0.1`에만 연다.

### 2. 토큰과 서명 키

비밀값은 저장소에 두지 않는다. 로컬에서 쓸 값을 만들어 `.env.local`(git 제외)에 둔다.

```bash
cat > .env.local <<EOF
export ADLAB_CLIENTS_PLAYER=$(openssl rand -hex 16)
export ADLAB_TOKEN_ACTIVEKEYID=k1
export ADLAB_TOKEN_KEYS_K1=$(openssl rand -hex 32)
export ADLAB_OPS_TOKEN=$(openssl rand -hex 16)
EOF
```

### 3. 애플리케이션

터미널 하나를 더 열어 실행한다. 모든 역할이 8080 포트의 한 프로세스에서 돈다.

```bash
source .env.local
java -jar build/libs/ad-lab-0.0.1-SNAPSHOT.jar --spring.profiles.active=local
```

역할을 나눠 실행하려면 이 명령 대신 아래 [역할을 나눠 실행](#역할을-나눠-실행)의 명령을 쓴다.

`Started AdLabApplication`이 보이면 원래 터미널에서 데모 데이터를 넣는다. 어느 방식으로 실행하든 필요하다. 표는 앱이 처음 뜰 때 만들어지며, 여러 번 넣어도 결과는 같다.

```bash
docker compose exec -T postgres psql -U adlab -d adlab -v ON_ERROR_STOP=1 < scripts/demo-data.sql
```

### 4. 광고 결정

```bash
source .env.local

DECISION=$(curl -sS http://127.0.0.1:8080/v1/ad-decisions \
  -H "X-Client-Token: $ADLAB_CLIENTS_PLAYER" -H 'Content-Type: application/json' \
  -d '{"playbackSessionId":"demo-'"$(openssl rand -hex 8)"'","breakId":"break-01","placementId":"live-midroll",
       "deviceType":"CTV","contentType":"LIVE","viewerKey":"synthetic-viewer-01",
       "requestedAds":2,"breakDurationSec":60}')
echo "$DECISION" | jq
```

`outcome`이 `FILLED`이고 광고 2개가 온다. `placementId`를 `vod-preroll`, `contentType`을 `VOD`로 바꾸면 두 번째 광고는 가짜 DSP에서 온다(`source`가 `DSP`).

결정 전체의 시간 예산은 200ms다. 앱을 막 띄운 직후에는 예산을 넘겨 503(`retryable: true`)이 되거나, DSP 광고를 얻지 못해 `PARTIAL`이 될 수 있다(처음 부를 때 제때 답을 받지 못하면 `reason: DSP_TIMEOUT`, 남은 시간이 모자라 부르지 않으면 `DSP_REJECTED`). 위 명령을 다시 실행하면 된다(세션 ID가 새로 만들어진다).

요청의 ID는 `[A-Za-z0-9._:-]` 1~64자, `requestedAds`는 1~2, `breakDurationSec`는 1~60, `deviceType`은 `CTV`·`MOBILE`·`WEB`·`TABLET`이다. 본문은 8KiB까지다. 같은 `playbackSessionId`와 `breakId`로 다시 요청하면 저장한 결정을 돌려준다. 내용이 다르면 409 `DECISION_CONFLICT`, 재생 허용 시간이 지났으면 410 `DECISION_EXPIRED`다.

### 5. 노출 이벤트

```bash
IMPRESSION_ID=$(echo "$DECISION" | jq -r '.ads[0].impressionId')
TRACKING_TOKEN=$(echo "$DECISION" | jq -r '.ads[0].trackingToken')
EVENT='{"schemaVersion":1,"eventId":"demo-event-'"$(openssl rand -hex 8)"'","source":"player",
  "impressionId":"'"$IMPRESSION_ID"'","type":"IMPRESSION",
  "occurredAt":"'"$(date -u +%Y-%m-%dT%H:%M:%SZ)"'","trackingToken":"'"$TRACKING_TOKEN"'"}'

curl -sS -i http://127.0.0.1:8080/v1/ad-events \
  -H "X-Client-Token: $ADLAB_CLIENTS_PLAYER" -H 'Content-Type: application/json' -d "$EVENT"
```

202와 `{"eventId":"...","status":"ACCEPTED"}`가 온다. 503이면 같은 `EVENT`를 그대로 다시 보낸다. `occurredAt`은 결정 시각부터 15분(재생 허용 시간) 안이어야 과금된다. 시계 오차는 앞뒤로 5초까지 허용한다.

마지막 `curl`을 몇 번 더 실행해도 원장은 늘지 않는다.

`source`는 토큰의 주인(`adlab.clients`의 clientId)이어야 하고 다르면 403 `SOURCE_MISMATCH`다. 토큰의 서명, 수신 기한(결정 후 7일), `impressionId`가 맞지 않으면 403 `INVALID_TOKEN`이다. `type`은 `IMPRESSION`, `START`, `FIRST_QUARTILE`, `MIDPOINT`, `THIRD_QUARTILE`, `COMPLETE`, `ERROR`, `SKIP`이며 과금하는 것은 `IMPRESSION`뿐이다.

### 6. 원장 확인

```bash
docker compose exec -T postgres psql -U adlab -d adlab -c \
  "SELECT impression_id, entry_type, amount_milli_krw, business_date FROM ledger WHERE impression_id = '$IMPRESSION_ID'"
```

`CHARGE` 한 건이 보인다. 금액 단위는 1/1000원이며, CPM 10,000원인 광고의 노출 1회는 10000이다. `business_date`는 `occurredAt`의 `Asia/Seoul` 날짜다. 처리는 비동기이므로 비어 있으면 잠시 후 다시 확인한다.

운영 API로도 조회할 수 있다.

```bash
curl -sS -H "X-Ops-Token: $ADLAB_OPS_TOKEN" \
  "http://127.0.0.1:8080/v1/billing/ledger?impressionId=$IMPRESSION_ID" | jq
```

## 역할을 나눠 실행

3단계의 `java -jar` 명령 대신 터미널 세 개에서 각각 실행한다. 먼저 각 터미널에서 `source .env.local`을 한다. 데모 데이터는 3단계와 똑같이 넣는다.

```bash
java -jar build/libs/ad-lab-0.0.1-SNAPSHOT.jar --spring.profiles.active=local --adlab.roles=serving --server.port=8080
```

```bash
java -jar build/libs/ad-lab-0.0.1-SNAPSHOT.jar --spring.profiles.active=local --adlab.roles=collector --server.port=8081
```

```bash
java -jar build/libs/ad-lab-0.0.1-SNAPSHOT.jar --spring.profiles.active=local --adlab.roles=worker --server.port=8082
```

결정은 8080에, 이벤트는 8081에 보낸다. 5단계 `curl`의 포트를 8081로 바꾸면 된다. 수동 재처리 API(`POST /v1/ops/events/replay`)와 [정산 API](#일별-마감)는 worker(8082)에만 있다. 이벤트·결정·원장 조회 API는 모든 역할에 있다.

## 끝내기

앱은 각 터미널에서 Ctrl+C로 끈다.

```bash
docker compose down
```

데이터는 볼륨에 남아 있어 다시 켜면 이어서 쓸 수 있다. **저장한 데이터까지 지우고 처음부터 하려면** 대신 아래 명령을 쓴다.

```bash
docker compose down -v
```

2단계를 다시 실행하면 서명 키가 바뀌어, 이전 결정에서 받은 추적 토큰은 403이 된다. 데이터를 남긴 채 키를 바꿀 때는 아래 [서명 키를 바꿀 때](#서명-키를-바꿀-때)를 따른다.

## 설정

Spring Boot의 방식대로 명령줄 인자(`--adlab.kafka.max-batch=1`)나 환경 변수(`ADLAB_KAFKA_MAXBATCH=1`)로 덮어쓴다. 설정은 기동할 때 읽으므로 바꾸면 다시 띄운다.

### 비밀값 (기본값 없음)

| 설정 | 의미 |
|---|---|
| `adlab.clients.<clientId>` | `X-Client-Token` 값. 비어 있거나 겹치면 기동 실패. `clientId`가 이벤트의 `source`가 된다 |
| `adlab.token.active-key-id` | 새 토큰에 서명할 키 ID. 해당 키가 없으면 기동 실패 |
| `adlab.token.keys.<keyId>` | HMAC 서명 키. 32바이트보다 짧으면 기동 실패 |
| `adlab.ops.token` | `X-Ops-Token` 값. 비우면 운영 API가 모두 401, 클라이언트 토큰과 같으면 기동 실패 |

### 역할과 결정

| 설정 | 기본값 | 의미 |
|---|---|---|
| `adlab.roles` | `serving,collector,worker` | 이 프로세스의 역할. 모르는 이름이면 기동 실패 |
| `adlab.intake` | `kafka` | `kafka`(저장 확인 뒤 202) 또는 `sync`(요청 안에서 처리) |
| `adlab.serving.budget` | `200ms` | 결정 전체의 시간 예산. 넘으면 503 |
| `adlab.serving.play-window` | `15m` | 결정 뒤 재생 허용 시간 |
| `adlab.serving.receive-window` | `7d` | 결정 뒤 이벤트를 받는 기한 |
| `adlab.serving.db-concurrency` | `16` | 결정의 DB 구간 동시 실행 수 |

### 정산

| 설정 | 기본값 | 의미 |
|---|---|---|
| `adlab.settlement.catch-up-timeout` | `30s` | worker가 기준 위치까지 처리하기를 기다리는 시간 |
| `adlab.settlement.lock-timeout` | `30s` | 다른 마감이 끝나기를 기다리는 시간. 넘으면 `IN_PROGRESS` |
| `adlab.settlement.socket-timeout` | `10m` | 마감·현황 조회가 쓰는 DB 연결의 네트워크 시간 제한. 다른 요청은 5초 그대로다 |

### DSP

| 설정 | 기본값 | 의미 |
|---|---|---|
| `adlab.dsp.base-url` | 빈 값 | 비면 DSP를 부르지 않는다. `local` 프로파일은 `http://127.0.0.1:8093` |
| `adlab.dsp.buyer-id` | `mock-dsp` | DSP 광고의 `campaign_ref`에 남는 값 |
| `adlab.dsp.allowed-media-hosts` | `media.example` | VAST의 미디어 URL로 허용하는 호스트 |
| `adlab.dsp.max-budget` | `80ms` | DSP 호출 시간의 상한 |
| `adlab.dsp.reserve` | `85ms` | 저장과 응답에 남기는 시간. DSP에는 남은 예산에서 이 값을 뺀 만큼(상한 `max-budget`)만 쓴다 |
| `adlab.dsp.min-budget` | `50ms` | 보내기 직전에 남은 DSP 시간이 이보다 적으면 부르지 않는다 |
| `adlab.dsp.max-concurrent` | `80` | 동시 호출 상한 |
| `adlab.dsp.isolation-enabled` | `true` | `false`면 동시 호출 상한과 서킷만 끈다. 시간 제한은 남는다 |
| `adlab.dsp.open-state-duration` | `5s` | 서킷이 열려 있는 시간 |

서킷은 최근 200건으로 판단한다. 200건이 모이기 전에는 열리지 않으며, 실패율이 50% 이상이면 열리고 반쯤 열린 상태에서 3건을 시험한다. 이 값들은 코드에 고정돼 있다. 요청이 적으면 200건이 모이는 데 오래 걸려 장애를 늦게 알아챈다.

다음 설정이면 **기동에 실패**한다. `base-url`이 비어 있어도 검사한다.

- `min-budget`이 음수다
- `min-budget`이 `max-budget` 이상이다(DSP를 부를 시간이 나오지 않는다)
- `reserve` + `min-budget`이 `adlab.serving.budget` 이상이다(위와 같다)

`max-budget`을 50ms 이하로 낮추려면 `min-budget`도 함께 낮춘다.

### 이벤트와 Kafka

| 설정 | 기본값 | 의미 |
|---|---|---|
| `adlab.kafka.topic` | `ad.raw-events.v1` | 원본 이벤트 토픽 |
| `adlab.kafka.group-id` | `ad-billing-v1` | worker의 consumer 그룹 |
| `adlab.kafka.partitions` | `6` | 토픽을 만들 때의 파티션 수 |
| `adlab.kafka.replicas` | `1` | 토픽을 만들 때의 복제 수 |
| `adlab.kafka.concurrency` | `3` | worker의 consumer 수 |
| `adlab.kafka.retry-interval` | `1s` | 처리에 실패한 메시지를 다시 처리하기까지의 간격. 횟수 제한은 없다 |
| `adlab.kafka.max-pending` | `2000` | broker 확인을 기다리는 수락 요청의 상한. 넘으면 429 |
| `adlab.kafka.max-batch` | `200` | worker가 한 트랜잭션으로 처리하는 최대 메시지 수(1~1000). 1이면 한 건씩 |

유실에 관계된 값은 코드에 고정돼 있다. producer는 `acks=all`, idempotence를 켜고 저장 확인을 500ms까지 기다린다. consumer는 auto commit을 끄고 `auto.offset.reset=earliest`다. `session.timeout.ms`는 바꾸지 않아 Kafka 기본값(45초)이며 `spring.kafka.consumer.properties.session.timeout.ms`로 바꿀 수 있다.

### DB와 서버

`application.yml`의 값이다.

| 설정 | 값 |
|---|---|
| `spring.datasource.hikari.maximum-pool-size` | 20 |
| `spring.datasource.hikari.connection-timeout`, `validation-timeout` | 250ms |
| PostgreSQL 드라이버 `connectTimeout`, `socketTimeout` | 1초, 5초 |
| `management.endpoints.web.exposure.include` | `health,prometheus` |

`local` 프로파일은 `server.address=127.0.0.1`, PostgreSQL `127.0.0.1:5433`, Kafka `127.0.0.1:9092`를 설정한다. actuator는 인증 없이 앱과 같은 포트로 열리므로 외부에 노출하지 않는다.

## 운영 API

모든 요청에 `X-Ops-Token`이 필요하다. 토큰이 없거나 틀리면 401이다.

| 요청 | 역할 | 내용 |
|---|---|---|
| `GET /v1/ad-events/{source}/{eventId}` | 모두 | 이벤트의 처리 상태. 없으면 404 |
| `GET /v1/decisions/{decisionId}` | 모두 | 결정과 광고 스냅샷. 없으면 404 |
| `GET /v1/billing/ledger?impressionId=` | 모두 | 노출의 원장 행. 없으면 빈 목록 |
| `POST /v1/ops/events/replay?limit=` | worker | `PENDING_MATCH` 재처리. `limit`은 1~1,000, 기본 100. 응답은 `{"replayed":N}` |
| `GET /v1/billing/daily?date=` | worker | 날짜의 현황 또는 확정한 정산. [일별 마감](#일별-마감) |
| `POST /v1/billing/daily/{date}/finalize` | worker | 마감. 본문은 없거나 `reviewToken`, `reviewNote`. [일별 마감](#일별-마감) |

이벤트 조회의 응답은 `eventId`, `status`, `billingOutcome`, `impressionId`, `reason`이다.

| 저장 상태 | `status` | `billingOutcome` |
|---|---|---|
| `CHARGED` | `PROCESSED` | `CHARGED` |
| `METRIC_ONLY` | `PROCESSED` | `NOT_CHARGED` |
| `BUSINESS_DUPLICATE` | `PROCESSED` | `DUPLICATE` |
| `PENDING_MATCH` | `PENDING_MATCH` | `PENDING` |
| `QUARANTINED` | `QUARANTINED` | `REJECTED` |

404는 아직 처리하지 않았을 때도 나온다. 202 직후에는 잠시 뒤 다시 조회한다.

## 일별 마감

하루치 원장을 확정하는 절차다. 업무일은 `occurredAt`의 `Asia/Seoul` 날짜이고, 업무일 D는 D+2 00:00(`Asia/Seoul`)부터 마감할 수 있다. 자동 실행은 없으므로 직접 호출한다. 역할을 나눴으면 포트는 8082다.

### 1. 현황 확인

```bash
source .env.local
SETTLE_DATE=2027-01-01   # 마감할 업무일로 바꾼다

curl -sS -H "X-Ops-Token: $ADLAB_OPS_TOKEN" \
  "http://127.0.0.1:8080/v1/billing/daily?date=$SETTLE_DATE" | jq
```

확정 전이면 `status`가 `PROVISIONAL`이다. 아직 배정하지 않은 그날의 과금·정정, 앞선 업무일의 미배정 금액(`unsettledEarlier`), 미해결 기록의 건수를 보여 주며 아무것도 저장하지 않는다. 확정한 날짜면 `FINALIZED`와 저장한 정산을 돌려준다.

### 2. 마감

```bash
curl -sS -X POST -H "X-Ops-Token: $ADLAB_OPS_TOKEN" \
  "http://127.0.0.1:8080/v1/billing/daily/$SETTLE_DATE/finalize" | jq
```

- 첫 마감은 원장에서 가장 이른 업무일부터 한다. 그 뒤는 하루씩 순서대로 한다. 과금이 없는 날도 건너뛰지 않는다. 늦은 과금이나 정정도 없으면 0원으로 마감한다.
- 마감 요청은 그 시점의 토픽 위치까지 worker가 처리하기를 최대 30초 기다린다.
- 확정한 날짜를 다시 부르면 저장한 결과를 돌려준다. 확정한 정산은 바꿀 수 없다.
- 늦게 온 과금은 다음 정산의 `lateCharges`에 들어간다.
- 금액은 milli-KRW이고 `totalKrw`만 원이다. 반올림은 총액에 한 번만 하며 차이는 `roundingMilliKrw`에 남는다.
- 동기 요청이라 마감이 끝날 때까지 응답이 없다. 호출하는 쪽과 프록시의 시간 제한을 따로 맞춘다.

앞의 5단계에서 생긴 과금은 업무일이 오늘이라, 이틀 뒤에야 마감할 수 있다.

### 3. 보류되면

보류하면 409이고 아무것도 저장하지 않는다. 응답의 `code`, `retryable`, `details`를 본다.

| `code` | 뜻 | 확인할 것 |
|---|---|---|
| `TOO_EARLY` | D+2 00:00 전 | `details.closableAt` 이후에 다시 부른다 |
| `OUT_OF_ORDER` | 먼저 마감할 날짜가 있음 | `details.nextDate`부터 마감한다 |
| `UNPROCESSED_EVENTS` | 처리하지 않은 메시지가 있음 | `details.partitions`의 건수를 보고 [과금이 밀린다](#과금이-밀린다)를 따른다. `counted`가 `false`면 시간 안에 세지 못한 것이라 DB의 잠금과 부하를 본다. 처리한 뒤 다시 부른다 |
| `REVIEW_REQUIRED` | 확인해야 할 내용이 있음 | 아래를 확인하고 토큰과 사유를 보낸다 |
| `IN_PROGRESS` | 다른 마감이 진행 중 | 잠시 뒤 다시 부른다 |

`REVIEW_REQUIRED`의 `details`에는 세 가지가 있다.

- `issues`: 미해결 수신 기록의 상태, 사유, 영향별 건수다. 영향(`impact`)이 `NONE`이 아닌 것이 있으면 확인해야 한다. `MISMATCH`는 이미 있는 과금의 금액·통화·정책이 결정과 다른 것이다. `ESTIMATED`는 단가를 아는 미과금 노출이다. `estimatedMilliKrw`는 그 예상 금액이며, 같은 노출의 기록이 여러 건이어도 한 번만 더한다. `UNKNOWN_AMOUNT`는 금액을 알 수 없는 기록이며 건수가 `unknownAmountCount`다.
- `lostMessages`: 처리하기 전에 지워진 메시지의 파티션별 건수다. 되살릴 수 없으므로 보존 기간과 worker가 멈췄던 기간을 확인한다.
- `replacedSourceLogs`: 처리 여부를 알 수 없는 이전 토픽이다. 토픽을 다시 만든 적이 있는지 확인한다.

미해결 기록은 아래처럼 본다. 이미 확인해 정산에 남긴 기록은 상태가 바뀌지 않는 한 나오지 않는다.

```bash
docker compose exec -T postgres psql -U adlab -d adlab -c \
  "SELECT issue_date, state, reason, impact, publisher_id, event_id, impression_id, snapshot_milli_krw,
          source_log, partition_no, log_offset
   FROM billing_unresolved_receipt WHERE issue_date <= DATE '$SETTLE_DATE'
   ORDER BY issue_date, source_log, partition_no, log_offset LIMIT 100"
```

`PENDING_MATCH`와 `QUARANTINED`의 뜻은 아래 [문제가 생겼을 때](#문제가-생겼을-때)에 있다. 확인한 뒤 응답의 `reviewToken`과 사유(1\~500자)를 보낸다.

```bash
curl -sS -X POST -H "X-Ops-Token: $ADLAB_OPS_TOKEN" -H 'Content-Type: application/json' \
  "http://127.0.0.1:8080/v1/billing/daily/$SETTLE_DATE/finalize" \
  -d '{"reviewToken":"<보류 응답의 값>","reviewNote":"<확인한 사유>"}' | jq
```

확인한 뒤에 내용이 달라졌으면 토큰이 맞지 않아 다시 `REVIEW_REQUIRED`가 온다. 새 내용을 보고 새 토큰을 보낸다.

### 보류가 아닌 실패

| 응답 | 확인할 것 |
|---|---|
| 400 `INVALID_REQUEST` | 날짜 형식(`yyyy-MM-dd`), `reviewToken`과 `reviewNote`를 함께 보냈는지 |
| 503 `SETTLEMENT_UNAVAILABLE` | 토픽의 위치를 믿을 수 없다. broker 상태를 본다. 로그에 원인이 남는다. 토픽의 끝이 지난 마감의 위치보다 앞이어도 이 응답이다 |
| 503 `STORAGE_UNAVAILABLE` | DB 오류. 로그 `저장소 오류`의 `cause` |

### 수신 기록을 지우지 않는다

마감은 지난 기준 위치부터 수신 기록(`event_receipt`)의 수를 세어 처리가 끝났는지 판정한다. 아직 마감하지 않은 구간의 기록을 지우면 처리하지 않았거나 지워진 메시지로 보인다. 미해결 기록도 여기서 찾는다. 같은 메시지를 다시 읽었을 때 거르는 데도 쓴다. 지금은 지우는 기능이 없다. 나중에 정리할 때 남겨야 하는 기록은 [확정 결정](spec/decisions.md#수신-기록의-보존)에 있다.

## 지표

각 프로세스의 `/actuator/prometheus`에서 읽는다. 상태 확인은 `/actuator/health`다. 저장소에는 Prometheus 서버, 대시보드, 알림 규칙이 없다.

| 지표 (Micrometer 이름) | 태그 | 의미 |
|---|---|---|
| `adlab.decision` | `outcome`, `reason` | 광고 결정의 시간과 결과. 실패는 `outcome=error` |
| `adlab.dsp.call` | `result`: `bid`, `no_bid`, `timeout`, `error`, `invalid`, `bulkhead`, `circuit_open`, `no_time` | DSP 호출의 시간과 결과 |
| `adlab.dsp.inflight` | | DSP를 보낼 때의 동시 호출 수 |
| `adlab.event.intake` | `result`: `accepted`, `unavailable`(503), `overloaded`(429), `rejected`(그 밖의 4xx), `other` | 수락 요청의 시간과 결과 |
| `adlab.event.processed` | `disposition`: `REPLAYED`, `DUPLICATE`, `QUARANTINED`, `PENDING_MATCH`, `METRIC_ONLY`, `CHARGED`, `BUSINESS_DUPLICATE` | 커밋이 끝난 처리 결과의 건수 |

Prometheus 이름은 `.`이 `_`로 바뀌고 시간 지표에는 `_seconds`, 카운터에는 `_total`이 붙는다(예: `adlab_event_processed_total`). worker에는 `kafka_consumer_fetch_manager_records_lag_max` 같은 consumer 지표도 나온다. 이 값은 읽어 간 위치 기준이라 0이어도 처리 완료를 뜻하지 않는다.

`adlab.event.intake`는 인터셉터까지 오지 않는 요청(415, 405 등)을 세지 않는다.

## 문제가 생겼을 때

### 과금이 밀린다

202를 받았는데 원장에 늦게 나타난다. 커밋한 offset과 토픽 끝의 차이를 본다.

```bash
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:19092 --describe --group ad-billing-v1
```

몇 초 간격으로 두세 번 실행해 `CURRENT-OFFSET`(처리한 위치)과 `LOG-END-OFFSET`(들어온 위치)이 각각 움직이는지 본다. `LAG` 하나만으로는 원인을 알 수 없다.

- `CURRENT-OFFSET`이 늘고 있으면 worker는 처리하고 있다. `LAG`이 줄면 따라잡는 중이고, 늘면 도착이 더 빠르다. 계속 늘면 `adlab.kafka.max-batch`가 1로 내려가 있지 않은지 확인한다. consumer 수(`adlab.kafka.concurrency`, 파티션 수까지)와 worker 프로세스를 늘릴 수 있다. 묶음 처리에서 consumer를 3개에서 6개로 늘린 측정에서는 3,000 EPS의 처리량 이득이 없었고 CPU만 늘었다([측정](performance/2026-12-30-worker-batch.md#측정)).
- `LAG`이 있는데 `CURRENT-OFFSET`이 멈춰 있으면, 출력에 그 파티션을 맡은 consumer(`CONSUMER-ID`)가 있는지 본다. 없으면 worker가 떠 있지 않거나 파티션을 아직 받지 못한 것이다. 있으면 로그에서 처리 실패를 찾는다. 실패한 메시지는 건너뛰지 않으므로 원인(DB 연결, 스키마, 코드)을 고쳐야 그 파티션이 다시 나아간다.
- **적체가 오래가면 보존 기간을 확인한다.** 보존 기간(기본 7일)을 넘긴 메시지는 처리하지 못했어도 지워질 수 있다. 이 앱은 토픽의 보존 기간을 따로 정하지 않는다. 그 전에 풀지 못할 것 같으면 토픽의 `retention.ms`를 먼저 늘린다. 지워진 이벤트는 202를 받았더라도 과금되지 않는다. [일별 마감](#일별-마감)에서 `lostMessages` 건수로 드러나지만 되살리지는 못한다.

  ```bash
  docker compose exec kafka /opt/kafka/bin/kafka-configs.sh \
    --bootstrap-server kafka:19092 --alter --entity-type topics --entity-name ad.raw-events.v1 \
    --add-config retention.ms=2592000000
  ```

- `묶음 처리에 실패해 한 건씩 처리합니다` 경고가 반복되면 묶음이 롤백되고 한 건씩 처리하는 중이라 느려진다.
- worker를 강제로 끈 직후라면 `session.timeout.ms`(기본 45초)가 지나야 새 consumer가 파티션을 받는다.

### `PENDING_MATCH`

이벤트의 `impressionId`에 해당하는 결정 스냅샷이 없어 미뤄 둔 상태다. 정상 흐름에서는 생기지 않는다([확정 결정](spec/decisions.md#미매칭pending_match이-생기는-조건)). DB를 과거 시점으로 복구했는지 확인한다.

```bash
docker compose exec -T postgres psql -U adlab -d adlab -c \
  "SELECT publisher_id, event_id, impression_id, received_at FROM event_identity WHERE state = 'PENDING_MATCH' ORDER BY received_at"
```

자동 재처리는 없다. 결정 스냅샷이 돌아온 뒤 worker에 재처리를 요청한다. 스냅샷이 있는 이벤트만 다시 처리하며, `replayed`는 `PENDING_MATCH`를 벗어난 건수다.

```bash
curl -sS -X POST -H "X-Ops-Token: $ADLAB_OPS_TOKEN" \
  "http://127.0.0.1:8080/v1/ops/events/replay?limit=100"
```

역할을 나눴으면 포트는 8082다.

### `QUARANTINED`

과금하지 않고 따로 둔 이벤트다. 두 곳을 모두 본다. 수신 기록(`event_receipt`)은 **처음 받았을 때의 결과**라서, 미매칭으로 받았다가 재처리에서 격리된 이벤트는 여기에 `PENDING_MATCH`로 남아 있다. 지금 상태는 `event_identity`에 있다.

```bash
# 지금 격리 상태인 이벤트 (재처리에서 격리된 것 포함)
docker compose exec -T postgres psql -U adlab -d adlab -c \
  "SELECT publisher_id, event_id, impression_id, reason, received_at FROM event_identity WHERE state = 'QUARANTINED' ORDER BY received_at DESC LIMIT 50"

# 받을 때 격리한 메시지 (해석하지 못했거나 같은 ID의 다른 내용이라 event_identity에 없는 것 포함)
docker compose exec -T postgres psql -U adlab -d adlab -c \
  "SELECT source_log, partition_no, log_offset, publisher_id, event_id, reason, received_at FROM event_receipt WHERE disposition = 'QUARANTINED' ORDER BY received_at DESC LIMIT 50"
```

수신 기록의 `raw_payload`에는, 해석하지 못한 메시지면 받은 바이트 그대로가, 같은 ID의 다른 내용이면 비교에 쓰는 네 필드(스키마 버전, 노출 ID, 종류, 발생 시각)를 줄바꿈으로 이은 텍스트가 남는다.

| `reason` | 의미 |
|---|---|
| `FUTURE_OCCURRED_AT` | `occurredAt`이 받은 시각보다 5초 넘게 미래 |
| `OUTSIDE_PLAY_WINDOW` | 결정 시각 5초 전부터 재생 허용 시간 5초 뒤까지의 범위를 벗어남 |
| `UNSUPPORTED_BILLING_POLICY` | `CPM_V1`이 아닌 과금 정책 |
| `PAYLOAD_CONFLICT` | 같은 발행자·`eventId`로 다른 내용이 옴. 이미 저장된 식별 정보는 그대로다 |
| `CHARGE_MISMATCH` | 이미 있는 `CHARGE`의 금액·통화·정책이 결정 스냅샷과 다름. 가장 먼저 확인한다 |
| `NULL_VALUE`, `INVALID_JSON`, `INVALID_FIELD:*`, `MISSING_FIELD:*`, `INVALID_EVENT` | 토픽의 메시지를 이벤트로 해석하지 못함 |

격리한 이벤트를 다시 처리하는 API는 없다. 원장은 수정·삭제를 트리거로 막는다. 정정은 `ADJUSTMENT` 행을 추가하는 것으로 설계했지만 이를 쓰는 API는 아직 없다.

### 503이 나온다

| 응답 코드 | 어디 | 확인할 것 |
|---|---|---|
| `DECISION_UNAVAILABLE` | 광고 결정 | 200ms 예산 초과, DB 구간 자리(`db-concurrency`) 대기, DB 연결 실패, 토큰 서명 실패(로그 `응답 생성 실패`의 `keyId`). 같은 요청으로 다시 보낸다 |
| `INTAKE_UNAVAILABLE` | 이벤트 수락 | Kafka의 저장 확인이 500ms 안에 오지 않음(`sync` 방식이면 DB). `docker compose ps`로 broker를 본다. 같은 `eventId`로 다시 보낸다 |
| `STORAGE_UNAVAILABLE` | 그 밖의 요청 | DB 오류. 로그 `저장소 오류`의 `cause` |

503을 받은 이벤트가 토픽에 남았을 수도 있다. 같은 `eventId`로 다시 보내면 중복으로 처리되므로 과금은 늘지 않는다. 429 `INTAKE_OVERLOADED`는 저장 확인을 기다리는 요청이 `max-pending`에 닿은 것이다.

결정의 503이 부하와 함께 늘면 `adlab.decision`의 지연과 `adlab.dsp.call`의 결과를 함께 본다. 2027-01-02의 측정에서 정상 DSP, 1,000 RPS의 503은 전체 4.5%였고, 네트워크 멈춤 구간을 빼면 0건이었다([측정](performance/2027-01-decision-throughput.md#정상-dsp-1000-rps)). 로컬 Docker Desktop 환경의 값이다.

### `DSP_REJECTED`가 늘어난다

앱이 DSP를 부르지 않기로 한 결정의 사유다. 원인은 셋이며 `reason`만으로는 알 수 없다. `adlab.dsp.call`의 `result`별 건수가 어느 쪽에서 느는지 본다.

```bash
curl -sS http://127.0.0.1:8080/actuator/prometheus | grep '^adlab_dsp_call_seconds_count'
```

| `result` | 원인 | 확인할 것 |
|---|---|---|
| `circuit_open` | 서킷이 열려 있다 | 그 전에 늘어난 `timeout`, `error`, `invalid`를 보고 DSP 상태를 확인한다 |
| `bulkhead` | 동시 호출이 상한(`max-concurrent`)에 닿았다 | DSP 응답 시간(`bid`, `no_bid`, `timeout`의 시간)과 요청량을 본다 |
| `no_time` | 보내기 직전에 남은 시간이 `min-budget`보다 적다. DSP가 아니라 앱 쪽 지연이다 | `adlab.decision`의 지연, DB 상태와 연결 대기(`db-concurrency`)를 본다. `reserve`, `min-budget` 설정도 확인한다 |

서킷이 열려 있거나 상한에 닿은 동안에는 시간이 모자라도 `circuit_open`이나 `bulkhead`로 센다.

### 토픽을 다시 만들 때

토픽을 지웠다 다시 만들면 offset이 0부터 시작한다. 수신 위치에 토픽 ID를 넣어 옛 기록과 겹치지 않게 했지만, worker를 켠 채 다시 만들면 앞부분을 건너뛰거나 새 메시지를 재처리로 오인할 수 있다([확정 결정](spec/decisions.md#토픽을-다시-만들-때)). 자동으로 막지 않으므로 다음 순서를 지킨다.

1. 이벤트 수락(collector)을 멈춘다.
2. 위의 `kafka-consumer-groups.sh`로 모든 파티션의 `LAG`이 0인 것을 확인한다.
3. worker를 멈춘다.
4. 토픽을 지운다.

   ```bash
   docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
     --bootstrap-server kafka:19092 --delete --topic ad.raw-events.v1
   ```

5. 앱을 다시 띄운다. collector나 worker 역할이 기동하면서 설정한 파티션 수로 토픽을 만든다.

수신 기록은 지우지 않는다. 직전 정산의 토픽이 지금과 다르거나, 첫 마감에서 옛 토픽의 수신 기록이 남아 있으면 마감이 `REVIEW_REQUIRED`의 `replacedSourceLogs`로 알린다. 둘 다 없으면 알아내지 못한다. 옛 토픽에서 사라진 메시지가 몇 건인지는 알 수 없으므로, 2번의 `LAG` 확인을 했는지 확인한 뒤 사유를 남기고 마감한다.

### 서명 키를 바꿀 때

추적 토큰은 수신 기한(`receive-window`, 기본 7일)까지 유효하고, 같은 결정의 재요청은 처음 쓴 키로 토큰을 다시 만든다. 그래서 **이전 키를 7일 동안 남긴다.** 바로 지우면 이전 토큰의 이벤트는 403이 되고, 이전 결정의 재요청은 503이 된다.

1. 새 키를 추가한다(`ADLAB_TOKEN_KEYS_K2`). `ADLAB_TOKEN_ACTIVEKEYID`는 아직 `k1`로 두고 모든 프로세스를 다시 띄운다. collector가 새 키를 먼저 알아야 한다.
2. `ADLAB_TOKEN_ACTIVEKEYID=k2`로 바꾸고 다시 띄운다.
3. `k1`로 서명하는 프로세스가 더 없게 된 시점부터 7일(`receive-window`)이 지나면 `k1`을 지우고 다시 띄운다.
