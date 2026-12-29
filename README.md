# ad-lab

광고 기회에 결정을 내리고, 노출 이벤트를 Kafka로 받아 노출 하나에 한 번만 과금하는 흐름을 만들어 보는 개인 실험 프로젝트입니다.

특정 회사의 내부 시스템을 재현한 것이 아닙니다. 공개된 자료(IAB 표준 문서 등)를 바탕으로 문제를 직접 정의했고, 모든 데이터는 합성 데이터입니다. OpenRTB와 VAST는 일부만 흉내 냅니다.

## 구성

| 항목 | 내용 |
|---|---|
| 결정 | `POST /v1/ad-decisions`. 직접 광고를 고르고, 남는 자리는 mock DSP에 묻습니다. 결정은 바뀌지 않는 스냅샷으로 저장합니다. |
| 수락 | `POST /v1/ad-events`. Kafka broker가 저장을 확인한 뒤 202를 줍니다. 202는 과금 완료를 뜻하지 않습니다. |
| 처리 | worker가 이벤트를 읽어 분류하고 원장에 씁니다. 전달은 at-least-once이고, 과금 1회는 DB 유니크 제약으로 지킵니다. |
| mock DSP | `mock-dsp` 모듈. 지연, 오류, 잘못된 응답을 주입할 수 있습니다. |

Java 21, Spring Boot 4.2, PostgreSQL 18, Kafka 4.4를 씁니다. 앱 하나를 `serving`(결정), `collector`(이벤트 수락), `worker`(처리) 역할로 나눠 실행할 수 있습니다.

성능과 장애 측정 결과는 [docs/performance/2027-01-core-flow.md](docs/performance/2027-01-core-flow.md)에, worker의 병목을 찾아 묶음 처리로 고치고 다시 잰 결과는 [docs/performance/2026-12-30-worker-batch.md](docs/performance/2026-12-30-worker-batch.md)에 있습니다.

아직 하지 않은 것: 캠페인 관리 API, 일별 정산과 마감, 예산·빈도 제한, 대사. 범위는 [docs/spec/decisions.md](docs/spec/decisions.md)에 있습니다.

## 요구 사항

- JDK 21
- Docker (Docker Compose 포함)
- 아래 예시 명령에는 `curl`, `jq`, `openssl`도 필요합니다.

## 테스트

```bash
./gradlew test
```

테스트는 Testcontainers로 PostgreSQL과 Kafka를 직접 띄우므로 Docker가 실행 중이어야 합니다. 아래의 로컬 실행과는 별개입니다.

## 로컬 실행

모든 명령은 저장소 루트에서 실행합니다. 5433, 9092, 8093, 8080 포트가 비어 있어야 합니다.

### 1. 빌드와 인프라

```bash
./gradlew :bootJar :mock-dsp:bootJar
docker compose up -d --build --wait
```

### 2. 토큰과 서명 키

비밀값은 저장소에 두지 않습니다. 로컬에서 쓸 값을 만들어 `.env.local`(git 제외)에 둡니다.

```bash
cat > .env.local <<EOF
export ADLAB_CLIENTS_PLAYER=$(openssl rand -hex 16)
export ADLAB_TOKEN_ACTIVEKEYID=k1
export ADLAB_TOKEN_KEYS_K1=$(openssl rand -hex 32)
export ADLAB_OPS_TOKEN=$(openssl rand -hex 16)
EOF
```

### 3. 애플리케이션

터미널 하나를 더 열어 실행합니다. 모든 역할이 8080 포트의 한 프로세스에서 돕니다.

```bash
source .env.local
java -jar build/libs/ad-lab-0.0.1-SNAPSHOT.jar --spring.profiles.active=local
```

역할을 나눠 실행하려면 이 명령 대신 아래 [역할을 나눠 실행](#역할을-나눠-실행)의 명령을 씁니다.

`Started AdLabApplication`이 보이면 원래 터미널에서 데모 데이터를 넣습니다. 어느 방식으로 실행하든 필요합니다. 표는 앱이 처음 뜰 때 만들어지며, 여러 번 넣어도 결과는 같습니다.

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

`outcome`이 `FILLED`이고 광고 2개가 옵니다. `placementId`를 `vod-preroll`, `contentType`을 `VOD`로 바꾸면 두 번째 광고는 mock DSP에서 옵니다(`source`가 `DSP`).

결정 전체의 시간 예산은 200ms입니다. 앱을 막 띄운 직후에는 예산을 넘겨 503(`retryable: true`)이 되거나, DSP를 처음 부를 때 제때 답을 받지 못해 `PARTIAL`(`reason: DSP_TIMEOUT`)이 될 수 있습니다. 위 명령을 다시 실행하면 됩니다.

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

202와 `{"eventId":"...","status":"ACCEPTED"}`가 옵니다. 503이면 같은 `EVENT`를 그대로 다시 보냅니다. `occurredAt`은 결정 시각부터 15분(재생 허용 시간) 안이어야 과금됩니다. 시계 오차는 앞뒤로 5초까지 허용합니다.

마지막 `curl`을 몇 번 더 실행해도 원장은 늘지 않습니다.

### 6. 원장 확인

```bash
docker compose exec -T postgres psql -U adlab -d adlab -c \
  "SELECT impression_id, entry_type, amount_milli_krw, business_date FROM ledger WHERE impression_id = '$IMPRESSION_ID'"
```

`CHARGE` 한 건이 보입니다. 금액 단위는 1/1000원이며, CPM 10,000원인 광고의 노출 1회는 10000입니다. 처리는 비동기이므로 비어 있으면 잠시 후 다시 확인합니다.

운영 API로도 조회할 수 있습니다.

```bash
curl -sS -H "X-Ops-Token: $ADLAB_OPS_TOKEN" \
  "http://127.0.0.1:8080/v1/billing/ledger?impressionId=$IMPRESSION_ID" | jq
```

## 역할을 나눠 실행

3단계의 `java -jar` 명령 대신 터미널 세 개에서 각각 실행합니다. 먼저 각 터미널에서 `source .env.local`을 합니다. 데모 데이터는 3단계와 똑같이 넣습니다.

```bash
java -jar build/libs/ad-lab-0.0.1-SNAPSHOT.jar --spring.profiles.active=local --adlab.roles=serving --server.port=8080
```

```bash
java -jar build/libs/ad-lab-0.0.1-SNAPSHOT.jar --spring.profiles.active=local --adlab.roles=collector --server.port=8081
```

```bash
java -jar build/libs/ad-lab-0.0.1-SNAPSHOT.jar --spring.profiles.active=local --adlab.roles=worker --server.port=8082
```

결정은 8080에, 이벤트는 8081에 보냅니다. 5단계 `curl`의 포트를 8081로 바꾸면 됩니다. 수동 재처리 API(`POST /v1/ops/events/replay`)는 worker(8082)에만 있습니다.

## 끝내기

앱은 각 터미널에서 Ctrl+C로 끕니다.

```bash
docker compose down
```

데이터는 볼륨에 남아 있어 다시 켜면 이어서 쓸 수 있습니다. **저장한 데이터까지 지우고 처음부터 하려면** 대신 아래 명령을 씁니다.

```bash
docker compose down -v
```

2단계를 다시 실행하면 서명 키가 바뀌어, 이전 결정에서 받은 추적 토큰은 403이 됩니다.

## 문서

- [docs/spec/decisions.md](docs/spec/decisions.md): 확정한 범위와 명세에서 바꾼 것
- [docs/ai-review-log.md](docs/ai-review-log.md): AI 리뷰에서 나온 지적과 처리
