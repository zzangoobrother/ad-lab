# 측정 도구

[구현 계획](../docs/superpowers/plans/2026-12-27-core-flow.md) Task 8의 M1~M3와 [worker 묶음 처리 계획](../docs/superpowers/plans/2026-12-29-worker-batch.md) Task 2의 M4를 돌린다. 앱 코드와 Gradle 빌드에는 들어가지 않는다.

## 필요한 것

- Docker(Compose 포함), Python 3(표준 라이브러리만), Java 21, k6(확인한 버전 v2.1.0)
- macOS(`caffeinate`, `pmset`, `java_home`, `sysctl`을 쓴다)
- 저장소 루트에서 `./gradlew :bootJar :mock-dsp:bootJar`

다음이면 무엇 때문인지 보여 주고 시작하지 않는다. 도구는 다른 것을 멈추지 않는다.

- 이 도구의 compose 프로젝트가 아닌 컨테이너가 돌고 있다.
- 같은 프로젝트인데 이 저장소의 `bench/compose.yml`로 만들지 않은 컨테이너가 있다.
- 같은 프로젝트의 볼륨에 이 저장소의 경로 라벨이 없거나 다르다. 컨테이너 없이 남은 볼륨도 본다. `down -v`를 하지 않고 끝낸다.
- CPU를 20% 넘게 쓰는 다른 Java 프로세스가 있다(Gradle 테스트 등).
- 전원이 배터리다.
- 디스크 여유가 20GB보다 적다.
- 쓰는 포트(15433, 19093, 18093, 17777, 18180~18182)를 누가 쓰고 있다.
- 다른 측정이 돌고 있다(잠금 파일 `~/.cache/ad-lab-bench/lock`).

조건이 끝날 때마다 다른 컨테이너, CPU를 쓰는 다른 Java 프로세스, 배터리 전원을 다시 확인한다. 하나라도 있으면 그 결과는 무효이고 `--resume`이 다시 잰다. 조건 도중에 시작해 끝나기 전에 사라진 작업은 잡지 못한다.

## 실행

```bash
python3 bench/run.py all --plan              # 예상 시간만 계산한다
python3 bench/run.py m1                      # M1 전체(조건마다 3회)
python3 bench/run.py m2 --resume             # 이미 잰 것은 건너뛰고 이어 돌린다
python3 bench/run.py m1 --only kafka-1000    # 조건 하나만
python3 bench/run.py m1 --reps 1              # 반복 횟수. 요약도 이 회차까지만 넣는다
python3 bench/run.py m4                      # M4. all에는 들어가지 않는다(--plan, --only, --resume, --smoke 가능)
python3 bench/run.py all --smoke             # 가장 낮은 부하로 짧게. 도구 확인용이며 수치는 쓰지 않는다
cd bench && python3 -m unittest -v           # 검산 테스트(Docker 없이 돈다)
```

`--seed`는 단가 배정과 중복 선택의 seed다.

결과에는 구성의 해시(`fingerprint`)가 붙는다. jar 2개, 도구 코드와 `compose.yml`, seed, 워밍업·본 부하 시간, 실행 환경(Docker CPU·메모리·버전, 컨테이너 상한, 이미지 ID, Java, k6 버전)이 모두 같은 결과만 `--resume`이 건너뛰고 요약이 합친다. 하나라도 바뀌면 처음부터 다시 잰다. 무효인 결과는 다시 재고, 실패했지만 유효한 결과는 건너뛰되 종료 코드 1에 반영한다. 부하 발생기 한계(앱이 포화돼 다시 재도 같은 조건 등)도 유효하면 끝난 결과로 본다.

## 구성

- compose 프로젝트 이름은 `ad-lab-bench-<저장소 절대 경로 해시 8자>`다. 볼륨에는 `com.adlab.bench.repo` 라벨로 저장소 경로를 붙인다.
- 인프라(`compose.yml`): PostgreSQL(CPU 2, 1.5GB), Kafka(CPU 2, 2GB), mock DSP(CPU 1, 768MB, 힙 512MB), 왕복 시험(`rtt-echo`, 32MB. M6만 쓰지만 함께 뜬다). 모두 `127.0.0.1`에만 열고, fsync 등 내구성 설정은 기본값이다. 조건마다 볼륨까지 지우고 새로 띄운다.
- 앱은 호스트에서 jar로 띄운다. 역할마다 프로세스 하나, 힙 1GB 고정. DB 풀, consumer 수, 파티션, 결정 예산, DSP 상한은 명령줄로 고정한다(`run.py`의 `APP_ARGUMENTS`). 환경 변수는 `PATH`, `HOME`, `LANG` 등과 `ADLAB_*` 비밀값만 넘긴다.
- Mock 이미지는 실행을 시작할 때 한 번 빌드한다. 시드 데이터를 넣은 뒤에는 `CHECKPOINT`와 `ANALYZE`를 하고 부하를 건다.
- k6에는 `PATH`, `HOME` 등과 스크립트가 쓰는 값만 넘긴다. 셸의 `K6_*` 설정은 끼지 않는다.
- 실행마다 결과 디렉터리 아래에 새 하위 디렉터리를 만들어 로그가 섞이지 않는다.
- k6도 같은 호스트에서 돈다. 앱, 컨테이너, 부하 발생기가 CPU를 나눠 쓰므로 절대 수치는 이 구성의 값이다.

## 조건

| 실험 | 조건 ID | 워밍업 + 본 부하 |
|---|---|---|
| M1 수락 방식 | `{sync,kafka}-{500,1000,3000}`, `kafka-c6-{1000,3000}` (EPS). kafka는 consumer 3개, `c6`은 6개(파티션 수와 같음) | 30초 + 30초 |
| M2a 결정 처리 한계 | `normal-on-{250,500,750,1000}` (RPS) | 30초 + 30초 |
| M2b DSP 장애 | `{normal,delay,error}-{on,off}-500` (on/off는 격리) | 30초 + 30초 |
| M3 worker 강제 종료 | `kill-500`, `kill-500-session10s` | 30초 + 30초, 본 부하 10초째에 `kill -9`, 5초 뒤 재시작 |
| M4 묶음 처리 | `{b1,b200}-c{3,6}-3000`, `{b1,b200}-c3-1000`, `b200-kill-3000-session10s` | 30초 + 30초. kill은 M3와 같은 절차 |

M4는 모두 kafka 방식이고, ID의 `b<N>`은 worker에만 주는 `--adlab.kafka.max-batch=<N>`(1이면 한 건씩 처리)이다. 비교하는 묶음 크기는 `run.py`의 `DEFAULT_MAX_BATCH`(200) 하나로 정한다. kill이 아닌 조건은 M1과 같은 실험이라 같은 값을 모은다. kill 조건은 3,000 EPS, consumer 3개, `session.timeout.ms` 10초이며 다시 띄운 worker도 같은 `max-batch`를 쓴다. 적체가 있을 때 죽이는 것이 목적이라 `backlogged_before_kill`과 경고는 정상이고, 판정에 영향이 없다(`kill.backlog_at_kill`로 적체를 확인한다). worker 로그의 `max.poll.records`가 조건과 다르면 무효다. `--smoke`는 `b200-c3-1000` 하나만 돈다.

M2a와 M2b는 `m2`로 함께 돌고 `normal-on-500`은 한 번만 재서 두 표가 같이 쓴다. 처리 한계(M1, M2a)와 장애(M2b, M3)를 나눈 것은, 포화된 부하에서는 장애의 영향과 처리량 부족을 구분할 수 없기 때문이다.

M1의 두 방식에서 collector는 같은 JVM 옵션과 풀을 쓴다. sync는 collector가 처리까지 하므로 worker를 띄우지 않는다. 반복마다 조건 순서를 바꾼다(그대로, 거꾸로, 절반 돌림). `--smoke`는 M1·M3의 가장 낮은 부하와, M2a의 가장 낮은 도착률과 M2b 전체를 돈다.

M2의 지면에는 30초 직접 광고가 하나뿐이라 모든 요청이 DSP를 부른다. 정상 지연은 30ms, 장애는 500ms 지연 또는 HTTP 500이다. 첫 M2 조건 직전에 Mock만 500ms 지연, M2의 가장 높은 도착률로 받아 보고(`mock-check.json`), 연결 오류나 부하 부족이 있으면 M2를 돌리지 않는다.

M2a에서는 다음을 따로 낸다. 503은 결정 자체가 실패한 것이라 어느 쪽에도 넣지 않는다.

- **DSP를 부르지 않음**: 부르지 않은 것이 확실한 결정만 센다. reason이 `DSP_REJECTED`(상한이나 서킷이 거절했거나, 남은 시간이 최소 예산보다 적음)이거나 `INSUFFICIENT_ELIGIBLE_ADS`·`NO_ELIGIBLE_AD`인 것이다. 뒤의 둘은 최소 예산이 생기기 전(2027-01-02 이전)의 앱이 예산이 모자랄 때 주던 사유다.
- **`DSP_TIMEOUT`**: 보낸 뒤 응답을 받고 해석·검증하는 일을 마감 안에 끝내지 못한 것이다. 최소 예산이 생기기 전의 앱에서는 보내기 전에 예산이 끝난 것도 섞여 있고, **요청별로는 구분할 수 없다.** 전체 합계로만 `dsp_attempts`를 함께 본다. `sent`는 실제로 보낸 호출(`adlab.dsp.inflight`의 표본 수), `timeout`은 `adlab.dsp.call`의 timeout 수, `ended_unsent`는 거절이 아닌데 보내지 못하고 끝난 호출(예산 소진이나 보내기 전 실패)이다. 앱 지표를 읽지 못하면 없음이다.

## M1, M3의 부하와 정답

- 결정 API 대신 `ad_decision`과 `served_ad`를 `COPY`로 넣고 추적 토큰을 도구가 서명한다. 시작할 때 앱이 만든 토큰과 대조해 다르면 멈춘다.
- 보내는 요청 수는 도착률 x 시간이다. 각 노출의 `IMPRESSION`을 한 번 보내고, 그중 5%는 같은 `eventId`로, 5%는 다른 `eventId`로 약 1.2초 안에 한 번 더 보낸다. 단가는 9,999 / 10,000 / 12,345원을 섞는다.
- 정답은 202를 받은 노출과, 202를 못 받았지만 수락 기록(kafka는 토픽 덤프, sync는 `event_receipt`)에 있는 노출이다. 원장과 양방향으로 비교하고 금액을 확인한다(`audit.py`).
- 202를 못 받은 요청의 저장 여부는 **`eventId` 단위**로만 안다(`non_202_event_ids`). 같은 ID를 두 번 보냈으면 어느 요청이 저장됐는지는 알 수 없다.
- 워밍업(`w-`)과 본 부하(`m-`)는 따로 검산한다. 워밍업이 다 처리되지 않으면 그 실행은 무효다.

## 유효, 통과

- **무효**(`valid=false`): 수락 기록을 끝까지 읽지 못했다, 400·403 같은 예상 밖 응답이 있다, 요청 기록과 k6 카운터가 다르다, k6가 비정상 종료했다, 워밍업이 처리되지 않았다, (M2) `HTTP_other`나 해석하지 못한 응답이 있다, (M3) 종료 직전에 부하나 worker가 없었다·종료 코드가 -9가 아니다·다시 띄운 worker가 정상이 아니다·`session.timeout.ms`가 조건과 다르다.
- **부하 발생기 한계**(워밍업은 `generator_limit_warm`, 본 부하는 `generator_limit`. 요약에 단계를 구분해 표시하고, 어느 쪽이든 `passed=false`다): k6가 반복을 버렸거나, `http_reqs`가 도착률 x 시간과 0.5%(최소 2건) 넘게 다르거나, 요청을 보낸 시간이 계획과 0.5초 넘게 다르다. 처리를 끝까지 했어도(`processed=true`) 정상 결과가 아니다(`passed=false`). 응답 시간과 완료 시간은 요약에 남고 조건에 표시가 붙는다. 그 값은 계획보다 낮거나 고르지 않은 부하의 값이다.
- **실패**(`passed=false`): 부하 발생기 한계이거나, 무효이거나, 원장이 정답과 다르거나, 202가 한 건도 없거나, 300초 안에 다 처리하지 못했거나, 앱 프로세스가 부하 중에 죽었다.
- 도중에 예외가 나도 어느 단계에서 왜 실패했는지 담은 결과 파일을 남기고 다음 조건으로 간다.
- 연결 오류와 클라이언트 시간 초과(상태 0)는 무효 사유가 아니라 결과다.

## 결과

`bench/work/results/<실험>/<조건>-r<회>.json`(시험 실행은 `work/smoke/`), 요약은 `work/results/<실험>-summary.json`이다. 같은 이름의 디렉터리에 앱과 k6의 로그, 요청 기록이 남는다. 결과마다 CPU, 메모리, Docker 자원과 컨테이너 상한, 이미지 ID, Java와 JVM 옵션, 앱에 준 인자, seed, 전원, jar의 SHA-256을 함께 적는다.

요약은 조건별 중앙값과 최소~최대다. 응답 시간과 비율은 유효한 반복에서, 완료 시간은 끝까지 처리한 반복에서만 낸다. 버려진 반복은 무효·실패를 포함해 워밍업과 본 부하를 나눠 적는다. 지표를 읽지 못한 값은 0이 아니라 없음이며 중앙값에서 뺀다.

| 값 | 뜻 |
|---|---|
| `accepted_ms` | 202를 받은 요청의 응답 시간(k6) |
| `completion.seconds_until_all_charged` | 본 부하의 첫 요청부터, 모두 처리된 것을 **처음 관측한** 때까지 |
| `completion.seconds_after_load_end` | 마지막 응답부터 그 관측까지 |
| `completion.interval_seconds` | 관측 간격(0.5초 대기 + 조회 시간). 완료 시각은 이 간격만큼 늦을 수 있다 |
| `completion.already_done_at_first_poll` | 참이면 부하가 끝난 뒤 첫 관측에서 이미 끝나 있었다. 위 두 값은 상한일 뿐이다 |
| `completion.created_at_based_seconds` | 보조 값. 첫 수신부터 마지막 원장 행의 `created_at`까지. `created_at`은 INSERT 직전 시각이라 커밋보다 이르다 |
| `throughput` (M1 kafka) | 부하 구간의 토픽 유입(`inflow`), 커밋 증가(`committed_increase`), 부하가 끝난 순간의 잔여 적체(`residual`, 앞뒤 표본을 직선으로 이어 구함). 잔여가 유입의 2% 이하면 `followed`(도착률을 따라감)이고 처리 한계는 알 수 없다. 넘으면 `per_second` = 커밋 증가 / 부하 시간이다. 유입이 도착률 x 시간보다 2% 넘게 적으면 `inflow_short`로 표시하고 결과의 `warnings`에 적는다 |
| `ledger_rate` (M1, M4의 kill이 아닌 조건) | 부하 중 원장 증가 속도. 본 부하의 첫 요청 시각부터 본 부하 시간(30초) 안에 있는 표본 중 원장 건수가 있는 첫 표본과 마지막 표본 사이의 증가 / 그 시간(초). k6를 띄운 뒤 첫 요청까지의 부하 없는 시간은 넣지 않는다. 첫 요청이 없으면 없음이다 |
| `series` (M1), `kill.series` (M3) | 0.5초 간격의 토픽 끝·커밋 offset 합과 수신·과금 건수(건수는 부하 중 2초 간격) |
| `db` (M1, M2) | 본 부하 중 5초마다(첫 표본은 2초) 읽은 PostgreSQL 컨테이너의 CPU 사용률(`docker stats`, CPU 하나가 100%)과 `pg_stat_activity`의 대기 이벤트. `idle` 연결은 빼고, 대기 없이 실행 중이면 `CPU`다. 표본이 30초에 6개라 경향만 본다. 모든 조건에서 같다. 요약에는 표본 수, 조회 오류 수, **표본당** 대기 이벤트 수를 적는다 |
| `load_pressure` | 부하를 못 냈을 때의 응답 p50, 도착률 x 응답 시간(동시 요청 수의 근사), k6 VU 수. 앱이 느려서 VU가 다 찼는지 본다 |
| `cpu_seconds` | 본 부하 시작부터 처리 완료까지 각 앱 프로세스가 쓴 CPU 시간(강제 종료한 worker는 종료 직전까지) |
| `kill` (M3) | 아래 'M3의 두 조건'을 본다 |

'모두 처리'는 kafka에서 수신 기록 수 = 토픽 메시지 수, 커밋 offset = 토픽 끝, 원장 = 정답이고, sync에서 원장 = 정답이고 수신 기록이 늘지 않는 것이다. 부하가 끝났을 시각부터 관측하므로 k6가 늦게 끝나도 완료 시각은 밀리지 않는다. offset은 `OffsetProbe.java`를 띄워 두고 묻는다(kafka 명령줄 도구는 매번 2초 가까이 걸린다).

## M2의 구간

- 요청마다의 기록으로 전체 30초와 **최초 차단 관측 전 / 후**를 낸다. 전 구간은 0.1초 안팎이라 요청이 적다. 요청 수를 함께 본다.
- 부하를 시작하고 5초 동안 serving의 지표를 약 55ms 간격으로 읽어 `circuit_open`(서킷이 열린 **뒤에 거절당한** 호출 수)이 처음 늘어난 때를 찾는다. 결과의 `first_block.lower_ms`~`upper_ms`는 **최초 차단을 관측한 구간**이지 서킷이 열린 시각이 아니다. 서킷은 첫 거절 전에 열리므로 실제로 열린 시각은 하한보다 조금 앞설 수 있다. 그 사이에 시작한 요청은 어느 쪽에도 넣지 않는다. 5초 뒤에 처음 차단되면 `blocked_after_poll_window`로 표시하고 전체만 낸다.
- 지표를 읽는 것은 차단이 있든 없든 모든 조건에서 5초 동안 한다. serving의 CPU 시간이 1~2초 늘 수 있다.
- 격리를 끈 조건은 서킷이 없으므로, **같은 장애·도착률·회차의 켬 실행에서 관측한 구간**으로 똑같이 나눈다. 요약 단계에서 계산한다.
- `dsp_calls`의 전/후(`bulkhead`, `circuit_open`, `timeout` 등)는 최초 차단을 관측한 **지표 스냅샷**과 시작·끝 지표의 차이다. 위의 요청 구간과 기준이 다르다. 요청 구간은 요청이 **시작한** 시각으로, 호출 수는 앱이 **결과를 기록한** 시각으로 나뉜다. `bulkhead` 거절은 서킷이 닫혀 있을 때만 생기므로 '전'이 정확하고, `timeout`은 열리기 전에 시작한 호출의 일부가 '후'에 잡힌다. '전'의 `circuit_open`은 관측 간격 동안의 거절이다.
- 앱 지표는 k6의 구간에 맞추지 않는다. 동시 호출 수는 호출이 끝날 때 기록되므로 최댓값의 전/후는 최초 차단을 본 0.3초 뒤를 경계로 삼는다.
- 동시 호출 최댓값은 `adlab.dsp.inflight`의 max를 쓰지 않는다. 그 값은 창을 줄이는 설정을 줘도 만료되지 않아 워밍업이 섞인다. 대신 1~200의 누적 버킷(`management.metrics.distribution.slo`)의 차이에서 구한다.
- serving이 죽어 지표를 읽지 못하면 호출 수와 동시 호출 수는 없음으로 남는다. k6의 요청 통계는 남는다.

## M3의 두 조건

도착률은 500 EPS다. 종료 직전에 토픽 끝과 커밋의 차이(`kill.backlog_at_kill`)를 읽고, 도착률 1초분보다 많으면 `backlogged_before_kill`과 결과의 `warnings`에 표시한다. 그때의 '따라잡은 시간'에는 처리량 부족이 섞인다.

worker를 다시 띄우기 직전에 파티션별 끝·커밋 offset을 읽고, 띄운 직후부터 0.5초 간격으로 offset을(수신·과금 건수는 2초 간격, 부하가 끝난 뒤에는 매번) 모아 `kill.series`에 남긴다. 두 조건의 관측 부하는 시간당 같다.

| 값 | 뜻 |
|---|---|
| `first_commit_seconds_after_restart` | 재시작 뒤 커밋 offset이 처음 늘기까지 |
| `caught_up_seconds_after_restart` | 재시작 시점의 토픽 끝까지 커밋하기까지(종료 동안 쌓인 적체를 따라잡은 시간) |
| `all_done_seconds_after_restart` | 본 부하 전체를 끝내기까지. 부하가 계속되므로 부하 시간에 묶인다 |
| `backlog_at_restart` | 재시작 시점의 끝 offset과 커밋 offset의 차이 |

죽은 consumer는 `session.timeout.ms`가 지나야 broker가 그룹에서 내보내고, 그때까지 새 worker는 파티션을 받지 못한다. 앱 설정 그대로(Kafka 기본 45초)와 `--spring.kafka.consumer.properties.session.timeout.ms=10000`을 잰다. 실제 적용된 값은 처음 worker와 다시 띄운 worker의 로그에서 각각 확인해 `session_timeout_ms_in_log`에 남긴다. 앱 기본값은 바꾸지 않는다.

## 한계

- k6, 앱, 컨테이너가 한 호스트의 CPU를 나눠 쓴다.
- `events.js`의 VU 상한은 4000이다. 파일 디스크립터의 soft 한도가 20,000보다 낮으면 도구와 자식 프로세스에서만 올리고 `open_files`에 남긴다.
- M1의 처리량과 DB 표본은 원인을 좁히는 근거이지 원인을 확정하지 않는다.
- **M1의 두 방식은 자원이 같지 않다.** collector의 조건은 같지만 kafka는 worker 프로세스(JVM 1GB, DB 풀 20)가 하나 더 있어 호스트의 CPU와 메모리를 더 쓴다. 결과의 `cpu_seconds`를 함께 본다.
- `smoke` 결과는 도구 확인용이다.

## M5 일별 정산

[일별 정산 설계](../docs/superpowers/specs/2027-01-01-daily-settlement-design.md)의 "측정과 기준"을 `settle.py`로 잰다. 기준은 측정 전에 정한 값이며 결과를 보고 고치지 않는다(`settle.py` 위쪽의 상수).

```bash
python3 bench/settle.py close                            # 마감 시간, 강제 종료, 부하 중 마감(조건마다 3회)
python3 bench/settle.py drain --before-jar <변경 전 jar>  # 적체 처리 속도, 변경 전과 후(3회씩)
python3 bench/settle.py close --smoke                    # 원장 1만 건, 1회. 도구 확인용이며 수치는 쓰지 않는다
python3 bench/settle.py close --resume                   # 같은 구성의 유효한 회차는 건너뛴다
```

시작하지 않는 조건, 잠금(`run.py`와 동시에 돌지 않는다), compose 프로젝트와 볼륨의 안전 확인은 위와 같다. `--smoke`만 배터리 전원을 허용한다. 이 도구의 compose 프로젝트에 남아 있던 컨테이너와 볼륨은 지우고 시작한다.

`drain`의 변경 전 jar는 결과 디렉터리에 복사해 그 복사본을 실행하며, 지금의 앱 jar와 SHA-256이 같으면 시작하지 않는다. `--resume`에서 `overlap-1m`의 회차를 하나라도 다시 재야 하면 원장 크기가 같도록 모든 회차를 다시 잰다. 반복 횟수는 고정이다(본 측정 3회, `--smoke` 1회). 같은 구성의 범위 밖 회차가 결과 디렉터리에 있으면 시작하지 않는다.

### 데이터

A는 KST 오늘의 3일 전, B는 2일 전이다. 결정과 단가는 `COPY`로 10만 건씩 넣고, `AcceptedEventCodec`과 같은 JSON을 노출 ID를 키로 `kafka-console-producer`에 넣어 worker가 과금하게 한다. 노출마다 이벤트는 하나다. 정답(노출 → 업무일, 단가)은 만들 때 정하며 DB에서 읽지 않는다. 수신 기록 수 = 토픽 메시지 수이고 원장이 정답과 같아진 뒤에 `CHECKPOINT`, `ANALYZE`를 하고 잰다.

### 조건

| 인프라 | 원장 | 조건 ID | 재는 것 | 기준 |
|---|---|---|---|---|
| 1 | A 10만 건 | `close-100k` | 마감 요청부터 응답까지 | 없음 |
| 2 | A 100만 건 | `close-1m` | 〃 | 중앙값 30초 이하 |
| 2 | 〃 | `kill-1m` | 배정 중 `kill -9` 뒤 재실행 | 3회 모두 차이 0 |
| 2 | A 마감 + B 100만 건 | `history-1m` | B의 마감 시간 | 없음 |
| 3 | A 100만 건 + 워밍업과 회차마다 오늘 약 8만 건 | `overlap-1m` | 3,000 EPS 30초를 받는 중의 A 마감 | 누락·중복 0, 마지막 응답 뒤 5초 안에 처리 완료, 오늘 이벤트가 A의 정산에 없음 |
| 회차와 jar마다 새로 | 비어 있음 + 이벤트 20만 건 | `drain-before`, `drain-after` | 적체 처리 속도 | 중앙값 감소 5% 이하 |

### 절차

- 반복 사이에는 `session_replication_role = replica`인 세션에서 그 날짜의 정산 행만 지우고 `VACUUM ANALYZE`, `CHECKPOINT`를 한다. 원장은 그대로다.
- `kill-1m`: DB 안에서 배정 SQL이 `active`인 backend를 2ms 간격으로 찾고, 찾는 즉시 도구가 띄운 worker의 PID에 SIGKILL을 보낸다. 그 backend가 `pg_stat_activity`에서 사라질 때까지와 그 backend의 `billing_statement` 잠금이 `pg_locks`에서 사라질 때까지를 잰다. 배정을 보지 못했거나, `billing_statement`에 행이 있고 검산이 깨끗하면(신호 전에 커밋) 버리고 다시 하며(추가 3회까지) `discarded`에 적는다. 그 밖에 정산 표에 한 행이라도 남았으면 원자성이 깨진 것이라 유효한 실패로 두고 `statement_table_rows`에 표별 행 수를 적는다. 표본이면 worker를 다시 띄우고, 초기화하지 않은 채 다시 마감한다.
- `overlap-1m`: 첫 요청에서 5초 뒤에 마감을 보낸다. 보낸 시각이 첫 요청 뒤 5±1초를 벗어나거나 부하가 끝난 뒤면 겹치게 재지 못한 것이라 무효다. 마감이 부하 도중에 끝났는지는 `finalized_during_load`에 기록만 한다. 처리 완료는 수신 기록 수 = 부하가 끝난 뒤 토픽의 메시지 수이고 원장 = 정답인 첫 표본이다. 오늘 이벤트는 A를 쌓은 뒤의 offset부터 토픽을 읽어 `audit.py`로 검산한다. 같은 노출을 다른 `eventId`로도 보내므로 원장만 보면 수락한 이벤트 하나가 사라진 것이 드러나지 않는다.
- `overlap-1m`의 워밍업: 첫 회차 전에 본 부하와 같은 도착률로 30초(`--smoke`는 10초) 부하를 한 번 건다. 노출 접두어는 `w`이고 판정에 넣지 않는다. 모두 처리된 것(토픽 검산, 수신 기록 수 = 토픽 메시지 수, 원장 = 정답)을 확인한 뒤 토픽의 offset을 잡는다. 처리되지 않으면 그 인프라의 회차는 무효다. 결과의 `warmup`에 남긴다.
- `drain`: 잴 jar로 앱을 한 번 띄워 마이그레이션과 토픽을 만들고 내린 뒤 20만 건을 쌓는다. worker(consumer 3개, 묶음 200)를 띄우고 `OffsetProbe`를 0.2초 간격으로 읽어, 커밋 offset이 처음 늘어난 표본부터 20만에 닿은 표본까지의 증가량 / 시간을 낸다. 회차마다 변경 전·후의 순서를 바꾼다. 수신 기록의 `received_at`은 처리 시각이 아니라 쓰지 않는다.

### 판정

회차마다 원장, 배정 표, 정산을 행 단위로 정답과 맞춘다. 금액이 같은 행이 서로 바뀌면 합계로는 드러나지 않기 때문이다.

| `check`의 값 | 뜻 |
|---|---|
| `missing` | 원장에 있어야 하거나 배정돼야 하는데 없는 노출 |
| `unexpected` | 정답과 다른 원장 행(노출, 업무일, 금액), 원장에 없는 배정 |
| `duplicated` | 원장이나 배정에 두 번 있는 것 |
| `wrong_statement` | 다른 날짜의 정산에 들어갔거나 들어가면 안 되는데 배정된 노출 |
| `wrong_totals` | 저장한 구분별 건수·금액이 배정 행의 합과 다름, 총액이 구분별 합과 다름, 원 단위 반올림이 다름, 정산이 없음, `billing_statement_cutoff`의 행이 날짜마다 파티션 수가 아니거나 `next_offset`의 합이 마감 때 토픽 끝의 합과 다름(`overlap-1m`은 워밍업까지의 끝 이상, 최종 끝 이하) |
| `difference_milli_krw` | 원장 합계 - (저장한 총액의 합 + 배정되지 않은 합계) |

- 모든 조건에서 위의 차이가 0이고 수신 기록 수 = 토픽 메시지 수여야 한다. 기준이 없는 `close-100k`, `history-1m`도 같다.
- 기준이 있는 조건은 유효한 회차가 3회 미만이면 통과가 아니다. 기준이 없는 조건도 3회 미만이면 미통과로 표시한다.
- `overlap-1m`의 부하가 계획대로 걸리지 않은 회차(`load_ok=false`)는 통과로 세지 않고 표시한다.
- **무효**(`valid=false`): 도중에 예외가 났다(`stage`, `error`), 다른 컨테이너·바쁜 Java·배터리가 보였다, `kill-1m`의 표본을 얻지 못했다, 오늘 이벤트를 검산할 수 없다, `overlap-1m`의 마감이 부하와 겹치지 않았다, 측정 중에 날짜가 바뀌었다, drain의 `max.poll.records`가 200이 아니거나 속도를 잴 수 없다. `--resume`이 다시 잰다.
- 마감이 200이 아니면 무효가 아니라 실패한 결과다. 유효한 회차 중 하나라도 실패했거나 마감 응답이 200이 아니면 그 조건은 통과가 아니다.

### 결과

`bench/work/results/m5/<조건>-r<회>.json`, 요약은 `bench/work/results/m5-summary.json`이다(`--smoke`는 `bench/work/smoke/`). 앱, jar(변경 전·후)와 도구의 SHA-256, seed, 환경, 컨테이너 자원을 함께 적는다. 요약은 같은 구성의 회차만 합친다.

결과 파일은 지우지 않는다. 다시 재는 회차의 앞 파일은 `m5/replaced/`에 시각을 붙여 옮긴다. `--resume`이 아니면 그 명령이 도는 조건의 앞 회차를 번호와 관계없이 모두 옮기고 시작하며, 다른 명령의 조건은 그대로 둔다. 같은 구성의 `replaced/`에 유효한 실패(`valid=true`, `passed=false`)가 하나라도 있으면 그 조건은 통과가 아니고 까닭에 "앞선 실행의 유효한 실패 N회"가 남는다. 중앙값은 지금 회차로만 낸다.

### M5의 한계

- 마감 시간은 HTTP 요청의 시간이며 Kafka 위치 조회와 수신 기록 확인이 들어간다. 배정 SQL만의 시간이 아니다.
- `kill-1m`의 연결·잠금 해제 시간은 `docker exec`로 조회하는 간격(0.1초 안팎)만큼 거칠다.
- `overlap-1m`의 완료 시각은 표본 간격만큼 늦을 수 있고, 표본을 읽는 `count(*)`가 큰 원장에서 DB에 부하를 준다. 그 조회 간격은 결과의 `sample_interval_seconds`에 남는다.
- `history-1m`과 A의 마감은 한 번 쌓은 원장에서 반복하므로 같은 데이터의 반복이다.
- 적체 처리 속도는 한 설정(consumer 3개, 묶음 200)에서 본 값이며 최대 처리량을 찾은 것이 아니다. 계속 받을 수 있는 이벤트 수(수락 한계)와도 다르다. 표본 간격(0.2초)이 처리 시간에 비해 크면 값이 거칠다.

## M6 결정 1,000 RPS

[광고 결정 1,000 RPS 설계](../docs/superpowers/specs/2027-01-02-decision-throughput-design.md)의 "측정과 기준"을 `decide.py`로 잰다. 기준은 측정 전에 정한 값이며 결과를 보고 고치지 않는다(`decide.py` 위쪽의 상수).

```bash
python3 bench/decide.py --before-jar <변경 전 jar>           # 조건 4개 x jar 2개 x 3회
python3 bench/decide.py --before-jar <변경 전 jar> --smoke   # normal-1000, delay-500을 짧게 1회. 도구 확인용, 판정 없음
python3 bench/decide.py --before-jar <변경 전 jar> --resume  # 같은 날 같은 구성의 유효한 회차는 건너뛴다
```

시작하지 않는 조건, 잠금, compose 프로젝트와 볼륨의 안전 확인은 위와 같다. `--smoke`만 배터리 전원을 허용한다. `after`는 지금 빌드한 앱 jar이고 `before`와 SHA-256이 같으면 시작하지 않는다.

| | before | after |
|---|---|---|
| `--adlab.dsp.max-concurrent` | 40 | 80 |
| `--adlab.dsp.min-budget` | 주지 않음 | 50ms |

- 조건: `normal-1000`, `delay-500`, `delay-1000`, `error-500`. 홀수 회차는 before를, 짝수 회차는 after를 먼저 잰다.
- 회차: 새 인프라 → 앱 없이 Mock(30ms)을 1,000 RPS 8초 두 번 → 앱 기동 → 250 RPS 10초 → 500 RPS 10초 → 목표 부하 30초 → 본 부하 30초. 두 번째 Mock 데우기에 실패, 부하 부족이 있으면 측정을 멈춘다.
- 본 부하 동안 `rtt.py`가 `rtt-echo`와 200바이트 왕복을 되풀이한다. 50ms를 넘은 왕복이 **멈춤**이고, 멈춤 0.2초 전부터 끝난 뒤 1.5초까지 시작한 요청을 뺀 것이 **멈춤 제외**다. 항상 전체를 먼저 본다.

### 판정

| 조건 | 기준 |
|---|---|
| 정상 DSP | `FILLED` 99% 이상, 200이 아닌 응답(연결 오류 포함) 0.1% 이하, p95 100ms 이하, p99 200ms 이하, 버려진 요청 0 |
| DSP 장애 | 200이 아닌 응답 0.1% 이하, 200 응답은 모두 직접 광고 포함, 서킷이 열린 상한 1,000ms 이하(반올림 전), DSP 호출 500건 이하, 버려진 요청 0 |

- 버려진 요청, 부하 발생기 한계(데우는 단계 포함), 서킷, DSP 호출 수, serving의 종료는 전체와 멈춤 제외에 똑같이 적용한다.
- `after`는 3회가 모두 통과해야 통과다. 유효한 실패가 하나라도 있으면(`replaced/`의 같은 구성 포함) 미통과, 실패 없이 유효한 회차가 3회가 안 되면 판정 못 함이다. `before`는 값만 적는다.
- **무효**: 위의 M1~M3 무효 조건, 다른 컨테이너·바쁜 Java·배터리, 뺀 요청이 25% 초과, 왕복 기록 없음, Mock이 죽었거나 `OutOfMemoryError`, (장애) 멈춤 자체가 본 부하 첫 1초와 겹침, 단계를 시작하기 전에 그 `RUN`의 결정이 DB에 있음, 요청 번호가 겹치거나 수가 다름. 부하 부족은 무효가 아니라 불통과다.
- 워밍업이나 본 부하 중에 serving 프로세스가 끝나거나 serving에 묻던 확인이 실패하면 값 없는 **유효한 불통과**로 남기고 다시 재지 않는다. DB나 Mock의 문제, 다른 무효 사유가 함께 있으면 무효다.
- 남은 회차 x 3분이 KST 자정까지 남은 시간보다 길면 시작하지 않고(`--smoke` 제외), 자정까지 3분이 안 되면 다음 회차를 시작하지 않는다. 날짜가 바뀌면 멈추고 그때 재던 회차는 결과에서 뺀다.
- 무효 회차는 `replaced/`로 옮기고 다시 잰다. 조건·jar마다 추가 시도는 3번까지이고, 다 쓰면 그 조건·jar의 남은 회차는 재지 않는다. 중단(Ctrl+C 등)한 회차는 세지 않는다.

### 결과

`bench/work/results/m6/<조건>-<before|after>-r<회>.json`, 요약은 `bench/work/results/m6-summary.json`이다(`--smoke`는 `bench/work/smoke/`). 회차마다 적용한 인자, 두 jar의 SHA-256, 왕복 기록(`rtt`), 전체와 멈춤 제외의 통계·판정(`verdict`), DSP 호출 수, 커밋 뒤 503 건수(`committed_503`: 503을 받은 본 부하 요청 중 결정이 DB에 있는 것)를 남긴다. 결과는 두 jar, 도구 코드, 실행 환경, **측정 날짜**가 같아야 이어 쓴다.
