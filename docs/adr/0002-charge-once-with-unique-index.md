# 0002. 노출당 과금 1건은 DB 부분 유니크 인덱스로 지키고 원장은 추가만 한다

## 상태

채택. 2026-12-27.

## 상황

- 같은 노출의 이벤트가 여러 번 올 수 있다. 클라이언트가 다시 보내고, Kafka가 다시 전달하고, 미매칭 재처리도 같은 노출을 만진다.
- 처리 경로가 여럿이다(한 건, 묶음, 재처리). worker도 여러 개가 동시에 돌 수 있다.

## 결정

- `ledger`에 `entry_type = 'CHARGE'`인 행만 대상으로 하는 유니크 인덱스 `ux_charge_per_impression`을 둔다.
- 과금은 `ON CONFLICT DO NOTHING`으로 넣는다. 이미 있으면 금액, 통화, 정책을 결정 스냅샷과 견주고, 다르면 `CHARGE_MISMATCH`로 격리한다.
- `ledger`의 `UPDATE`와 `DELETE`는 트리거로 막는다. 정정은 `ADJUSTMENT` 행을 더하는 것으로 한다.
- 그 앞에 두 겹을 더 둔다. 수신 위치(`event_receipt`의 기본 키)와 이벤트 ID(`event_identity`의 기본 키)다.

## 검토한 대안

기준 명세(저장소에 없음)의 아키텍처 초안에 있는 것이다.

| 대안 | 기록 |
|---|---|
| Kafka의 exactly-once 처리 | 택하지 않았다. Kafka 밖의 DB까지는 보장하지 못한다 |
| Redis로 중복 판정 | 비교 대상에만 있고, 따로 적은 까닭은 없다 |

## 결과

얻은 것

- 어느 경로, 어느 프로세스에서 넣어도 같은 노출의 `CHARGE`는 하나다.
- 확정한 금액은 뒤에서 조용히 바뀌지 않는다.

치른 값

- 인덱스가 막는 것은 `CHARGE`의 중복뿐이다. 금액이 결정 단가와 같다는 것은 코드가 지킨다.
- 트리거는 행 트리거라 `TRUNCATE`는 막지 않는다.
- `ADJUSTMENT`는 스키마에만 있고, 만드는 API나 처리 코드는 없다.

## 근거

- [구현 계획](../superpowers/plans/2026-12-27-core-flow.md) Task 1, 5, [리뷰 기록](../ai-review-log.md) "Task 5 앞부분"
- 코드: `V1__init.sql`, `LedgerRepository`, `EventProcessor`, `EventBatchProcessor`
