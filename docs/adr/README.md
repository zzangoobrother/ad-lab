# 결정 기록 (ADR)

중요한 결정 11개를 하나씩 정리했다. 구현에 쓴 값과 기준 명세(저장소에 없음)에서 바꾼 것은 [decisions.md](../spec/decisions.md)에 있다. 까닭이나 대안을 적어 둔 기록이 없으면 없다고 썼다.

## 목록

| 번호 | 결정 | 한 줄 까닭 |
|---|---|---|
| [0001](0001-commit-decision-before-token.md) | 결정을 커밋한 뒤 추적 토큰을 준다. 가격은 토큰에 넣지 않고 스냅샷에 둔다 | 과금이 클라이언트가 보낸 값이 아니라 서버에 남은 결정 당시 조건을 따른다 |
| [0002](0002-charge-once-with-unique-index.md) | 노출당 과금 1건은 DB 부분 유니크 인덱스로 지키고 원장은 추가만 한다 | 처리 경로와 프로세스가 여럿이어도 판정하는 곳이 DB 하나다 |
| [0003](0003-accept-after-broker-ack.md) | broker가 저장을 확인한 뒤에만 202를 준다. 전달은 최소 한 번이고 중복은 DB에서 흡수한다 | 202를 받은 이벤트가 저장돼 있게 한다 |
| [0004](0004-never-skip-failed-messages.md) | 처리 실패는 횟수 제한 없이 다시 시도하고, 다시 해도 결과가 같은 것만 격리한다 | 일시 장애 때문에 과금이 사라지지 않게 한다 |
| [0005](0005-time-budget-and-admission.md) | 결정 전체 200ms, DSP 최대 80ms, DB 구간 동시 16 | 예산 안에 확정하지 못하면 플레이어의 대체 재생에 맡기고, worker가 쓸 DB 연결을 남긴다 |
| [0006](0006-isolate-dsp-and-serve-direct-ads.md) | DSP는 동시 호출 상한과 서킷으로 격리하고, 못 쓰면 직접 광고만으로 응답한다 | 외부 사업자의 장애가 직접 광고까지 막지 않게 한다 |
| [0007](0007-batch-worker-with-single-fallback.md) | worker는 묶음(최대 200)으로 처리하고 실패하면 한 건씩 처리한다 | 한 건씩 처리하면 1,000 EPS의 도착률도 따라가지 못했다 |
| [0008](0008-receipt-position-with-topic-id.md) | 수신 위치에 토픽 ID를 넣는다 | 토픽을 다시 만들면 offset이 겹쳐 새 이벤트가 버려질 수 있다 |
| [0009](0009-no-redis-no-outbox.md) | Redis 후보 캐시와 outbox를 넣지 않았다 | 넣어야 한다는 측정이나 대상이 아직 없다 |
| [0010](0010-settle-by-membership.md) | 원장 행을 배정 표에 한 행씩 남기고 날짜마다 정산 하나를 둔다 | 번호가 작은 과금이 마감 뒤에 커밋돼도 빠지지 않고, 원장을 수정하지 않는다 |
| [0011](0011-completeness-from-receipts.md) | checkpoint 표를 두지 않고 수신 기록 수로 처리 완료를 판정한다 | 처리 전에 지워진 메시지가 빈 곳으로 드러나고 worker를 바꾸지 않는다 |
