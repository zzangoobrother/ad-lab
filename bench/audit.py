"""보낸 요청, 수락 기록, 원장을 맞춰 보는 검산. DB와 Kafka를 모르는 순수 함수다."""
import collections

# 저장했는지 응답만으로는 알 수 없는 상태. 429는 받지 않았다는 뜻이지만 같은 방법으로 확인한다. 0은 시간 초과와 연결 오류다
UNACCEPTED = (0, 429, 503)


def audit(requests, records, records_complete, served, ledger):
    """정답(과금해야 하는 노출)과 원장을 양방향으로 비교한다.

    requests: (impression_id, event_id, HTTP 상태) 목록
    records: 수락 기록에 있는 event_id 집합(kafka는 토픽 덤프, sync는 event_receipt)
    records_complete: 수락 기록을 끝까지 읽었고 더 늘지 않는다고 확인했으면 True
    served: {impression_id: 노출 1회 금액(milli-KRW)}
    ledger: (impression_id, entry_type, amount_milli_krw) 목록

    202를 받지 못한 요청이 저장됐는지는 요청이 아니라 event_id 단위로만 알 수 있다. 같은 ID를 두 번 보냈으면
    어느 요청이 저장됐는지는 알 수 없고, 그 ID의 어느 하나가 저장됐는지만 안다.
    """
    truth = set()
    accepted_not_stored = set()
    accepted = 0
    sent = collections.Counter()
    unaccepted = {}
    unexpected_statuses = collections.Counter()
    for impression, event, status in requests:
        sent[event] += 1
        if status == 202:
            accepted += 1
            truth.add(impression)
            if records_complete and event not in records:
                accepted_not_stored.add(event)
        elif status in UNACCEPTED:
            if event in records:
                truth.add(impression)
                unaccepted[event] = 'stored'
            else:
                unaccepted[event] = 'not_stored' if records_complete else 'unknown'
        else:
            unexpected_statuses[status] += 1

    charges = collections.defaultdict(list)
    for impression, entry_type, amount in ledger:
        if entry_type == 'CHARGE':
            charges[impression].append(amount)

    outcomes = collections.Counter(unaccepted.values())
    result = {
        'truth': len(truth),
        'charged': len(charges),
        'accepted_requests': accepted,
        'expected_amount': sum(served[impression] for impression in truth),
        'ledger_amount': sum(amount for amounts in charges.values() for amount in amounts),
        'missing': sorted(truth - charges.keys()),
        'unexpected': sorted(charges.keys() - truth),
        'duplicated': sorted(impression for impression, amounts in charges.items() if len(amounts) > 1),
        'wrong_amount': sorted(impression for impression, amounts in charges.items()
                               if any(amount != served.get(impression) for amount in amounts)),
        'accepted_not_stored': sorted(accepted_not_stored),
        'non_202_event_ids': {key: outcomes[key] for key in ('stored', 'not_stored', 'unknown')},
        'non_202_event_ids_resent': sum(1 for event in unaccepted if sent[event] > 1),
        'unexpected_statuses': dict(unexpected_statuses),
    }
    # 수락 기록을 다 읽지 못했거나 예상하지 못한 응답이 있으면 무엇을 잰 것인지 알 수 없다
    result['valid'] = bool(requests) and records_complete and not unexpected_statuses
    # 전부 거절당한 부하는 원장이 정답과 같아도 통과가 아니다
    result['passed'] = result['valid'] and accepted > 0 and not any(
        result[key] for key in ('missing', 'unexpected', 'duplicated', 'wrong_amount', 'accepted_not_stored'))
    return result
