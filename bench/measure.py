"""측정의 판정과 집계. Docker를 모르는 순수 함수다."""
import collections
import hashlib
import json
import math
import re
import statistics

OUTCOMES = ('FILLED', 'PARTIAL', 'NO_FILL')
# 계획한 도착률x시간과 비교할 때의 허용 오차. 건수는 0.5%(최소 2건), 보낸 시간은 0.5초
COUNT_TOLERANCE = 0.005
DURATION_TOLERANCE_SECONDS = 0.5
# 부하가 끝난 순간의 잔여 적체가 유입의 이 비율 이하면 도착률을 따라간 것으로 본다. 유입이 계획에 이만큼 못 미치면 따로 적는다
FOLLOW_TOLERANCE = 0.02
# DSP를 부르지 않은 것이 확실한 reason. 이 지면은 언제나 DSP를 불러야 하므로 후보 부족 reason은 부르지 않은 것이다.
# DSP_TIMEOUT은 보낸 뒤 응답을 기다리다 끝난 것도 같아서 넣지 않는다
NOT_CALLED_REASONS = {'DSP_REJECTED': ('DSP_REJECTED',), 'NOT_CALLED': ('INSUFFICIENT_ELIGIBLE_ADS', 'NO_ELIGIBLE_AD')}

# ---- 부하 도구의 기록 ----

def parse_events(text):
    """events.js의 "REQ <노출> <eventId> <상태> <시작 ms> <응답 ms>" 줄."""
    return [(impression, event, int(status), int(start), float(duration)) for impression, event, status, start, duration
            in re.findall(r'REQ (\S+) (\S+) (\d+) (\d+) ([\d.]+)', text)]


def parse_decisions(text):
    """serving.js의 "DEC <시작 ms> <응답 ms> <상태> <outcome> <reason>" 줄. 뒤의 번호와 직접 광고 여부는 decide.py가 읽는다."""
    return [(int(start), float(duration), int(status), outcome, reason) for start, duration, status, outcome, reason
            in re.findall(r'DEC (\d+) ([\d.]+) (\d+) ([^\s"]+) ([^\s"]+)', text)]


def load_integrity(logged, counted, exit_code):
    """요청 기록과 k6 카운터가 어긋나거나 k6가 비정상 종료했으면 그 이유. 비어 있으면 온전하다."""
    reasons = [f'요청 기록과 k6 카운터가 다릅니다: {key} 기록 {logged.get(key, 0)}, 카운터 {counted.get(key, 0)}'
               for key in sorted({*logged, *counted}, key=str) if logged.get(key, 0) != counted.get(key, 0)]
    if exit_code:
        reasons.append(f'k6 종료 코드가 {exit_code}입니다')
    return reasons


def resend_order(total, span, generator):
    """보낼 순서 [(원래 요청 번호, first|same|again)]. 길이는 정확히 total이다.

    원래 요청의 5%는 같은 eventId(same)로, 5%는 다른 eventId(again)로 한 번 더 보낸다.
    다시 보내는 것은 원래 요청 뒤 span개의 원래 요청 안(도착률이 span이면 1.2초 안)에 둔다.
    """
    extra = int(total / 1.1 * 0.05)
    originals = total - 2 * extra
    order = [(index, index, 'first') for index in range(originals)]
    for position, index in enumerate(generator.sample(range(originals), 2 * extra)):
        order.append((index + generator.randint(1, span) + 0.5, index, 'same' if position < extra else 'again'))
    order.sort(key=lambda item: item[0])
    return [(index, kind) for _, index, kind in order]


def load_shortfall(rate, seconds, http_reqs, dropped, first_start, last_start):
    """k6가 계획한 부하를 내지 못했으면 그 이유. 시작 시각은 epoch ms이고 요청 기록이 없으면 None이다."""
    planned = rate * seconds
    allowed = max(2, planned * COUNT_TOLERANCE)
    reasons = []
    if dropped:
        reasons.append(f'k6가 반복 {dropped}건을 버렸습니다')
    if abs(http_reqs - planned) > allowed:
        reasons.append(f'보낸 요청이 {http_reqs}건으로 계획 {planned}건과 {allowed:.0f}건 넘게 다릅니다')
    if first_start is not None:
        sent_for = (last_start - first_start) / 1000
        if abs(sent_for - seconds) > DURATION_TOLERANCE_SECONDS:
            reasons.append(f'요청을 {sent_for:.2f}초 동안 보냈습니다(계획 {seconds}초)')
    return reasons


def load_pressure(rate, p50_ms, vus_max):
    """부하를 못 냈을 때 앱이 느려서인지 보는 값. 동시에 진행 중인 요청은 대략 도착률 x 응답 시간이다."""
    return {'p50_ms': p50_ms, 'concurrent_estimate': None if p50_ms is None else round(rate * p50_ms / 1000),
            'vus_max': vus_max}


def nofile_target(soft, hard, wanted):
    """파일 디스크립터의 soft 한도를 올려야 하면 올릴 값, 아니면 None."""
    target = min(hard, wanted)
    return target if target > soft else None


def drain_seconds(rate, seconds, throughput):
    """처리량보다 높은 도착률의 부하가 끝난 뒤 적체를 처리하는 시간."""
    if not throughput or rate <= throughput:
        return 0
    return round(rate * seconds / throughput - seconds)


# ---- 작은 해석기 ----

def parse_cpu_time(text):
    """ps의 time 열([[일-]시:]분:초)을 초로 바꾼다."""
    days, _, clock = text.strip().rpartition('-')
    seconds = 0.0
    for part in clock.split(':'):
        seconds = seconds * 60 + float(part)
    return seconds + int(days or 0) * 86400


def parse_percent(text):
    return float(text.strip().rstrip('%'))


def db_summary(samples):
    """부하 중 5초마다 읽은 PostgreSQL의 CPU 사용률(CPU 하나가 100%)과 대기 이벤트의 합."""
    cpu = [sample['cpu_percent'] for sample in samples if sample['cpu_percent'] is not None]
    waits = collections.Counter()
    for sample in samples:
        waits.update(sample['waits'] or {})
    return {'samples': len(cpu), 'cpu_percent_median': statistics.median(cpu) if cpu else None,
            'cpu_percent_max': max(cpu) if cpu else None, 'waits': dict(waits.most_common())}


def parse_offsets(line):
    """OffsetProbe의 "파티션:끝:커밋" 목록을 (끝, 커밋)으로 바꾼다."""
    ends, committed = {}, {}
    for part in line.split():
        partition, end, offset = (int(value) for value in part.split(':'))
        ends[partition], committed[partition] = end, offset
    if not ends:
        raise ValueError(f'offset을 읽지 못했습니다: {line!r}')
    return ends, committed


def interference(containers, processes, on_ac):
    """조건이 끝난 시점에 보이는 측정 방해 요소. 시작할 때는 없었으므로 도중에 생긴 것이다."""
    reasons = [f'측정 중에 다른 컨테이너가 떴습니다: {name}' for name in containers]
    reasons += [f'측정 중에 다른 Java 프로세스가 CPU를 썼습니다: {process}' for process in processes]
    if not on_ac:
        reasons.append('측정 중에 전원이 배터리였습니다')
    return reasons


def foreign_volumes(volumes, root):
    """이 저장소의 라벨이 없는 볼륨. volumes는 (이름, 저장소 라벨) 목록이고 라벨이 없으면 빈 문자열이다."""
    return [name for name, label in volumes if label != root]


def fingerprint(parts):
    return hashlib.sha256(json.dumps(parts, sort_keys=True).encode()).hexdigest()


# ---- 처리 관측 ----
# 표본: {'t', 'ends': {파티션: 끝} 또는 None(sync), 'committed', 'receipts'와 'ledger'(읽지 않았으면 None)}

def caught_up_at(samples, target):
    """모든 파티션의 커밋 offset이 target(어느 시점의 토픽 끝)에 처음 닿은 시각."""
    return next((sample['t'] for sample in samples
                 if all(sample['committed'].get(partition, 0) >= end for partition, end in target.items())), None)


def first_commit_at(samples, baseline):
    """baseline보다 커밋 offset이 늘어난 것을 처음 본 시각."""
    return next((sample['t'] for sample in samples
                 if any(sample['committed'].get(partition, 0) > offset for partition, offset in baseline.items())),
                None)


def completed_at(samples, accepted, method, not_before):
    """not_before(부하가 끝난 시각) 뒤에, 모두 처리된 같은 상태가 두 번 이어진 첫 표본. 없으면 None.

    kafka: 수신 기록 수 = 토픽 메시지 수, 커밋 offset = 토픽 끝, 원장 >= 202를 받은 노출 수.
    sync: 원장 >= 202를 받은 노출 수이고 수신 기록이 더 늘지 않는다.
    """
    def state(sample):
        messages = sum(sample['ends'].values()) if method == 'kafka' else sample['receipts']
        done = sample['ledger'] >= accepted and (method == 'sync' or (
            sample['receipts'] == messages and sample['committed'] == sample['ends']))
        return (messages, sample['receipts'], sample['ledger']) if done else None

    counted = [sample for sample in samples if sample['t'] >= not_before and sample['receipts'] is not None]
    for index, (first, second) in enumerate(zip(counted, counted[1:])):
        if state(first) is not None and state(first) == state(second):
            return {**first, 'first_sample': index == 0}
    return None


def backlogged(ends, committed, rate):
    """커밋하지 않은 메시지가 도착률 1초분보다 많은가."""
    return sum(ends.values()) - sum(committed.values()) > rate


def committed_at(samples, moment):
    """moment의 커밋 offset 합. 앞뒤 표본 사이를 직선으로 잇는다."""
    later = next((sample for sample in samples if sample['t'] >= moment), samples[-1])
    earlier = next((sample for sample in reversed(samples) if sample['t'] <= moment), later)
    low, high = sum(earlier['committed'].values()), sum(later['committed'].values())
    span = later['t'] - earlier['t']
    return low if span <= 0 else low + (high - low) * (moment - earlier['t']) / span


def load_processing(samples, rate, load_start, load_end):
    """부하 구간의 토픽 유입과 커밋 증가, 부하가 끝난 순간의 잔여 적체로 worker가 도착률을 따라갔는지 본다.

    첫 표본은 부하 전에, 마지막 표본은 부하 뒤에 있어야 한다. 잔여가 유입의 2% 이하면 따라간 것이고 처리량은 알 수
    없다. 넘으면 커밋 증가를 부하 시간으로 나눈 것이 처리량이다. offset이 없는 sync는 None이다.
    """
    counted = [sample for sample in samples if sample['ends'] is not None]
    if not counted or load_start is None:
        return None
    later = next((sample for sample in counted if sample['t'] >= load_end), counted[-1])
    seconds = load_end - load_start
    # 202를 받은 메시지는 응답 전에 저장됐으므로 부하 뒤 첫 표본의 끝이 부하 전체의 유입이다
    total = sum(later['ends'].values())
    inflow = total - sum(counted[0]['ends'].values())
    committed = committed_at(counted, load_end)
    residual = max(0, round(total - committed))
    followed = residual <= inflow * FOLLOW_TOLERANCE
    increase = committed - sum(counted[0]['committed'].values())
    return {
        'followed': followed,
        'inflow': inflow,
        'inflow_per_second': inflow / seconds,
        'inflow_short': inflow < rate * seconds * (1 - FOLLOW_TOLERANCE),
        'committed_increase': round(increase),
        'residual': residual,
        'per_second': None if followed else increase / seconds,
    }


def ledger_rate(series, load_start, seconds):
    """첫 요청부터 seconds초 안에서 원장 건수가 있는 첫 표본과 마지막 표본 사이의 초당 증가 건수.

    series는 {'t', 'ledger'} 목록이고 load_start는 같은 기준으로 잰 첫 요청 시각이다. k6를 띄운 뒤 첫 요청까지의
    부하 없는 시간은 넣지 않는다. 첫 요청이 없거나 건수가 있는 표본이 둘보다 적으면 None이다.
    """
    if load_start is None:
        return None
    counted = [point for point in series
               if point['ledger'] is not None and load_start <= point['t'] <= load_start + seconds]
    if len(counted) < 2 or counted[-1]['t'] <= counted[0]['t']:
        return None
    first, last = counted[0], counted[-1]
    return {'from_s': first['t'], 'to_s': last['t'], 'ledger_from': first['ledger'], 'ledger_to': last['ledger'],
            'per_second': (last['ledger'] - first['ledger']) / (last['t'] - first['t'])}


def dsp_attempts(calls, sent):
    """실제로 보낸 호출 수와 timeout 수, 보내지 못하고 끝난 호출 수. 지표를 읽지 못했으면 None이다.

    calls는 결과별 호출 수, sent는 동시 호출 지표의 표본 수(보낸 호출)다. 거절(bulkhead, circuit_open, no_time)이 아닌데
    보내지 못한 것은 예산이 끝났거나 보내기 전에 실패한 것이다. 합계로만 알 수 있고 요청별로는 모른다.
    """
    if calls is None:
        return None
    admitted = sum(count for name, count in calls.items() if name not in ('bulkhead', 'circuit_open', 'no_time'))
    return {'sent': sent, 'timeout': calls.get('timeout', 0), 'ended_unsent': max(0, admitted - sent)}


def split_calls(start, block, final):
    """DSP 호출 결과별 누적 수를 최초 차단을 관측한 스냅샷(block) 전후로 나눈다. 지표를 읽지 못했으면 None."""
    if final is None:
        return None

    def delta(before, after):
        return {key: int(value - before.get(key, 0)) for key, value in after.items() if value - before.get(key, 0)}

    split = {'total': delta(start, final)}
    if block is not None:
        split.update(before=delta(start, block), after=delta(block, final))
    return split


def foreign_project_containers(found, compose_file):
    """같은 프로젝트 이름이지만 이 compose 파일로 만들지 않은 컨테이너. found는 (이름, config_files) 목록."""
    return [name for name, files in found if files != compose_file]


# ---- 결정 부하의 통계 ----

def percentile(ordered, ratio):
    return ordered[math.ceil(len(ordered) * ratio) - 1] if ordered else None


def decision_key(status, outcome, reason):
    if status == 200 and outcome in OUTCOMES:
        return f'{outcome}_{reason}'
    if status == 200 and outcome == 'PARSE':
        return 'PARSE'
    return f'HTTP_{status}' if status in (0, 503) else 'HTTP_other'


def decision_stats(requests):
    """요청 목록의 건수, 응답 시간, outcome·reason 비율. 응답 시간은 nearest-rank 백분위다."""
    counts = collections.Counter(decision_key(status, outcome, reason)
                                 for _, _, status, outcome, reason in requests)
    ordered = sorted(duration for _, duration, _, _, _ in requests)
    total = len(requests)
    return {
        'requests': total,
        'duration_ms': {name: percentile(ordered, ratio)
                        for name, ratio in (('p50', 0.5), ('p95', 0.95), ('p99', 0.99))},
        'counts': dict(counts),
        'ratios': {key: value / total for key, value in counts.items()},
        'ratio_503': counts['HTTP_503'] / total if total else None,
        # 연결 오류와 클라이언트 시간 초과
        'connection_errors': counts['HTTP_0'],
    }


def invalid_decisions(stats):
    """예상하지 못한 응답이 있으면 무엇을 잰 것인지 알 수 없다."""
    return [f'{label} {stats["counts"][key]}건' for key, label
            in (('HTTP_other', '예상하지 못한 응답'), ('PARSE', '해석하지 못한 응답')) if stats['counts'].get(key)]


def dsp_not_called(stats):
    """DSP를 부르지 않은 것이 확실한 결정의 비율. 503은 결정 자체가 실패한 것이라 따로 본다."""
    total = stats['requests']
    ratios = {name: (sum(stats['counts'].get(f'{outcome}_{reason}', 0)
                         for outcome in ('PARTIAL', 'NO_FILL') for reason in reasons) / total if total else None)
              for name, reasons in NOT_CALLED_REASONS.items()}
    ratios['total'] = sum(ratios.values()) if total else None
    return ratios


def split_decisions(requests, before_ms, after_ms):
    """첫 요청 시작에서 before_ms 전에 시작한 것, after_ms부터 시작한 것. 사이의 것은 어느 쪽인지 알 수 없어 뺀다."""
    first = min(start for start, *_ in requests)
    before = [request for request in requests if request[0] - first < before_ms]
    after = [request for request in requests if request[0] - first >= after_ms]
    return {'before': decision_stats(before), 'after': decision_stats(after),
            'ambiguous_requests': len(requests) - len(before) - len(after)}


# ---- 반복을 합친 요약 ----

def spread(values):
    values = [value for value in values if value is not None]
    if not values:
        return None
    return {'median': statistics.median(values), 'min': min(values), 'max': max(values), 'n': len(values)}


def pick(item, *keys):
    for key in keys:
        item = (item or {}).get(key)
    return item


def collect(table):
    """{이름: 값 목록}에서 값이 하나라도 있는 것의 중앙값과 범위."""
    return {name: found for name, values in table.items() if (found := spread(values))}


def event_values(valid, processed):
    """응답 시간과 비율은 유효한 반복 모두에서, 완료 시간은 끝까지 처리한 반복에서만 낸다."""
    values = {f'202 {p} ms': [pick(run, 'accepted_ms', p) for run in valid] for p in ('p50', 'p95', 'p99')}
    for name, key in (('429 비율', 'ratio_429'), ('503 비율', 'ratio_503'), ('연결 오류 비율', 'ratio_connection_error')):
        values[name] = [run.get(key) for run in valid]
    values['부하 중 원장 증가 건/초'] = [pick(run, 'ledger_rate', 'per_second') for run in valid]
    values['worker 처리량 건/초'] = [pick(run, 'throughput', 'per_second') for run in valid]
    values['부하 종료 때 잔여 적체 건'] = [pick(run, 'throughput', 'residual') for run in valid]
    values['토픽 유입 건/초'] = [pick(run, 'throughput', 'inflow_per_second') for run in valid]
    values.update(db_values(valid))
    for process in sorted({name for run in valid for name in run.get('cpu_seconds') or {}}):
        values[f'{process} CPU s'] = [pick(run, 'cpu_seconds', process) for run in valid]
    for name, key in (('모두 과금까지 s', 'seconds_until_all_charged'),
                      ('부하 종료 뒤 과금까지 s', 'seconds_after_load_end'),
                      ('(보조) 첫 수신~마지막 원장 행 s', 'created_at_based_seconds')):
        values[name] = [pick(run, 'completion', key) for run in processed]
    for name, key in (('재시작 뒤 첫 커밋까지 s', 'first_commit_seconds_after_restart'),
                      ('재시작 시점의 토픽 끝까지 s', 'caught_up_seconds_after_restart'),
                      ('재시작 뒤 본 부하 전체를 끝낼 때까지 s', 'all_done_seconds_after_restart')):
        values[name] = [pick(run, 'kill', key) for run in processed]
    return collect(values)


def db_values(valid):
    return {'postgres CPU % 중앙값': [pick(run, 'db', 'cpu_percent_median') for run in valid],
            'postgres CPU % 최대': [pick(run, 'db', 'cpu_percent_max') for run in valid]}


def db_totals(valid):
    """DB 표본 수와 조회 오류 수, 표본 하나당 대기 이벤트 수. 표본 수가 다른 반복을 합쳐도 비교할 수 있게 한다."""
    waits = collections.Counter()
    for run in valid:
        waits.update(pick(run, 'db', 'waits') or {})
    samples = sum(pick(run, 'db', 'samples') or 0 for run in valid)
    return {'samples': samples, 'errors': sum(pick(run, 'db', 'errors') or 0 for run in valid),
            'waits_per_sample': {name: round(count / samples, 2) for name, count in waits.most_common(8)}
            if samples else {}}


def decision_values(valid, load_decisions):
    stats = [decision_stats(load_decisions(run['requests_log'])) for run in valid]
    missed = [dsp_not_called(item) for item in stats]
    values = {'결정 p95 ms': [item['duration_ms']['p95'] for item in stats],
              '결정 p99 ms': [item['duration_ms']['p99'] for item in stats],
              '503 비율': [item['ratio_503'] for item in stats],
              'DSP를 부르지 않음 비율': [item['total'] for item in missed],
              'DSP_TIMEOUT 비율': [item['ratios'].get('PARTIAL_DSP_TIMEOUT', 0.0)
                                 + item['ratios'].get('NO_FILL_DSP_TIMEOUT', 0.0) if item['requests'] else None
                                 for item in stats]}
    for name in NOT_CALLED_REASONS:
        values[f'{name} 비율'] = [item[name] for item in missed]
    for label, key in (('DSP로 실제 보낸 호출', 'sent'), ('DSP 호출 timeout', 'timeout'),
                       ('보내지 못하고 끝난 DSP 호출', 'ended_unsent')):
        values[label] = [pick(run, 'dsp_attempts', key) for run in valid]
    values.update(db_values(valid))
    # 지표를 읽지 못한 반복(None)은 0이 아니라 빼야 한다
    for name in ('bulkhead', 'circuit_open'):
        for label, part in (('전체', 'total'), ('최초 차단 관측 전', 'before'), ('최초 차단 관측 후', 'after')):
            found = [pick(run, 'dsp_calls', part) for run in valid]
            values[f'{name} {label}'] = [None if calls is None else calls.get(name, 0) for calls in found]
    for name, key in (('동시 호출 최대 전체', 'total'), ('동시 호출 최대 차단 관측 전', 'before_block'),
                      ('동시 호출 최대 차단 관측 후', 'after_block')):
        values[name] = [pick(run, 'inflight_max', key) for run in valid]
    for name, key in (('최초 차단 관측 하한 ms', 'lower_ms'), ('최초 차단 관측 상한 ms', 'upper_ms')):
        values[name] = [pick(run, 'first_block', key) for run in valid]
    values['serving CPU s'] = [pick(run, 'cpu_seconds', 'serving') for run in valid]
    return values


def decision_phases(valid, runs, load_decisions):
    """전체와, 최초 차단 관측 전/후. 격리 끔은 같은 장애·도착률·회차의 켬에서 관측한 시각으로 나눈다."""
    paired = {(run['condition']['fault'], run['condition']['rate'], run['repeat']): run.get('first_block')
              for run in runs
              if run.get('valid') and run.get('condition', {}).get('isolation') == 'on'}
    found = collections.defaultdict(list)
    for run in valid:
        requests = load_decisions(run['requests_log'])
        condition = run['condition']
        bounds = paired.get((condition['fault'], condition['rate'], run['repeat']))
        found['whole'].append(decision_stats(requests))
        if bounds:
            split = split_decisions(requests, bounds['lower_ms'], bounds['upper_ms'])
            found['before'].append(split['before'])
            found['after'].append(split['after'])
    phases = {}
    for phase, items in found.items():
        entry = {'requests': spread(item['requests'] for item in items)}
        for p in ('p50', 'p95', 'p99'):
            entry[f'{p} ms'] = spread(item['duration_ms'][p] for item in items)
        entry['503 비율'] = spread(item['ratio_503'] for item in items)
        entry['연결 오류 수'] = spread(item['connection_errors'] for item in items)
        keys = sorted({key for item in items for key in item['ratios']})
        entry['ratios'] = {key: spread(item['ratios'].get(key, 0.0) for item in items if item['requests'])
                           for key in keys}
        phases[phase] = entry
    return phases


LIMIT_PHASES = (('워밍업', 'generator_limit_warm'), ('본 부하', 'generator_limit'))


def reusable(result, fingerprint):
    """--resume이 건너뛰어도 되는 결과. 부하 발생기 한계는 다시 재도 같을 수 있으므로 유효하면 끝난 것으로 본다."""
    return bool(result.get('valid')) and result.get('fingerprint') == fingerprint


def problems(run):
    found = list(run.get('invalid_reasons') or [])
    found += [f'주의: {warning}' for warning in run.get('warnings') or []]
    if run.get('failure'):
        found.append(run['failure'])
    found += [f'부하 발생기 한계({phase}): {reason}' for phase, key in LIMIT_PHASES for reason in run.get(key) or []]
    return found


def summarize(results, experiment, repeats, fingerprint, load_decisions):
    """같은 구성(fingerprint)으로 잰 지정 회차까지의 결과를 조건별로 합친다."""
    grouped = collections.defaultdict(list)
    chosen = sorted((result for result in results
                     if result.get('fingerprint') == fingerprint and result['repeat'] <= repeats),
                    key=lambda result: result['repeat'])
    for result in chosen:
        grouped[result['condition']['id']].append(result)
    summary = {}
    for name, runs in grouped.items():
        valid = [run for run in runs if run.get('valid')]
        passed = [run for run in runs if run.get('passed')]
        # 부하를 덜 냈어도 처리 자체는 끝까지 한 반복
        processed = [run for run in runs if run.get('processed')]
        # 무효·실패한 반복도 버려진 반복은 보여 준다
        dropped = {phase: [pick(run, 'dropped', phase) for run in runs] for phase in ('warm', 'main')}
        entry = {
            'repeats': len(runs),
            'invalid': len(runs) - len(valid),
            'incomplete': len(runs) - len(processed),
            'passed': len(passed) == len(runs),
            'dropped': dropped,
            'generator_limit': any(run.get(key) for run in runs for _, key in LIMIT_PHASES),
            'generator_limit_phases': [phase for phase, key in LIMIT_PHASES if any(run.get(key) for run in runs)],
            'warned': any(run.get('warnings') for run in runs),
            'groups': (runs[0].get('condition') or {}).get('groups'),
            'db': db_totals(valid),
            'problems': [f'{run["repeat"]}회: {reason}' for run in runs for reason in problems(run)],
        }
        if experiment == 'm2':
            # 요청 통계는 지표를 못 읽었어도 남는다
            entry['values'] = collect(decision_values(valid, load_decisions))
            entry['phases'] = decision_phases(valid, chosen, load_decisions)
        else:
            entry['values'] = event_values(valid, processed)
            # 도착률을 따라간 반복은 처리 한계를 알 수 없다
            entry['followed'] = sum(1 for run in valid if pick(run, 'throughput', 'followed'))
            entry['audit'] = {key: sum(pick(run, 'audit', key, 'count') or 0 for run in valid)
                              for key in ('missing', 'unexpected', 'duplicated', 'wrong_amount')}
        summary[name] = entry
    return summary
