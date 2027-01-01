#!/usr/bin/env python3
"""일별 정산의 마감 시간과 worker 적체 처리 속도 측정(M5). 사용법은 README.md를 본다."""
import argparse
import contextlib
import datetime
import fcntl
import itertools
import json
import os
import pathlib
import queue
import random
import secrets
import signal
import statistics
import subprocess
import sys
import threading
import time

import audit
import measure
import run

# ---- 기준. 측정 전에 정한 값, 결과를 보고 고치지 않는다 ----
CLOSE_1M_MEDIAN_SECONDS = 30.0
DRAIN_MAX_DECREASE = 0.05
OVERLAP_SETTLE_SECONDS = 5.0
REQUIRED_ROUNDS = 3

# ---- 조건 ----
CLOSE_ROWS = {'close-100k': 100_000, 'close-1m': 1_000_000}
DRAIN_EVENTS = 200_000
OVERLAP_RATE, OVERLAP_SECONDS = 3000, 30
# --smoke는 모든 원장을 1만 건으로 줄인다. 도구 확인용이며 수치는 쓰지 않는다
SMOKE_ROWS = 10_000
SMOKE_OVERLAP_RATE, SMOKE_OVERLAP_SECONDS = 500, 12
# overlap-1m은 첫 회차 전에 본 부하와 같은 도착률로 한 번 워밍업한다
WARMUP_SECONDS, SMOKE_WARMUP_SECONDS = 30, 10
# 첫 요청에서 이만큼 지난 뒤에 마감을 보낸다
FINALIZE_AFTER_SECONDS = 5.0
# 마감을 보낸 시각이 이 범위를 벗어나면 부하와 겹치게 재지 못한 것으로 본다
FINALIZE_SEND_TOLERANCE_SECONDS = 1.0
# 인프라를 나눠 앞 조건의 원장이 뒤 조건에 섞이지 않게 한다. (디렉터리 이름, 조건)
CLOSE_GROUPS = (('ledger-100k', ('close-100k',)), ('ledger-1m', ('close-1m', 'kill-1m', 'history-1m')),
                ('overlap', ('overlap-1m',)))
DRAIN_SAMPLE_SECONDS = 0.2
KILL_EXTRA_ATTEMPTS = 3

# ---- 시간 제한과 크기 ----
FINALIZE_TIMEOUT = 600
PRODUCE_TIMEOUT = 900
PROCESS_TIMEOUT = 1800
# 커밋 offset이 이 시간 동안 그대로면 처리가 멈춘 것으로 본다. kill 뒤의 재배정(기본 45초)보다 넉넉히 길다
STALL_SECONDS = 180
COPY_ROWS = 100_000
# 컨테이너 안의 kafka 도구는 broker의 KAFKA_HEAP_OPTS(1GB)를 물려받는다. 메모리 상한(2GB)을 넘지 않게 줄인다
TOOL_HEAP = '-Xmx256m'

KST = datetime.timezone(datetime.timedelta(hours=9))
PUBLISHER = 'player'
DIFFERENCE_KEYS = ('missing', 'unexpected', 'duplicated', 'wrong_statement', 'wrong_totals')
STATEMENT_TABLES = (('billing_statement_entry', 'statement_date'), ('billing_statement_cutoff', 'business_date'),
                    ('billing_statement_issue', 'statement_date'), ('billing_statement', 'business_date'))
LEDGER_COLUMNS = 'SELECT entry_id, impression_id, entry_type, amount_milli_krw, business_date FROM ledger'


# ---- 판정. Docker를 모르는 순수 함수다 ----

def half_up_krw(milli):
    """앱의 원 단위 반올림. 0.5원은 0에서 먼 쪽이다."""
    krw = (abs(milli) + 500) // 1000
    return krw if milli >= 0 else -krw


def cutoff_problems(cutoffs, ends):
    """cutoffs: {date: (행 수, next_offset 합)}, ends: {있어야 하는 정산 날짜: (마감 때 토픽 끝 합의 하한, 상한)}."""
    problems = []
    for date in sorted(set(cutoffs) | set(ends)):
        count, total = cutoffs.get(date, (0, 0))
        if date not in ends or count != run.PARTITIONS or not ends[date][0] <= total <= ends[date][1]:
            problems.append(f'{date}:cutoff')
    return problems


def verify(expected, ledger, entries, statements):
    """정답과 원장, 배정, 저장된 정산을 행 단위로 맞춰 본다.

    expected: {impression: (date, milli)}, ledger: [(entry_id, impression, type, milli, date)],
    entries: [(entry_id, statement_date)],
    statements: {date: {'charge'|'late'|'adjustment': (count, milli), 'total_milli': int, 'total_krw': int}}

    정답의 노출은 업무일 이후의 첫 정산에 들어가야 하고, 그런 정산이 없으면 배정되지 않아야 한다.
    ledger와 entries는 한 번만 읽으므로 생성기를 받아도 된다.
    """
    assigned, duplicated = {}, set()
    for entry_id, statement_date in entries:
        if entry_id in assigned:
            duplicated.add(f'entry:{entry_id}')
        assigned[entry_id] = statement_date

    dates = sorted(statements)
    targets = {}
    found, charged = set(), set()
    missing, unexpected, wrong_statement = set(), set(), set()
    summed = {date: {kind: [0, 0] for kind in ('charge', 'late', 'adjustment')} for date in dates}
    ledger_total = unassigned_total = 0
    for entry_id, impression, entry_type, milli, date in ledger:
        ledger_total += milli
        statement_date = assigned.pop(entry_id, None)
        if statement_date is None:
            unassigned_total += milli
        elif statement_date in summed:
            kind = 'adjustment' if entry_type != 'CHARGE' else 'charge' if date == statement_date else 'late'
            summed[statement_date][kind][0] += 1
            summed[statement_date][kind][1] += milli
        if entry_type == 'CHARGE':
            if impression in charged:
                duplicated.add(impression)
            charged.add(impression)
        truth = expected.get(impression)
        if entry_type != 'CHARGE' or truth is None or tuple(truth) != (date, milli):
            unexpected.add(impression)
            continue
        found.add(impression)
        if date not in targets:
            targets[date] = next((candidate for candidate in dates if candidate >= date), None)
        target = targets[date]
        if statement_date is None:
            if target is not None:
                missing.add(impression)
        elif statement_date != target:
            wrong_statement.add(impression)
    missing.update(impression for impression in expected if impression not in found)
    # 원장에 없는 행을 배정한 것
    unexpected.update(f'entry:{entry_id}' for entry_id in assigned)

    wrong_totals = []
    stored_total = 0
    for date in dates:
        stored = statements[date]
        stored_total += stored['total_milli']
        wrong_totals += [f'{date}:{kind}' for kind, value in summed[date].items() if list(stored[kind]) != value]
        # 저장된 총액은 구분별 합과 따로 확인한다
        if stored['total_milli'] != sum(stored[kind][1] for kind in summed[date]):
            wrong_totals.append(f'{date}:total_milli')
        if stored['total_krw'] != half_up_krw(stored['total_milli']):
            wrong_totals.append(f'{date}:total_krw')
    return {'missing': sorted(missing), 'unexpected': sorted(unexpected), 'duplicated': sorted(duplicated),
            'wrong_statement': sorted(wrong_statement), 'wrong_totals': wrong_totals,
            'difference_milli_krw': ledger_total - stored_total - unassigned_total}


def clean(check):
    """검산에 차이가 하나도 없는가. verify의 결과와 결과 파일의 요약 형식을 모두 받는다."""
    return bool(check) and check.get('difference_milli_krw') == 0 and all(
        not (value['count'] if isinstance(value, dict) else len(value))
        for value in (check[key] for key in DIFFERENCE_KEYS))


def all_received(receipts, messages):
    """수신 기록 수 = 토픽 메시지 수."""
    return messages > 0 and receipts == messages


def settled_at(samples, truth, messages):
    """수신 기록 수 = messages(부하가 끝난 뒤 토픽의 최종 메시지 수)이고 원장 건수 = truth인 첫 표본의 시각.

    원장만 보면 마지막 중복 이벤트가 도착하기 전에도 정답과 같을 수 있다. 없으면 None이다.
    """
    return next((sample['t'] for sample in samples
                 if sample['receipts'] == messages and sample['ledger'] == truth), None)


def drain_rate(samples, total):
    """[(초, 커밋 합)]에서 처음 늘어난 표본부터 total에 닿은 표본까지의 건/초. 잴 수 없으면 None이다."""
    if not samples:
        return None
    first = next((sample for sample in samples if sample[1] > samples[0][1]), None)
    last = next((sample for sample in samples if sample[1] >= total), None)
    if first is None or last is None or last[0] <= first[0]:
        return None
    return (last[1] - first[1]) / (last[0] - first[0])


def timing_problems(sent_at, load_start, load_end):
    """마감이 부하와 겹치게 보내졌는지. 초 단위 시각이고 알 수 없으면 None이다."""
    if sent_at is None or load_start is None:
        return ['마감을 보낸 시각이나 첫 요청 시각을 알 수 없습니다']
    offset = sent_at - load_start
    return [reason for failed, reason in (
        (abs(offset - FINALIZE_AFTER_SECONDS) > FINALIZE_SEND_TOLERANCE_SECONDS,
         f'마감을 첫 요청 {offset:.2f}초 뒤에 보냈습니다(계획 {FINALIZE_AFTER_SECONDS:g}'
         f'±{FINALIZE_SEND_TOLERANCE_SECONDS:g}초)'),
        (sent_at >= load_end, '부하가 끝난 뒤에 마감을 보냈습니다'),
    ) if failed]


def after_kill(table_rows, check_clean):
    """kill 뒤 정산 표의 상태. 'sample'(빔), 'committed'(신호 전에 온전히 커밋), 'partial'(원자성이 깨짐)."""
    if not any(table_rows.values()):
        return 'sample'
    return 'committed' if table_rows.get('billing_statement') and check_clean else 'partial'


def sound(result):
    """조건과 관계없이 모든 회차가 지켜야 하는 것."""
    return bool(result.get('all_received')) and clean(result.get('check'))


def overlap_problems(result):
    """overlap-1m의 한 회차가 기준에 못 미친 까닭."""
    after = result.get('seconds_after_last_response')
    return [reason for failed, reason in (
        (result.get('finalize_status') != 200, f'마감 응답 {result.get("finalize_status")}'),
        (not result.get('load_ok'), '부하가 계획대로 걸리지 않았습니다'),
        (not sound(result), '수신 기록 또는 원장·배정에 차이가 있습니다'),
        (not result.get('audit_passed'), '오늘 이벤트의 검산이 통과하지 못했습니다'),
        (result.get('today_in_statement') != 0, '오늘 이벤트가 A의 정산에 들어갔습니다'),
        (after is None or after > OVERLAP_SETTLE_SECONDS,
         f'마지막 응답 뒤 {OVERLAP_SETTLE_SECONDS:g}초 안에 처리를 끝내지 못했습니다'),
    ) if failed]


def verdict(results, earlier=()):
    """조건별 통과 여부. passed가 None이면 기준 없이 기록만 하는 조건이다.

    유효한 회차가 모자라거나 차이가 있으면 기준이 없는 조건도 False다.
    earlier는 replaced/로 옮긴 앞선 회차다. 그중 유효한 실패가 있으면 통과가 아니다. 값은 results로만 낸다.
    """
    def group(result):
        return 'drain' if result['condition'].startswith('drain-') else result['condition']

    grouped, failures = {}, {}
    for result in results:
        grouped.setdefault(group(result), []).append(result)
    for result in earlier:
        if result.get('valid') and not result.get('passed'):
            grouped.setdefault(group(result), [])
            failures[group(result)] = failures.get(group(result), 0) + 1
    found = {}
    for name, rounds in grouped.items():
        valid = [result for result in rounds if result.get('valid')]
        reasons, passed, value = [], None, None
        if name == 'drain':
            medians = {}
            for side in ('before', 'after'):
                rates = [result['rate'] for result in valid
                         if result['condition'] == f'drain-{side}' and result.get('rate')]
                if len(rates) < REQUIRED_ROUNDS:
                    reasons.append(f'{side}의 유효한 회차가 {len(rates)}회입니다')
                else:
                    medians[side] = statistics.median(rates)
            if len(medians) == 2:
                value = (medians['before'] - medians['after']) / medians['before']
                passed = value <= DRAIN_MAX_DECREASE
        else:
            if len(valid) < REQUIRED_ROUNDS:
                reasons.append(f'유효한 회차가 {len(valid)}회입니다')
            if name == 'close-1m' and valid:
                seconds = [result['seconds'] for result in valid if result.get('seconds') is not None]
                value = statistics.median(seconds) if seconds else None
                passed = len(seconds) == len(valid) and value <= CLOSE_1M_MEDIAN_SECONDS
            elif name in ('kill-1m', 'overlap-1m'):
                passed = True
        # 회차가 실패면 조건도 통과가 아니다. 요약과 회차의 passed가 어긋나지 않게 한다
        reasons += [f'{result["condition"]} {result["repeat"]}회차: 실패한 회차입니다'
                    + (f'(마감 응답 {result["finalize_status"]})' if result.get('finalize_status', 200) != 200 else '')
                    for result in valid
                    if not result.get('passed') or name != 'drain' and result.get('finalize_status') != 200]
        if name == 'overlap-1m':
            reasons += [f'{result["repeat"]}회차: {problem}'
                        for result in valid for problem in overlap_problems(result)]
        else:
            reasons += [f'{result["condition"]} {result["repeat"]}회차: 수신 기록 또는 원장·배정에 차이가 있습니다'
                        for result in valid if not sound(result)]
        if name in failures:
            reasons.append(f'앞선 실행의 유효한 실패 {failures[name]}회')
        found[name] = {'passed': False if reasons else passed, 'value': value, 'reasons': reasons}
    return found


def truth_of(requests, records):
    """과금해야 하는 노출. 202를 받았거나, 받지 못했지만 토픽에 저장된 것(audit.audit의 기준과 같다)."""
    return {impression for impression, event, status in requests
            if status == 202 or status in audit.UNACCEPTED and event in records}


# ---- 데이터 ----

def business_dates(now):
    """(A=3일 전, B=2일 전, 오늘)의 KST 날짜. A와 B는 이미 마감할 수 있다."""
    today = now.astimezone(KST).date()
    return today - datetime.timedelta(days=3), today - datetime.timedelta(days=2), today


def generate(prefix, day, total, seed):
    """day의 노출을 (impression, 단가, ad_decision 행, served_ad 행, kafka 메시지 행)으로 하나씩 만든다."""
    generator = random.Random(seed)
    noon = datetime.datetime.combine(day, datetime.time(12), KST)
    decided = noon.astimezone(datetime.timezone.utc).replace(tzinfo=None)
    play_until = decided + datetime.timedelta(minutes=15)
    receive_until = decided + datetime.timedelta(days=7)
    for i in range(total):
        impression, decision = f'{prefix}-imp-{i}', f'{prefix}-dec-{i}'
        cpm = generator.choice(run.CPMS)
        # 재생 가능 시간(15분) 안에 흩는다
        occurred = decided + datetime.timedelta(seconds=i % 600)
        yield (impression, cpm,
               '\t'.join([decision, f'{prefix}-ses-{i}', 'break-1', 'bench', 'PARTIAL', 'INSUFFICIENT_ELIGIBLE_ADS',
                          f'{decided}+00', f'{play_until}+00', f'{receive_until}+00', '30', 'SLATE', 'k1']),
               '\t'.join([impression, decision, '0', 'DIRECT', 'bench-cmp', 'bench-cr', str(cpm), 'KRW', 'CPM_V1',
                          'https://media.example/bench.mp4', '30']),
               impression + '\t' + json.dumps({
                   'schemaVersion': 1, 'publisherId': PUBLISHER, 'eventId': f'{prefix}-e-{i}',
                   'impressionId': impression, 'type': 'IMPRESSION', 'occurredAt': run.java_instant(occurred),
                   'receivedAt': run.java_instant(occurred + datetime.timedelta(seconds=1))}, separators=(',', ':')))


def chunked(items, size):
    iterator = iter(items)
    while chunk := list(itertools.islice(iterator, size)):
        yield chunk


def drain_order(repeat):
    """회차마다 변경 전·후의 순서를 바꾼다."""
    names = ['drain-before', 'drain-after']
    return names if repeat % 2 else names[::-1]


# ---- DB와 Kafka ----

def query_file(sql, path):
    """결과가 큰 조회는 파일로 받아 한 줄씩 읽는다."""
    with open(path, 'wb') as out:
        done = subprocess.run(['docker', 'exec', '-i', run.POSTGRES, 'psql', '-U', 'adlab', '-d', 'adlab', '-qAt',
                               '-F', '\t', '-v', 'ON_ERROR_STOP=1'], input=sql.encode(), stdout=out,
                              stderr=subprocess.PIPE, timeout=600)
    if done.returncode:
        raise RuntimeError(f'조회 실패: {done.stderr.decode(errors="replace")[-2000:]}')
    with open(path) as lines:
        for line in lines:
            yield line.rstrip('\n').split('\t')
    path.unlink()


def statement_rows():
    columns = ('business_date, charge_count, charge_milli_krw, late_count, late_milli_krw, adjustment_count, '
               'adjustment_milli_krw, total_milli_krw, total_krw')
    return {row[0]: {'charge': (int(row[1]), int(row[2])), 'late': (int(row[3]), int(row[4])),
                     'adjustment': (int(row[5]), int(row[6])), 'total_milli': int(row[7]), 'total_krw': int(row[8])}
            for row in run.rows(f'SELECT {columns} FROM billing_statement')}


def cutoff_rows():
    return {date: (int(count), int(total)) for date, count, total in run.rows(
        'SELECT business_date, count(*), sum(next_offset) FROM billing_statement_cutoff GROUP BY business_date')}


def check_ledger(directory, expected, ends, where=''):
    """DB를 읽어 검산한다. 있어야 하는 정산(ends의 날짜)이 없으면 행이 배정되지 않아도 맞는 것처럼 보이므로 따로 본다."""
    ledger = ((int(entry), impression, kind, int(milli), date) for entry, impression, kind, milli, date
              in query_file(f'{LEDGER_COLUMNS} {where}', directory / 'ledger.tsv'))
    # drain은 마감하지 않고, 변경 전 jar의 DB에는 정산 표가 없다
    entries, statements = [], {}
    if ends:
        entries = ((int(entry), date) for entry, date in query_file(
            'SELECT entry_id, statement_date FROM billing_statement_entry', directory / 'entries.tsv'))
        statements = statement_rows()
    found = verify(expected, ledger, entries, statements)
    found['wrong_totals'] += [f'{date}: 정산 {"없음" if date in ends else "예상 밖"}'
                              for date in sorted(set(ends) ^ set(statements))]
    if ends:
        found['wrong_totals'] += cutoff_problems(cutoff_rows(), ends)
    return run.summarize_audit(found)


def reset_statement(day):
    """다시 마감할 수 있게 그 날짜의 정산 행만 지운다. 수정 금지 트리거는 이 세션에서만 끈다."""
    run.psql('SET session_replication_role = replica;\n' + ''.join(
        f"DELETE FROM {table} WHERE {column} = '{day}';\n" for table, column in STATEMENT_TABLES))
    run.psql(''.join(f'VACUUM ANALYZE {table};\n' for table, _ in STATEMENT_TABLES) + 'CHECKPOINT;\n')


def statement_table_rows(day):
    return {table: int(run.scalar(f"SELECT count(*) FROM {table} WHERE {column} = '{day}'"))
            for table, column in STATEMENT_TABLES}


def kafka_command(tool, *args):
    return ['docker', 'exec', '-i', '-e', f'KAFKA_HEAP_OPTS={TOOL_HEAP}', run.KAFKA, f'/opt/kafka/bin/{tool}.sh',
            *args, '--topic', run.TOPIC]


def produce(path):
    """'키<탭>값' 파일을 토픽에 넣는다. 구분자는 도구의 기본값(탭)이다."""
    with open(path, 'rb') as messages:
        done = subprocess.run(kafka_command('kafka-console-producer', '--bootstrap-server', 'kafka:19092',
                                            '--reader-property', 'parse.key=true'),
                              stdin=messages, capture_output=True, timeout=PRODUCE_TIMEOUT)
    if done.returncode:
        raise RuntimeError(f'kafka-console-producer 실패: {done.stderr.decode(errors="replace")[-2000:]}')


def read_topic(start, ends):
    """파티션마다 start부터 ends 앞까지 읽은 event_id 집합과, 빠짐없이 읽었는지."""
    events, complete = set(), True
    for partition, end in ends.items():
        count = end - start.get(partition, 0)
        if count <= 0:
            continue
        output = run.run_command(kafka_command(
            'kafka-console-consumer', '--bootstrap-server', 'kafka:19092', '--partition', str(partition),
            '--offset', str(start.get(partition, 0)), '--max-messages', str(count), '--timeout-ms', '60000'),
            check=False)
        found = [json.loads(line)['eventId'] for line in output.splitlines() if line.startswith('{')]
        complete &= len(found) == count
        events.update(found)
    return events, complete


def topic_size(session_run):
    return sum(session_run.offsets()[0].values())


# ---- 마감 요청 ----

def finalize(token, day):
    """마감을 보내고 상태, 본문, 걸린 시간을 돌려준다. 연결이 끊기면 상태 0이다."""
    sent_at, started = time.time(), time.monotonic()
    try:
        status, text = run.http('POST', f'http://127.0.0.1:{run.PORTS["worker"]}/v1/billing/daily/{day}/finalize',
                                headers={'X-Ops-Token': token}, timeout=FINALIZE_TIMEOUT)
    # worker를 죽이면 http.client의 예외가 그대로 올라오기도 한다
    except Exception as error:
        status, text = 0, f'{type(error).__name__}: {error}'
    seconds = time.monotonic() - started
    return {'status': status, 'body': text[:2000], 'seconds': seconds, 'sent_at': sent_at,
            'received_at': sent_at + seconds}


# 배정 SQL이 실행 중인 backend를 DB 안에서 짧은 간격으로 찾는다. docker exec를 반복하면 작은 원장에서는 놓친다
ASSIGN_WATCH = """DO $$
DECLARE target integer; deadline timestamptz := clock_timestamp() + interval '120 seconds';
BEGIN
    RAISE NOTICE 'READY %', pg_backend_pid();
    LOOP
        PERFORM pg_stat_clear_snapshot();
        SELECT pid INTO target FROM pg_stat_activity
        WHERE datname = 'adlab' AND state = 'active' AND pid <> pg_backend_pid()
          AND query LIKE '%INSERT INTO billing_statement_entry%' LIMIT 1;
        EXIT WHEN target IS NOT NULL OR clock_timestamp() > deadline;
        PERFORM pg_sleep(0.002);
    END LOOP;
    RAISE NOTICE 'FOUND %', target;
END $$;
"""


def notice_pid(line, word):
    """'NOTICE:  <word> <pid>'의 pid. 다른 줄이거나 pid가 없으면 None이다."""
    words = line.split()
    return int(words[-1]) if word in words and words[-1].isdigit() else None


class AssignWatcher:

    def __init__(self, processes):
        self.process = subprocess.Popen(
            ['docker', 'exec', '-i', run.POSTGRES, 'psql', '-U', 'adlab', '-d', 'adlab', '-qAt', '-v',
             'ON_ERROR_STOP=1'], stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
        self.processes = processes
        processes.running.append(self.process)
        self.lines = queue.Queue()
        threading.Thread(target=lambda: [self.lines.put(line) for line in self.process.stderr], daemon=True).start()
        self.process.stdin.write(ASSIGN_WATCH)
        self.process.stdin.close()
        self.backend = notice_pid(self.lines.get(timeout=30), 'READY')
        if self.backend is None:
            raise RuntimeError('배정 감시를 시작하지 못했습니다')

    def wait(self, request):
        """배정 SQL의 backend pid. 마감 요청이 끝날 때까지 보지 못하면 None이다."""
        ended = None
        while ended is None or time.monotonic() - ended < 1:
            try:
                line = self.lines.get(timeout=0.05)
            except queue.Empty:
                if ended is None and not request.is_alive():
                    ended = time.monotonic()
                continue
            if 'FOUND' in line:
                return notice_pid(line, 'FOUND')
        return None

    def close(self):
        if self.process.poll() is None:
            run.psql(f'SELECT pg_cancel_backend({self.backend});')
        self.processes.stop(self.process)


def wait_released(backend, killed):
    """죽인 뒤 옛 연결이 사라지기까지와 billing_statement의 잠금이 풀리기까지의 초."""
    gone = released = None
    while gone is None or released is None:
        connections, locks = run.rows(
            f'SELECT (SELECT count(*) FROM pg_stat_activity WHERE pid = {backend}), '
            "(SELECT count(*) FROM pg_locks WHERE relation = 'billing_statement'::regclass "
            f'AND pid = {backend})')[0]
        elapsed = time.monotonic() - killed
        if gone is None and connections == '0':
            gone = elapsed
        if released is None and locks == '0':
            released = elapsed
        if elapsed > FINALIZE_TIMEOUT:
            raise RuntimeError('죽인 worker의 연결이나 잠금이 남아 있습니다')
        time.sleep(0.05)
    return gone, released


# ---- 인프라 하나 ----

class Infra:
    """compose 인프라 하나에 띄운 앱과 쌓은 원장. 정답(expected)은 만들 때의 값만 담는다."""

    def __init__(self, session, directory, token):
        self.session, self.token = session, token
        self.run = run.Run(session, directory)
        self.expected = {}
        self.messages = 0
        self.worker = None
        self.starts = 0
        self.seed_seconds = {}
        self.history = None
        self.base_ends = None
        # 이력을 쌓기 전의 토픽 메시지 수. A를 마감할 때의 토픽 끝이다
        self.history_base = None
        self.warmup = None

    def worker_arguments(self):
        return [f'--adlab.ops.token={self.token}', f'--adlab.kafka.max-batch={run.DEFAULT_MAX_BATCH}']

    def ensure_worker(self):
        """worker가 없거나 죽었으면 띄운다. 다시 띄울 때는 파티션 재배정(최대 45초)을 기다리지 않는다."""
        if self.worker is not None and self.worker.poll() is None:
            return
        first = self.worker is None
        if not first:
            self.session.processes.stop(self.worker)
        self.starts += 1
        name = f'worker-{self.starts}'
        self.worker = self.run.app('worker', extra=self.worker_arguments(), wait=first, name=name)
        if not first:
            self.run.wait_healthy(self.worker, run.PORTS['worker'], self.run.directory / f'{name}.log')

    def seed(self, prefix, day, count, seed, wait=True):
        """결정과 단가를 COPY로, 이벤트를 kafka로 넣는다."""
        self.run.stage = f'{prefix} 데이터 적재'
        started = time.monotonic()
        path = self.run.directory / f'{prefix}.messages.tsv'
        amounts = {cpm: (str(day), cpm) for cpm in run.CPMS}
        with open(path, 'w') as messages:
            for chunk in chunked(generate(prefix, day, count, seed), COPY_ROWS):
                run.psql('COPY ad_decision (decision_id, session_id, break_id, fingerprint, outcome, reason, '
                         'decided_at, play_until, receive_until, remaining_sec, fallback, signing_key_id) '
                         'FROM STDIN;\n' + ''.join(row[2] + '\n' for row in chunk) + '\\.\n'
                         'COPY served_ad (impression_id, decision_id, slot_index, source, campaign_ref, creative_ref, '
                         'cpm_krw, currency, billing_policy, media_ref, duration_sec) FROM STDIN;\n'
                         + ''.join(row[3] + '\n' for row in chunk) + '\\.\n')
                messages.writelines(row[4] + '\n' for row in chunk)
                self.expected.update((row[0], amounts[row[1]]) for row in chunk)
        produce(path)
        path.unlink()
        self.messages += count
        # 도구는 보내지 못한 메시지가 있어도 0으로 끝날 수 있다
        found = topic_size(self.run)
        if found != self.messages:
            raise RuntimeError(f'토픽의 메시지가 {found}건입니다(기대 {self.messages}건)')
        if wait:
            self.wait_processed()
        run.psql('CHECKPOINT;\nANALYZE;\n')
        self.seed_seconds[prefix] = round(time.monotonic() - started, 1)

    def wait_processed(self):
        """수신 기록 수 = 토픽 메시지 수이고 원장이 정답과 같을 때까지 기다린다."""
        self.run.stage = '적재 처리 대기'
        amount = sum(value[1] for value in self.expected.values())
        deadline = time.monotonic() + PROCESS_TIMEOUT
        last, changed = None, time.monotonic()
        while time.monotonic() < deadline:
            if self.worker is not None and self.worker.poll() is not None:
                raise RuntimeError('처리 중에 worker가 죽었습니다')
            committed = sum(self.run.offsets()[1].values())
            if committed != last:
                last, changed = committed, time.monotonic()
            if committed >= self.messages:
                receipts, ledger, total = run.rows(
                    'SELECT (SELECT count(*) FROM event_receipt), count(*), coalesce(sum(amount_milli_krw), 0) '
                    'FROM ledger')[0]
                if (int(receipts), int(ledger), int(total)) == (self.messages, len(self.expected), amount):
                    return
            if time.monotonic() - changed > STALL_SECONDS:
                raise RuntimeError(f'처리가 끝나지 않았습니다(커밋 {committed}/{self.messages}, 원장이 정답과 '
                                   '다를 수 있습니다)')
            time.sleep(1)
        raise RuntimeError(f'{PROCESS_TIMEOUT}초 안에 처리하지 못했습니다')

    def received(self):
        receipts, _ = run.counts()
        return all_received(receipts, topic_size(self.run))


# ---- 회차 ----

def sizes(smoke):
    if smoke:
        return {'close-100k': SMOKE_ROWS, 'close-1m': SMOKE_ROWS, 'drain': SMOKE_ROWS,
                'rate': SMOKE_OVERLAP_RATE, 'seconds': SMOKE_OVERLAP_SECONDS,
                'warm_seconds': SMOKE_WARMUP_SECONDS}
    return {**CLOSE_ROWS, 'drain': DRAIN_EVENTS, 'rate': OVERLAP_RATE, 'seconds': OVERLAP_SECONDS,
            'warm_seconds': WARMUP_SECONDS}


def topic_end(messages):
    """마감하는 동안 토픽이 늘지 않을 때의 하한과 상한."""
    return messages, messages


def closed_round(infra, ends, day):
    """day를 마감해 시간을 재고 검산한다. ends는 검산할 때 있어야 하는 정산과 그때의 토픽 끝이다."""
    infra.run.stage = '정산 초기화'
    reset_statement(day)
    infra.ensure_worker()
    infra.run.stage = '마감'
    response = finalize(infra.token, day)
    infra.run.stage = '검산'
    check = check_ledger(infra.run.directory, infra.expected, ends)
    received = infra.received()
    ok = response['status'] == 200
    return {'valid': True, 'seconds': response['seconds'] if ok else None, 'finalize_status': response['status'],
            'response': response['body'], 'check': check, 'all_received': received, 'ledger_rows': run.counts()[1],
            'passed': ok and received and clean(check),
            **({} if ok else {'failure': f'마감 응답 {response["status"]}'})}


def history_round(infra, dates, seed, count):
    first, second, _ = dates
    if infra.history is None:
        # 다시 쌓으면 키가 겹치므로 한 번만 시도한다
        infra.history = '이력 준비에 실패했습니다'
        infra.ensure_worker()
        if str(first) not in statement_rows():
            response = finalize(infra.token, first)
            if response['status'] != 200:
                raise RuntimeError(f'A 마감 실패: {response["status"]} {response["body"]}')
        infra.history_base = infra.messages
        infra.seed('b', second, count, seed + 1)
        infra.history = ''
    if infra.history:
        raise RuntimeError(infra.history)
    ends = {str(first): topic_end(infra.history_base), str(second): topic_end(infra.messages)}
    return closed_round(infra, ends, second)


def kill_round(infra, day):
    """배정 SQL이 실행 중일 때 worker를 kill -9하고, 다시 띄워 마감한다."""
    discarded = []
    for _ in range(KILL_EXTRA_ATTEMPTS + 1):
        infra.run.stage = '정산 초기화'
        reset_statement(day)
        infra.ensure_worker()
        worker = infra.worker
        infra.run.stage = '배정 중 강제 종료'
        watcher = AssignWatcher(infra.session.processes)
        request = threading.Thread(target=finalize, args=(infra.token, day), daemon=True)
        try:
            request.start()
            backend = watcher.wait(request)
            killed_at = time.monotonic()
            if backend is not None:
                # 도구가 띄운 worker의 pid에만 보낸다
                worker.send_signal(signal.SIGKILL)
                worker.wait()
        finally:
            watcher.close()
        if backend is None:
            request.join(FINALIZE_TIMEOUT)
            discarded.append('배정 SQL이 실행 중인 것을 보지 못했습니다')
            continue
        if worker.returncode != -signal.SIGKILL:
            raise RuntimeError(f'worker의 종료 코드가 -9가 아닙니다: {worker.returncode}')
        gone, released = wait_released(backend, killed_at)
        request.join(FINALIZE_TIMEOUT)
        infra.run.stage = '종료 뒤 확인'
        table_rows = statement_table_rows(day)
        check = (check_ledger(infra.run.directory, infra.expected, {str(day): topic_end(infra.messages)})
                 if any(table_rows.values()) else None)
        state = after_kill(table_rows, clean(check))
        if state == 'committed':
            discarded.append('신호 전에 커밋됐습니다')
            continue
        killed = {'killed_pid': worker.pid, 'backend_pid': backend, 'discarded': len(discarded),
                  'discarded_reasons': discarded, 'seconds_until_connection_gone': gone,
                  'seconds_until_lock_released': released}
        if state == 'partial':
            # 도구의 문제가 아니라 잰 결과라 유효한 실패로 남긴다
            return {**killed, 'valid': True, 'passed': False, 'statement_table_rows': table_rows, 'check': check,
                    'all_received': infra.received(),
                    'failure': f'죽인 뒤 정산 표에 일부만 남았습니다: {table_rows}'}
        infra.run.stage = '재실행'
        infra.ensure_worker()
        return {**rerun_round(infra, day), **killed}
    return {'valid': False, 'passed': False, 'discarded': len(discarded), 'discarded_reasons': discarded,
            'invalid_reasons': [f'배정 중에 죽인 표본을 얻지 못했습니다: {discarded}']}


def rerun_round(infra, day):
    """초기화하지 않고 그대로 다시 마감한다. 남은 잠금이나 일부 배정이 있으면 여기서 드러난다."""
    response = finalize(infra.token, day)
    infra.run.stage = '검산'
    check = check_ledger(infra.run.directory, infra.expected, {str(day): topic_end(infra.messages)})
    received = infra.received()
    ok = response['status'] == 200
    return {'valid': True, 'rerun_seconds': response['seconds'], 'finalize_status': response['status'],
            'response': response['body'], 'check': check, 'all_received': received,
            'passed': ok and received and clean(check),
            **({} if ok else {'failure': f'다시 마감한 응답 {response["status"]}'})}


def first_request_at(console, fallback):
    """k6 기록의 첫 요청 시작 시각. 5초 안에 없으면 fallback이다."""
    deadline = time.time() + 5
    while time.time() < deadline:
        if console.exists():
            with open(console, errors='replace') as lines:
                found = measure.parse_events(''.join(itertools.islice(lines, 50)))
            if found:
                return min(start for *_, start, _ in found) / 1000
        time.sleep(0.05)
    return fallback


def warmup_problems(drained, checked, reasons, receipts, messages, ledger, truth):
    """워밍업이 모두 처리되지 않았다고 볼 까닭. 부하가 모자란 것은 보지 않는다."""
    return [reason for failed, reason in (
        (not drained, '처리가 끝나지 않았습니다'),
        (not checked['passed'], '검산이 통과하지 못했습니다'),
        (bool(reasons), f'부하 기록이 온전하지 않습니다: {reasons}'),
        (receipts != messages, f'수신 기록 {receipts}건, 토픽 메시지 {messages}건'),
        (ledger != truth, f'원장 {ledger}건, 정답 {truth}건'),
    ) if failed]


def warm_up(infra, rate, seconds, seed):
    """부하 중 마감의 첫 회차가 차가운 JVM을 재지 않게 한다. 노출은 접두어 w로 나누고 판정에 넣지 않는다."""
    current = infra.run
    current.stage = '워밍업'
    ledger_before = run.counts()[1]
    start_ends = current.offsets()[0]
    plan, served = run.seed_events(current, 'w', rate, seconds, seed)
    outcome, completion, _ = run.run_load(current, 'warm', 'kafka', plan, rate, seconds,
                                          accepted_before=ledger_before)
    ends = current.offsets()[0]
    records, complete = read_topic(start_ends, ends)
    ledger = [(impression, kind, int(milli)) for impression, kind, milli in run.rows(
        "SELECT impression_id, entry_type, amount_milli_krw FROM ledger WHERE impression_id LIKE 'w-%'")]
    checked = audit.audit(run.requests_for_audit(outcome['log']), records, complete, served, ledger)
    receipts, total = run.counts()
    problems = warmup_problems(completion['drained'], checked, outcome['reasons'], receipts, sum(ends.values()),
                               total, ledger_before + checked['truth'])
    infra.warmup = {'rate': rate, 'seconds': seconds, 'truth': checked['truth'],
                    'generator_limit': outcome['short'], 'problems': problems}
    if problems:
        raise RuntimeError(f'워밍업이 처리되지 않았습니다: {problems}')


def overlap_round(infra, dates, repeat, rate, seconds, seed):
    first, _, today = dates
    prefix = f'o{repeat}'
    current = infra.run
    current.stage = '정산 초기화'
    reset_statement(first)
    infra.ensure_worker()
    ledger_before = run.counts()[1]
    current.stage = '부하 준비'
    plan, served = run.seed_events(current, prefix, rate, seconds, seed + repeat)
    response, threads = {}, []

    def finalize_during_load(load):
        def later():
            at = first_request_at(load[2], time.time()) + FINALIZE_AFTER_SECONDS
            time.sleep(max(0.0, at - time.time()))
            response.update(finalize(infra.token, first))

        thread = threading.Thread(target=later, daemon=True)
        thread.start()
        threads.append(thread)

    current.stage = '본 부하 중 마감'
    outcome, completion, _ = run.run_load(current, f'main{repeat}', 'kafka', plan, rate, seconds,
                                          finalize_during_load, ledger_before, series=True)
    threads[0].join(FINALIZE_TIMEOUT + 60)
    current.stage = '검산'
    requests = run.requests_for_audit(outcome['log'])
    ends = current.offsets()[0]
    records, complete = read_topic(infra.base_ends, ends)
    complete = complete and current.offsets()[0] == ends
    messages = sum(ends.values())
    ledger = [(impression, kind, int(milli)) for impression, kind, milli in run.rows(
        f"SELECT impression_id, entry_type, amount_milli_krw FROM ledger WHERE impression_id LIKE '{prefix}-%'")]
    checked = audit.audit(requests, records, complete, served, ledger)
    # 수신 기록까지 다 찼는데 원장이 정답과 같아진 첫 시각
    settled = settled_at(completion['samples'], ledger_before + checked['truth'], messages)
    load_start = min((start for *_, start, _ in outcome['log']), default=None)
    load_end = max((start + duration for *_, start, duration in outcome['log']), default=None)
    reasons = timing_problems(response.get('sent_at'), None if load_start is None else load_start / 1000,
                              None if load_end is None else load_end / 1000)
    expected = dict(infra.expected)
    expected.update((impression, (str(today), served[impression])) for impression in truth_of(requests, records))
    # 마감하는 동안에도 토픽이 늘어난다
    check = check_ledger(current.directory, expected, {str(first): (sum(infra.base_ends.values()), messages)},
                         f"WHERE business_date <= '{first}' OR impression_id LIKE '{prefix}-%'")
    today_in_statement = int(run.scalar(
        'SELECT count(*) FROM billing_statement_entry e JOIN ledger l USING (entry_id) '
        f"WHERE e.statement_date = '{first}' AND l.business_date > '{first}'"))
    receipts = run.counts()[0]
    if not checked['valid']:
        reasons.append('오늘 이벤트를 검산할 수 없습니다(토픽을 다 읽지 못했거나 예상 밖 응답)')
    if business_dates(datetime.datetime.now(KST))[2] != today:
        reasons.append('측정 중에 날짜가 바뀌었습니다')
    measured = {
        'valid': not reasons, 'invalid_reasons': reasons,
        'finalize_status': response.get('status'), 'response': response.get('body'),
        'seconds': response.get('seconds'),
        'finalize_sent_after_load_start': response['sent_at'] - load_start / 1000 if response and load_start else None,
        'finalized_during_load': bool(response and load_end and response['received_at'] <= load_end / 1000),
        'ledger_rows_before': ledger_before, 'ledger_rows': run.counts()[1], 'messages': messages,
        'drained': completion['drained'], 'sample_interval_seconds': completion['interval_seconds'],
        'seconds_after_last_response': settled - load_end / 1000 if settled and load_end else None,
        'load_ok': not outcome['short'] and not outcome['reasons'],
        'generator_limit': outcome['short'], 'load_reasons': outcome['reasons'], 'statuses': outcome['statuses'],
        'audit': run.summarize_audit(checked), 'audit_passed': checked['passed'],
        'today_in_statement': today_in_statement, 'check': check,
        'all_received': all_received(receipts, messages),
        'series': run.compact_series(completion['samples'], load_start / 1000 if load_start else 0),
    }
    problems = overlap_problems(measured)
    return {**measured, 'passed': measured['valid'] and not problems, 'problems': problems}


def drain_round(infra, jar, count, day, seed, smoke):
    """jar 하나로 새 인프라에서 적체를 쌓고, worker를 띄워 커밋 offset이 느는 속도를 잰다."""
    current = infra.run
    current.stage = '인프라 기동'
    run.fresh_infrastructure()
    infra.session.app_jar = jar
    current.stage = '스키마와 토픽 생성'
    arguments = infra.worker_arguments()
    infra.session.processes.stop(current.app('worker', extra=arguments, name='worker-init'))
    infra.seed('a', day, count, seed, wait=False)
    current.stage = '적체 처리'
    current.offsets()
    started = time.monotonic()
    infra.worker = current.app('worker', extra=arguments, wait=False, name='worker-drain')
    samples = []
    while not samples or samples[-1][1] < count:
        if infra.worker.poll() is not None:
            raise RuntimeError('처리 중에 worker가 죽었습니다')
        elapsed = time.monotonic() - started
        if elapsed > PROCESS_TIMEOUT:
            raise RuntimeError(f'{PROCESS_TIMEOUT}초 안에 처리하지 못했습니다')
        # 조회가 실패한 표본은 버린다
        with contextlib.suppress(ValueError):
            committed = sum(current.offsets()[1].values())
            samples.append((round(time.monotonic() - started, 3), committed))
        time.sleep(max(0.0, DRAIN_SAMPLE_SECONDS - (time.monotonic() - started - elapsed)))
    infra.wait_processed()
    current.stage = '검산'
    check = check_ledger(current.directory, infra.expected, {})
    received = infra.received()
    applied = run.logged_settings(current, ('worker-drain',), 'max.poll.records')['worker-drain']
    rate = drain_rate(samples, count)
    reasons = []
    if applied != [run.DEFAULT_MAX_BATCH]:
        reasons.append(f'consumer의 max.poll.records가 {run.DEFAULT_MAX_BATCH}이 아닙니다: {applied}')
    if rate is None and not smoke:
        reasons.append('처음 늘어난 표본과 끝난 표본이 구분되지 않아 속도를 잴 수 없습니다')
    gaps = [b[0] - a[0] for a, b in zip(samples, samples[1:])]
    return {'valid': not reasons, 'invalid_reasons': reasons, 'rate': rate, 'events': count,
            'sample_interval_seconds': statistics.median(gaps) if gaps else None, 'series': samples,
            'check': check, 'all_received': received, 'passed': not reasons and received and clean(check)}


# ---- 실행 ----

def others_java(session):
    own = {str(process.pid) for process in session.processes.running}
    return [found for found in run.busy_java() if found.split()[0] not in own]


def preflight(smoke):
    """run.preflight 그대로다. 수치를 쓰지 않는 --smoke만 배터리 전원을 허용한다."""
    original = run.on_ac_power
    if smoke:
        run.on_ac_power = lambda: True
    try:
        run.preflight()
    finally:
        run.on_ac_power = original


def stage_before_jar(source, output, app_sha):
    """변경 전 jar를 prepare()가 output을 덮어쓰기 전에 읽어 복사한다. (복사본, 그 SHA-256)"""
    data = source.read_bytes()
    sha = run.hashlib.sha256(data).hexdigest()
    if sha == app_sha:
        raise SystemExit('변경 전 jar가 지금의 앱 jar와 같습니다. 비교할 수 없습니다')
    output.mkdir(parents=True, exist_ok=True)
    staged = output / 'before.jar'
    staged.write_bytes(data)
    return staged, sha


def result_path(output, condition, repeat):
    return output / f'{condition}-r{repeat}.json'


def set_aside(output, path):
    """앞 결과를 지우지 않고 replaced/로 옮긴다. 유효한 실패가 다시 재는 것으로 사라지지 않게 한다."""
    if path.exists():
        replaced = output / 'replaced'
        replaced.mkdir(parents=True, exist_ok=True)
        path.rename(replaced / f'{path.stem}-{time.time_ns()}.json')


def start_fresh(output, command, resume):
    """--resume이 아니면 이 명령이 도는 조건의 앞 회차를 번호와 관계없이 모두 옮긴다."""
    if resume:
        return
    names = {name for name, _ in planned(command, 1)}
    for path in output.glob('*-r*.json'):
        if path.stem.rsplit('-r', 1)[0] in names:
            set_aside(output, path)


def save_round(session, common, fingerprint, condition, repeat, current, body):
    """회차 하나를 돌고 결과를 남긴다. 실패해도 어느 단계에서 왜인지 남긴다."""
    path = result_path(session.output, condition, repeat)
    set_aside(session.output, path)
    print(f'[m5] {condition} {repeat}회차', flush=True)
    result = {'experiment': 'm5', 'condition': condition, 'repeat': repeat, 'smoke': session.smoke,
              'fingerprint': fingerprint, 'common': common, 'started_at': time.time(), 'logs': str(current.directory),
              'app_jar_sha256': session.app_sha, 'before_jar_sha256': session.before_sha,
              'tool_sha256': session.tool_sha}

    def save(measured):
        result.update(measured, elapsed_seconds=round(time.time() - result['started_at'], 1))
        path.write_text(json.dumps(result, ensure_ascii=False, indent=2))

    try:
        measured = body()
        current.stage = '방해 요소 확인'
        found = measure.interference(run.other_containers(), others_java(session),
                                     session.smoke or run.on_ac_power())
        if found:
            measured.update(valid=False, passed=False,
                            invalid_reasons=[*measured.get('invalid_reasons', []), *found])
        current.stage = '환경 기록'
        measured['environment'] = run.describe(session)
        save(measured)
    except BaseException as error:
        message = f'{type(error).__name__}: {error}'[:2000]
        save({'valid': False, 'passed': False, 'stage': current.stage, 'error': message,
              'invalid_reasons': [f'{current.stage} 단계에서 실패: {message}']})
        if not isinstance(error, Exception):
            raise
    print(f'  통과 {result["passed"]}, 유효 {result["valid"]}, {result["elapsed_seconds"]:.0f}초 -> {path}', flush=True)
    for reason in [*result.get('invalid_reasons', []), *result.get('problems', [])]:
        print(f'    {reason[:300]}')


def close_runs(session, common, pending, token):
    dates = business_dates(datetime.datetime.now(KST))
    size = sizes(session.smoke)
    for group, names in CLOSE_GROUPS:
        chosen = [(name, repeat) for name, repeat in pending if name in names]
        if not chosen:
            continue
        infra = Infra(session, run.fresh_directory(session.output / group), token)
        count = size['close-100k' if group == 'ledger-100k' else 'close-1m']
        failure = None
        if group == 'overlap':
            # 중간에 끊겨도 옛 회차와 섞이지 않게 먼저 모두 지운다
            for name, repeat in chosen:
                set_aside(session.output, result_path(session.output, name, repeat))
        try:
            try:
                infra.run.stage = '인프라 기동'
                run.fresh_infrastructure()
                infra.run.stage = 'worker 기동'
                infra.ensure_worker()
                infra.seed('a', dates[0], count, session.seed)
                if group == 'overlap':
                    infra.run.stage = '토큰 대조'
                    run.check_token_format(infra.run)
                    infra.run.stage = 'collector 기동'
                    infra.run.app('collector')
                    warm_up(infra, size['rate'], size['warm_seconds'], session.seed)
                    infra.base_ends = infra.run.offsets()[0]
            except Exception as error:
                failure = error
            for name, repeat in chosen:
                def body(name=name, repeat=repeat):
                    if failure is not None:
                        raise failure
                    if name == 'kill-1m':
                        measured = kill_round(infra, dates[0])
                    elif name == 'history-1m':
                        measured = history_round(infra, dates, session.seed, count)
                    elif name == 'overlap-1m':
                        measured = overlap_round(infra, dates, repeat, size['rate'], size['seconds'], session.seed)
                    else:
                        measured = closed_round(infra, {str(dates[0]): topic_end(infra.messages)}, dates[0])
                    return {**measured, 'dates': [str(day) for day in dates], 'seed_seconds': infra.seed_seconds,
                            **({'warmup': infra.warmup} if infra.warmup else {})}

                save_round(session, common, common, name, repeat, infra.run, body)
        finally:
            session.processes.stop_all()


def drain_runs(session, common, fingerprint, pending, token, jars):
    day = business_dates(datetime.datetime.now(KST))[0]
    count = sizes(session.smoke)['drain']
    for name, repeat in pending:
        infra = Infra(session, run.fresh_directory(session.output / f'{name}-r{repeat}'), token)
        try:
            save_round(session, common, fingerprint, name, repeat, infra.run, lambda: {
                **drain_round(infra, jars[name], count, day, session.seed, session.smoke),
                'seed_seconds': infra.seed_seconds})
        finally:
            session.processes.stop_all()


def select_rounds(results, common, drain_fingerprint):
    """요약에 넣을 회차. 같은 구성만 합치고, drain은 변경 전 jar까지 같은 것만 합친다.

    close를 돌릴 때처럼 drain의 구성을 모르면 가장 최근에 잰 drain의 구성을 쓴다.
    """
    chosen = [result for result in results if result.get('common') == common]
    drains = [result for result in chosen if result['condition'].startswith('drain-')]
    if drain_fingerprint is None and drains:
        drain_fingerprint = max(drains, key=lambda result: result['started_at'])['fingerprint']
    return sorted((result for result in chosen if not result['condition'].startswith('drain-')
                   or result['fingerprint'] == drain_fingerprint),
                  key=lambda result: (result['condition'], result['repeat']))


def summarize(session, common, drain_fingerprint):
    current, replaced = ([json.loads(path.read_text()) for path in sorted(directory.glob(pattern))]
                         for directory, pattern in ((session.output, '*-r*.json'),
                                                    (session.output / 'replaced', '*.json')))
    if drain_fingerprint is None:
        drains = [result for result in current + replaced
                  if result.get('common') == common and result['condition'].startswith('drain-')]
        drain_fingerprint = max(drains, key=lambda result: result['started_at'])['fingerprint'] if drains else None
    results = select_rounds(current, common, drain_fingerprint)
    judged = verdict(results, select_rounds(replaced, common, drain_fingerprint))
    conditions = {}
    for name in sorted({result['condition'] for result in results}):
        rounds = [result for result in results if result['condition'] == name]
        valid = [result for result in rounds if result.get('valid')]
        values = {key: measure.spread([result.get(key) for result in valid]) for key in (
            'seconds', 'rerun_seconds', 'rate', 'seconds_until_connection_gone', 'seconds_until_lock_released',
            'seconds_after_last_response', 'discarded', 'ledger_rows')}
        conditions[name] = {'rounds': len(rounds), 'valid': len(valid),
                            'values': {key: value for key, value in values.items() if value},
                            'problems': [problem for result in rounds for problem in
                                         [*result.get('invalid_reasons', []), *result.get('problems', []),
                                          *([result['failure']] if result.get('failure') else [])]]}
    summary = {'smoke': session.smoke, 'common': common, 'verdict': judged, 'conditions': conditions}
    path = session.output.parent / 'm5-summary.json'
    path.write_text(json.dumps(summary, ensure_ascii=False, indent=2))

    print('\n[m5] 중앙값 (최소~최대)')
    for name, entry in conditions.items():
        print(f'  {name}: 유효 {entry["valid"]}/{entry["rounds"]}회')
        for label, value in entry['values'].items():
            print(f'    {label}: {value["median"]:.4g} ({value["min"]:.4g}~{value["max"]:.4g}, n={value["n"]})')
    for name, entry in judged.items():
        shown = {True: '통과', False: '미통과', None: '기준 없음'}[entry['passed']]
        print(f'  판정 {name}: {shown}')
        for reason in entry['reasons']:
            print(f'    {reason[:300]}')
    print(f'요약: {path}')
    return judged


def parser():
    root = argparse.ArgumentParser(description='ad-lab 정산 측정 도구(M5)')
    root.add_argument('command', choices=('close', 'drain'))
    root.add_argument('--before-jar', help='drain에서 비교할 변경 전 앱 jar')
    root.add_argument('--resume', action='store_true', help='같은 구성으로 이미 잰 유효한 회차는 건너뛴다')
    root.add_argument('--smoke', action='store_true', help='원장 1만 건, 1회로 도구만 확인한다. 수치는 쓰지 않는다')
    root.add_argument('--seed', type=int, default=run.SEED)
    return root


def whole_overlap(pending, rounds):
    """overlap-1m은 회차마다 원장이 쌓이므로 하나라도 다시 재면 모두 다시 잰다."""
    if not any(name == 'overlap-1m' for name, _ in pending):
        return pending
    return [item for item in rounds if item in pending or item[0] == 'overlap-1m']


def rounds_of(smoke):
    return 1 if smoke else REQUIRED_ROUNDS


def require_rounds_in_range(output, common, repeats):
    """범위 밖의 회차가 같은 구성으로 있으면 요약에 섞이므로 시작하지 않는다."""
    found = [path.name for path in sorted(output.glob('*-r*.json'))
             if (result := json.loads(path.read_text())).get('common') == common and result['repeat'] > repeats]
    if found:
        raise SystemExit(f'{output}에 {repeats}회차를 넘는 결과가 있어 시작하지 않습니다: {", ".join(found)}')


def planned(command, repeats):
    if command == 'drain':
        return [(name, repeat) for repeat in range(1, repeats + 1) for name in drain_order(repeat)]
    return [(name, repeat) for _, names in CLOSE_GROUPS for name in names for repeat in range(1, repeats + 1)]


def main(argv=None):
    args = parser().parse_args(argv)
    repeats = rounds_of(args.smoke)
    before = pathlib.Path(args.before_jar).expanduser().resolve() if args.before_jar else None
    if args.command == 'drain' and not (before and before.is_file()):
        raise SystemExit('drain에는 --before-jar <변경 전 jar>가 필요합니다')

    signal.signal(signal.SIGTERM, run.terminate)
    signal.signal(signal.SIGHUP, run.terminate)
    run.LOCK_FILE.parent.mkdir(parents=True, exist_ok=True)
    with open(run.LOCK_FILE, 'a') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            raise SystemExit('다른 측정이 돌고 있습니다')
        output = run.WORK / ('smoke' if args.smoke else 'results') / 'm5'
        session = run.Session(output, args.seed, args.smoke)
        if not run.MOCK_JAR.is_file() or not run.APP_JAR.is_file():
            raise SystemExit('jar가 없습니다. ./gradlew :bootJar :mock-dsp:bootJar를 먼저 실행하세요')
        staged, session.before_sha = (stage_before_jar(before, output, session.app_sha)
                                      if args.command == 'drain' else (None, None))
        session.tool_sha = run.sha256(__file__)
        # 환경이 결과의 구성에 들어가므로 먼저 읽는다. 이미지만 만들고 컨테이너는 건드리지 않는다
        session.environment = run.runtime_environment()
        common = measure.fingerprint({'app': session.app_sha, 'mock': session.mock_sha, 'code': session.code_sha,
                                      'tool': session.tool_sha, 'seed': session.seed, 'smoke': args.smoke,
                                      'environment': session.environment})
        drain_fingerprint = (measure.fingerprint({'common': common, 'before': session.before_sha})
                             if args.command == 'drain' else None)
        fingerprint = drain_fingerprint or common
        require_rounds_in_range(output, common, repeats)
        rounds = planned(args.command, repeats)
        pending = []
        for name, repeat in rounds:
            path = result_path(output, name, repeat)
            if not (args.resume and path.exists()
                    and measure.reusable(json.loads(path.read_text()), fingerprint)):
                pending.append((name, repeat))
        pending = whole_overlap(pending, rounds)
        for name, repeat in rounds:
            if (name, repeat) not in pending:
                print(f'[m5] {name} {repeat}회차: 이미 있어 건너뜀')
        # 돌릴 것이 없으면 컨테이너를 건드리지 않는다
        if pending:
            preflight(args.smoke)
            run.require_own_project()
            subprocess.Popen(['caffeinate', '-ims', '-w', str(os.getpid())])
            try:
                session.open_files = run.raise_open_files()
                session.prepare()
                start_fresh(output, args.command, args.resume)
                token = secrets.token_hex(24)
                if args.command == 'drain':
                    jars = {'drain-before': staged, 'drain-after': output / 'app.jar'}
                    drain_runs(session, common, fingerprint, pending, token, jars)
                else:
                    close_runs(session, common, pending, token)
            finally:
                session.processes.stop_all()
                run.remove_infrastructure(check=False)
        judged = summarize(session, common, drain_fingerprint)
        paths = [result_path(output, name, repeat) for name, repeat in rounds]
    failed = any(not (path.exists() and json.loads(path.read_text()).get('passed')) for path in paths)
    # --smoke는 회차가 하나라 판정은 보지 않는다
    if not args.smoke:
        names = {'drain'} if args.command == 'drain' else {name for _, group in CLOSE_GROUPS for name in group}
        failed |= any(entry['passed'] is False for name, entry in judged.items() if name in names)
    return 1 if failed else 0


if __name__ == '__main__':
    sys.exit(main())
