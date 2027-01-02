#!/usr/bin/env python3
"""광고 결정 1,000 RPS의 변경 전후 비교와 판정(M6). 사용법은 README.md를 본다."""
import argparse
import collections
import datetime
import fcntl
import json
import os
import pathlib
import re
import shutil
import signal
import subprocess
import sys
import time

import measure
import run
import settle

# ---- 기준. 측정 전에 정한 값, 결과를 보고 고치지 않는다 ----
MIN_FILLED_RATIO = 0.99
MAX_NOT_200_RATIO = 0.001
MAX_P95_MS, MAX_P99_MS = 100, 200
MAX_CIRCUIT_UPPER_MS = 1000
MAX_DSP_CALLS = 500
# 멈춤 앞뒤로 이만큼 넓힌 구간에서 시작한 요청을 '멈춤 제외'에서 뺀다
GUARD_BEFORE_MS, GUARD_AFTER_MS, MAX_EXCLUDED = 200, 1500, 0.25
# 장애 조건에서 멈춤이 본 부하의 이 구간과 겹치면 서킷이 열린 시각을 볼 수 없다
FIRST_SECOND_MS = 1000

# ---- 조건 ----
CONDITIONS = tuple({'id': f'{fault}-{rate}', 'fault': fault, 'isolation': 'on', 'rate': rate}
                   for fault, rate in (('normal', 1000), ('delay', 500), ('delay', 1000), ('error', 500)))
SMOKE_CONDITIONS = ('normal-1000', 'delay-500')
SIDES = ('before', 'after')
REPEATS = 3
MAX_EXTRA_ATTEMPTS = 3
VIEWS = ('whole', 'excluding_stalls')
VIEW_NAMES = {'whole': '전체', 'excluding_stalls': '멈춤 제외'}
STEPS, WARM_SECONDS, MAIN_SECONDS = ((250, 10), (500, 10)), 30, 30
# --smoke는 도구 확인용이다. 수치는 쓰지 않는다
SMOKE_STEPS, SMOKE_WARM_SECONDS, SMOKE_MAIN_SECONDS = ((250, 5), (500, 5)), 10, 20
MOCK_WARM_RATE, MOCK_WARM_SECONDS, MOCK_WARM_TIMES = 1000, 8, 2
AFTER_MAX_CONCURRENT = '--adlab.dsp.max-concurrent=80'
AFTER_MIN_BUDGET = '--adlab.dsp.min-budget=50ms'
TOOL_FILES = ('decide.py', 'rtt.py', 'settle.py')
# 이 단계의 예외는 앱이 죽었거나 응답하지 않으면 앱의 불통과다
LOAD_STAGES = ('워밍업', '본 부하')
# 남은 회차 하나에 이만큼 걸린다고 보고, 자정까지 모자라면 시작하지 않는다
ROUND_SECONDS = 180
DATE_CHANGED = '날짜가 바뀌어 멈췄습니다. 같은 날에 처음부터 다시 재세요'


# ---- 판정. Docker를 모르는 순수 함수다 ----
# 요청: (시작 ms, 응답 ms, 상태, outcome, reason, 번호, 직접 광고 여부)

def parse_requests(text):
    """serving.js의 DEC 줄 전체. 번호는 한 RUN 안의 반복 번호다."""
    return [(int(start), float(duration), int(status), outcome, reason, int(number), int(direct))
            for start, duration, status, outcome, reason, number, direct
            in re.findall(r'DEC (\d+) ([\d.]+) (\d+) ([^\s"]+) ([^\s"]+) (\d+) ([01])', text)]


def excluded_windows(stalls):
    """멈춤마다 [시작-200, 끝+1500]. 겹치면 합친다."""
    windows = []
    for start, end in sorted((start - GUARD_BEFORE_MS, end + GUARD_AFTER_MS) for start, end in stalls):
        if windows and start <= windows[-1][1]:
            windows[-1] = (windows[-1][0], max(windows[-1][1], end))
        else:
            windows.append((start, end))
    return windows


def outside(requests, windows):
    """시작 시각이 어느 구간에도 없는 요청. 구간의 양 끝은 구간 안이다."""
    return [request for request in requests if not any(start <= request[0] <= end for start, end in windows)]


def request_stats(requests):
    return measure.decision_stats([request[:5] for request in requests])


def not_200_problems(stats):
    # 503, 연결 오류(HTTP_0), 그 밖의 상태
    count = sum(value for key, value in stats['counts'].items() if key.startswith('HTTP_'))
    ratio = count / stats['requests']
    return [f'200이 아닌 응답 {ratio:.4%}'] if ratio > MAX_NOT_200_RATIO else []


def normal_problems(stats):
    """정상 DSP 조건에서 기준에 못 미친 것."""
    if not stats['requests']:
        return ['요청이 없습니다']
    found = []
    filled = stats['counts'].get('FILLED_none', 0) / stats['requests']
    if filled < MIN_FILLED_RATIO:
        found.append(f'FILLED 비율 {filled:.4%}')
    found += not_200_problems(stats)
    for name, limit in (('p95', MAX_P95_MS), ('p99', MAX_P99_MS)):
        if stats['duration_ms'][name] > limit:
            found.append(f'{name} {stats["duration_ms"][name]:.1f}ms')
    return found


def fault_problems(stats, requests):
    """DSP 장애 조건에서 기준에 못 미친 것."""
    if not stats['requests']:
        return ['요청이 없습니다']
    missing = sum(1 for request in requests if request[2] == 200 and not request[6])
    return not_200_problems(stats) + ([f'직접 광고가 없는 200 응답 {missing}건'] if missing else [])


def whole_only_problems(result, fault):
    """k6와 앱의 누적 집계라 멈춤 구간만 떼어 낼 수 없는 것. 전체와 멈춤 제외에 똑같이 적용한다."""
    found = []
    dropped = {phase: count for phase, count in (result.get('dropped') or {}).items() if count}
    if dropped:
        found.append(f'k6가 버린 반복 {dropped}')
    for label, key in (('워밍업', 'generator_limit_warm'), ('본 부하', 'generator_limit')):
        found += [f'부하 발생기 한계({label}): {reason}' for reason in result.get(key) or []]
    if result.get('failure'):
        found.append(result['failure'])
    if fault:
        upper = (result.get('first_block') or {}).get('upper_ms_exact')
        if upper is None or upper > MAX_CIRCUIT_UPPER_MS:
            found.append('서킷이 열린 상한을 확인하지 못했습니다' if upper is None else f'서킷이 열린 상한 {upper:.1f}ms')
        sent = (result.get('dsp_attempts') or {}).get('sent')
        if sent is None or sent > MAX_DSP_CALLS:
            found.append('DSP 호출 수를 읽지 못했습니다' if sent is None else f'DSP 호출 {sent}건')
    return found


def number_problems(label, requests, http_reqs):
    """한 RUN 안에서 번호가 겹치면 저장된 결정을 다시 받은 응답이 섞인다."""
    numbers = {request[5] for request in requests}
    found = []
    if len(numbers) != len(requests):
        found.append(f'{label}: 요청 번호가 {len(requests) - len(numbers)}건 겹칩니다')
    if len(numbers) != http_reqs:
        found.append(f'{label}: 기록한 번호 {len(numbers)}개가 요청 {http_reqs}건과 다릅니다')
    return found


def round_invalid(result, stalls, fault):
    """지금 도구의 invalid_reasons에 더할 무효 사유. stalls가 None이면 왕복 기록이 없는 것이다."""
    found = []
    if stalls is None:
        found.append('왕복 기록이 없습니다')
    excluded = result.get('excluded_ratio')
    if excluded is not None and excluded > MAX_EXCLUDED:
        found.append(f'멈춤 제외로 뺀 요청이 {excluded:.1%}입니다')
    found += result.get('mock_problems') or []
    first = result.get('main_start_ms')
    if fault and first is not None:
        # 멈춤 자체만 본다. 앞뒤로 넓힌 제외 구간이 아니다
        if any(start < first + FIRST_SECOND_MS and end > first for start, end in stalls or []):
            found.append('본 부하 첫 1초에 네트워크 멈춤이 겹쳤습니다')
    found += [f'{label}을 시작하기 전에 그 RUN의 결정이 {count}건 있습니다'
              for label, count in (result.get('existing_decisions') or {}).items() if count]
    found += result.get('number_problems') or []
    return found


def judge(result, requests, stalls, fault):
    """전체와 멈춤 제외 각각의 통계와 판정."""
    common = whole_only_problems(result, fault)
    found = {}
    for view, chosen in zip(VIEWS, (requests, outside(requests, excluded_windows(stalls or [])))):
        stats = request_stats(chosen)
        problems = (fault_problems(stats, chosen) if fault else normal_problems(stats)) + common
        found[view] = {'stats': stats, 'problems': problems, 'passed': not problems}
    return found


# ---- 회차와 설정 ----

def side_order(repeat):
    """홀수 회차는 before를, 짝수 회차는 after를 먼저 잰다."""
    return SIDES if repeat % 2 else SIDES[::-1]


def planned(smoke):
    chosen = [condition for condition in CONDITIONS if not smoke or condition['id'] in SMOKE_CONDITIONS]
    return [(condition, side, repeat) for repeat in range(1, (1 if smoke else REPEATS) + 1)
            for condition in chosen for side in side_order(repeat)]


def app_arguments(side):
    """before는 지금까지의 인자 그대로, after는 동시 호출 상한을 바꾸고 최소 예산을 더한다."""
    if side == 'before':
        return list(run.APP_ARGUMENTS)
    return [AFTER_MAX_CONCURRENT if argument.startswith('--adlab.dsp.max-concurrent=') else argument
            for argument in run.APP_ARGUMENTS] + [AFTER_MIN_BUDGET]


def use_side(session, side, jar, sha):
    """이 회차의 앱 실행 명령과 환경 기록이 같은 jar와 인자를 쓰게 한다."""
    session.app_jar, session.app_sha, session.app_arguments = jar, sha, app_arguments(side)


def fingerprint_of(parts, date):
    """날짜가 다른 회차는 섞지 않는다."""
    return measure.fingerprint({**parts, 'date': date})


# ---- 날짜 ----

def kst_now():
    return datetime.datetime.now(settle.KST)


def require_time_before_midnight(now, count, smoke):
    """회차들이 하루를 넘길 것 같으면 시작하지 않는다."""
    midnight = datetime.datetime.combine(now.date() + datetime.timedelta(days=1), datetime.time(), now.tzinfo)
    left = (midnight - now).total_seconds()
    if not smoke and left < count * ROUND_SECONDS:
        raise SystemExit(f'자정까지 {left / 60:.0f}분 남았는데 남은 {count}회차에 {count * ROUND_SECONDS // 60}분이 '
                         '필요합니다. 같은 날에 끝나도록 나중에 시작하세요')


# ---- 요약 ----

def view_values(valid, view):
    stats = [result['verdict'][view]['stats'] for result in valid]
    values = {f'{p} ms': [item['duration_ms'][p] for item in stats] for p in ('p50', 'p95', 'p99')}
    values['FILLED 비율'] = [item['ratios'].get('FILLED_none', 0.0) if item['requests'] else None for item in stats]
    values['503 비율'] = [item['ratio_503'] for item in stats]
    return measure.collect(values)


def view_verdict(valid, earlier, view):
    """유효한 실패가 하나라도 있으면 False, 유효한 회차가 모자라면 None(판정 못 함)."""
    if any(not result['verdict'][view]['passed'] for result in [*valid, *earlier]):
        return False
    return True if len({result['repeat'] for result in valid}) == REPEATS else None


def summarize(results, replaced, smoke):
    """조건·jar마다의 값과 판정. results는 지금 회차, replaced는 옮긴 앞선 회차이고 모두 같은 구성이다."""
    found = {}
    keys = sorted({(result['condition'], result['side']) for result in [*results, *replaced]})
    for name, side in keys:
        current, earlier = ([result for result in chosen if (result['condition'], result['side']) == (name, side)]
                            for chosen in (results, replaced))
        valid = sorted((result for result in current if result.get('valid')), key=lambda result: result['repeat'])
        failed_before = [result for result in earlier if result.get('valid')]
        judged = side == 'after' and not smoke
        entry = {view: view_values(valid, view) for view in VIEWS}
        entry.update(measure.collect({
            'DSP 호출 수': [measure.pick(result, 'dsp_attempts', 'sent') for result in valid],
            '서킷이 열린 상한 ms': [measure.pick(result, 'first_block', 'upper_ms_exact') for result in valid],
            '멈춤 횟수': [len(result['rtt']['stalls']) if result.get('rtt') else None for result in valid],
            '뺀 비율': [result.get('excluded_ratio') for result in valid],
            '커밋 뒤 503 건수': [result.get('committed_503') for result in valid]}))
        entry.update(
            valid_rounds=len(valid),
            verdict={view: view_verdict(valid, failed_before, view) for view in VIEWS} if judged else None,
            rounds=[{'repeat': result['repeat'],
                     **{view: {key: result['verdict'][view][key] for key in ('passed', 'problems')}
                        for view in VIEWS}} for result in valid],
            invalid_reasons=sorted(f'{result["repeat"]}회: {reason}' for result in [*current, *earlier]
                                   if not result.get('valid') for reason in result.get('invalid_reasons', [])),
            earlier_valid_failures=sum(1 for result in failed_before
                                       if not result['verdict']['whole']['passed']))
        found.setdefault(name, {})[side] = entry
    return found


# ---- 컨테이너와 프로세스 ----

class RttProbe:
    """본 부하 동안 rtt.py를 돌리는 컨텍스트."""

    def __init__(self, current):
        self.current = current
        self.output = current.directory / 'rtt.json'
        self.process = None

    def __enter__(self):
        log = self.current.directory / 'rtt.log'
        self.process = self.current.session.processes.start(
            [sys.executable, str(run.BENCH / 'rtt.py'), str(run.RTT_PORT), str(self.output)], log,
            run.tool_environment())

        def ready():
            if self.process.poll() is not None:
                raise RuntimeError(f'rtt.py가 끝났습니다. {log}를 보세요')
            return 'ready' in log.read_text(errors='replace')

        self.current.wait_for(ready, 40, f'왕복 시험이 시작되지 않았습니다. {log}를 보세요', interval=0.05)
        return self

    def __exit__(self, *error):
        self.current.session.processes.stop(self.process)
        return False

    def read(self):
        """왕복 기록. 남기지 못했거나 왕복이 한 번도 없으면 None이다."""
        try:
            found = json.loads(self.output.read_text())
        except (OSError, ValueError):
            return None
        return found if found.get('count') else None


def warm_mock(session, current):
    """앱 없이 Mock을 데운다. 데워진 두 번째가 실패하면 측정을 멈춘다."""
    found = []
    run.mock_fault('NORMAL', run.NORMAL_DELAY_MS)
    for attempt in range(1, MOCK_WARM_TIMES + 1):
        load = current.k6('serving.js', f'mock-warm-{attempt}', {
            'MODE': 'mock', 'RATE': str(MOCK_WARM_RATE), 'SECONDS': str(MOCK_WARM_SECONDS),
            'URL': f'http://127.0.0.1:{run.MOCK_PORT}'}, wait=False)
        exit_code = current.finish(load, MOCK_WARM_SECONDS + 120)
        data = json.loads(load[1].read_text())
        ok, failed = run.metric(data, 'n_MOCK_ok', 'count'), run.metric(data, 'n_MOCK_failed', 'count')
        short = measure.load_shortfall(MOCK_WARM_RATE, MOCK_WARM_SECONDS, ok + failed,
                                       run.metric(data, 'dropped_iterations', 'count'), None, None)
        found.append({'ok': ok, 'failed': failed, 'exit_code': exit_code, 'short': short,
                      'passed': ok > 0 and not failed and not short and not exit_code})
    if not found[-1]['passed']:
        raise SystemExit(f'Mock이 {MOCK_WARM_RATE} RPS를 받아 내지 못했습니다: {found[-1]}')
    return found


def mock_problems():
    """앱을 내린 뒤 Mock이 살아 있고 메모리 부족이 없었는지."""
    found = []
    try:
        status = run.http('GET', f'http://127.0.0.1:{run.MOCK_PORT}/mock-dsp/v1/stats')[0]
        if status != 200:
            found.append(f'모의 DSP의 상태 확인이 {status}입니다')
    except OSError as error:
        found.append(f'모의 DSP가 응답하지 않습니다: {error}')
    # 컨테이너의 표준 오류도 함께 본다
    logs = subprocess.run(['docker', 'logs', f'{run.PROJECT}-mock-dsp-1'], stdout=subprocess.PIPE,
                          stderr=subprocess.STDOUT, text=True, errors='replace', timeout=60)
    if logs.returncode:
        found.append('모의 DSP의 로그를 읽지 못했습니다')
    elif 'OutOfMemoryError' in logs.stdout:
        found.append('모의 DSP에 OutOfMemoryError가 있습니다')
    return found


def committed_503(requests):
    """503을 받았지만 결정은 커밋된 요청. 연결 오류는 넣지 않는다."""
    stored = {session for session, in run.rows("SELECT session_id FROM ad_decision WHERE session_id LIKE 'main-%'")}
    return sum(1 for request in requests if request[2] == 503 and f'main-{request[5]}' in stored)


# ---- 회차 ----

def measure_round(session, current, condition):
    """새 인프라에서 회차 하나를 잰다. 판정에 쓸 것을 모두 담은 결과를 돌려준다."""
    steps, warm, seconds = ((SMOKE_STEPS, SMOKE_WARM_SECONDS, SMOKE_MAIN_SECONDS) if session.smoke
                            else (STEPS, WARM_SECONDS, MAIN_SECONDS))
    fault = condition['fault'] != 'normal'
    current.stage = '인프라 기동'
    run.fresh_infrastructure()
    current.stage = 'Mock 데우기'
    mock_warm = warm_mock(session, current)
    probe = RttProbe(current)
    measured = run.decision_experiment(current, condition, warm, seconds, steps=steps, beside=probe)
    session.processes.stop_all()

    current.stage = '검산'
    rtt = probe.read()
    stalls = None if rtt is None else rtt['stalls']
    logged, numbers = {}, []
    counts = {**{step['label']: step['counts'] for step in measured['steps']}, **measured['k6']}
    for label, count in counts.items():
        logged[label] = parse_requests((current.directory / f'{label}.console.log').read_text(errors='replace'))
        numbers += number_problems(label, logged[label], count['http_reqs'])
    requests = logged['main']
    windows = excluded_windows(stalls or [])
    measured.update(
        mock_warm=mock_warm, mock_problems=mock_problems(), rtt=rtt, dropped=dict(current.dropped),
        number_problems=numbers, committed_503=committed_503(requests),
        main_start_ms=min((request[0] for request in requests), default=None),
        excluded_windows=windows,
        excluded_ratio=1 - len(outside(requests, windows)) / len(requests) if requests else None)
    reasons = [*measured['invalid_reasons'], *round_invalid(measured, stalls, fault)]
    current.stage = '방해 요소 확인'
    reasons += measure.interference(run.other_containers(), settle.others_java(session),
                                    session.smoke or run.on_ac_power())
    # 요청이 0건이어도 k6의 http_reqs도 0건이면 부하 부족이라 유효한 불통과다. 기록만 없으면 reasons에 이미 있다
    valid = not reasons
    verdict = judge(measured, requests, stalls, fault)
    measured.update(valid=valid, invalid_reasons=reasons, verdict=verdict,
                    # --smoke는 판정하지 않는다
                    passed=None if session.smoke else valid and verdict['whole']['passed'])
    return measured


def result_path(output, condition, side, repeat):
    return output / f'{condition["id"]}-{side}-r{repeat}.json'


def app_failure(session, current, error):
    """부하 단계의 예외가 앱 때문이면 그 이유, 아니면 None. 앱을 내리기 전에 불러야 한다.

    다시 물어보지 않는다. 잠깐 멈췄다 살아난 앱도 불통과여야 하므로 처음 예외가 난 곳으로 가른다.
    """
    if current.stage not in LOAD_STAGES:
        return None
    serving = next((process for process in session.processes.running
                    if '--adlab.roles=serving' in process.args), None)
    code = None if serving is None else serving.poll()
    if code is not None:
        reason = f'{current.stage} 중에 serving 프로세스가 끝났습니다(종료 코드 {code})'
    elif isinstance(error, run.ServingFailure):
        reason = f'{current.stage} 중에 serving이 실패했습니다: {error}'[:2000]
    else:
        return None
    # DB가 죽어 앱이 실패한 것은 앱의 탓이 아니다
    try:
        run.psql('SELECT 1')
    except (OSError, RuntimeError, subprocess.TimeoutExpired):
        return None
    return reason


def logged_number_problems(current):
    """요약과 로그가 모두 있는 단계의 번호 확인. 예외로 끊긴 부하는 요약이 없을 수 있다."""
    found = []
    for label in [*(f'step-{rate}' for rate, _ in STEPS), 'warm', 'main']:
        summary, console = current.directory / f'{label}.summary.json', current.directory / f'{label}.console.log'
        if summary.exists() and console.exists():
            http_reqs = run.metric(json.loads(summary.read_text()), 'http_reqs', 'count')
            found += number_problems(label, parse_requests(console.read_text(errors='replace')), http_reqs)
    return found


def app_failed_round(session, current, condition, reason):
    """값 없이 남기는 유효한 불통과. 그 전에 찾은 무효 사유, 방해 요소, Mock의 무효 조건은 그대로 적용한다."""
    # 본 부하를 시작하기 전이면 왕복 기록도 요청 기록도 없다
    rtt, console = RttProbe(current).read(), current.directory / 'main.console.log'
    requests = parse_requests(console.read_text(errors='replace')) if console.exists() else []
    invalid = [*current.load_reasons,
               *round_invalid({'existing_decisions': current.existing_decisions,
                               'number_problems': logged_number_problems(current),
                               'main_start_ms': min((request[0] for request in requests), default=None)},
                              rtt['stalls'] if rtt else [], condition['fault'] != 'normal'),
               *mock_problems(),
               *measure.interference(run.other_containers(), settle.others_java(session),
                                     session.smoke or run.on_ac_power())]
    empty = measure.decision_stats([])
    return {'valid': not invalid, 'invalid_reasons': invalid, 'passed': None if session.smoke else False,
            'failure': reason, 'dropped': dict(current.dropped),
            'verdict': {view: {'stats': empty, 'problems': [reason], 'passed': False} for view in VIEWS},
            'environment': run.describe(session)}


def run_round(session, fingerprint, shas, item):
    """회차 하나를 돌고 결과를 남긴다. 실패해도 어느 단계에서 왜인지 남긴다."""
    condition, side, repeat = item
    now = kst_now()
    if str(now.date()) != session.date:
        raise SystemExit(DATE_CHANGED)
    # 추가 시도도 여기를 지난다
    require_time_before_midnight(now, 1, session.smoke)
    path = result_path(session.output, *item)
    settle.set_aside(session.output, path)
    use_side(session, side, session.output / f'{side}.jar', shas[side])
    current = run.Run(session, run.fresh_directory(path.with_suffix('')))
    print(f'[m6] {condition["id"]} {side} {repeat}회차', flush=True)
    result = {'experiment': 'm6', 'condition': condition['id'], 'side': side, 'repeat': repeat,
              'smoke': session.smoke, 'fingerprint': fingerprint, 'jar_sha256': shas, 'tool_sha256': session.tool_sha,
              'app_arguments': session.app_arguments, 'started_at': time.time(), 'logs': str(current.directory)}

    def save(measured):
        result.update(measured, elapsed_seconds=round(time.time() - result['started_at'], 1))
        path.write_text(json.dumps(result, ensure_ascii=False, indent=2))

    try:
        try:
            measured = measure_round(session, current, condition)
            current.stage = '환경 기록'
            measured['environment'] = run.describe(session)
        except Exception as error:
            # finally가 앱을 내리기 전에 확인한다
            reason = app_failure(session, current, error)
            if not reason:
                raise
            measured = {**app_failed_round(session, current, condition, reason), 'stage': current.stage,
                        'error': f'{type(error).__name__}: {error}'[:2000]}
        save(measured)
    except BaseException as error:
        message = f'{type(error).__name__}: {error}'[:2000]
        interrupted = not isinstance(error, Exception)
        save({'valid': False, 'passed': False, 'stage': current.stage, 'error': message, 'interrupted': interrupted,
              'invalid_reasons': [f'{current.stage} 단계에서 실패: {message}']})
        if interrupted:
            raise
    finally:
        session.processes.stop_all()
    if str(kst_now().date()) != session.date:
        # 재는 동안 날짜가 바뀐 회차는 중단한 것처럼 결과에서 뺀다
        save({'valid': False, 'passed': False, 'interrupted': True, 'invalid_reasons': [DATE_CHANGED]})
        raise SystemExit(DATE_CHANGED)
    print(f'  유효 {result["valid"]}, 통과 {result["passed"]}, {result["elapsed_seconds"]:.0f}초 -> {path}')
    for reason in result.get('invalid_reasons', []):
        print(f'    무효: {reason[:300]}')
    if result.get('failure'):
        print(f'    실패: {result["failure"][:300]}')
    for view, entry in (result.get('verdict') or {}).items():
        if not session.smoke:
            for problem in entry['problems']:
                print(f'    {VIEW_NAMES[view]}: {problem[:300]}')
    return result


def invalid_counts(results, fingerprint):
    """같은 구성에서 이미 쓴 무효 회차. 중단한 것은 세지 않는다."""
    return collections.Counter((result['condition'], result['side']) for result in results
                               if result.get('fingerprint') == fingerprint and not result.get('valid')
                               and not result.get('interrupted'))


def attempt(output, item, invalid, measure_once):
    """유효할 때까지 잰다. 무효 회차는 replaced/로 옮기고, 조건·jar마다 추가 시도는 3번까지다.

    마지막 결과를 돌려준다. 이미 시도를 다 써서 재지 않았으면 None이다.
    """
    condition, side, _ = item
    key, result = (condition['id'], side), None
    while invalid[key] <= MAX_EXTRA_ATTEMPTS:
        result = measure_once()
        if result['valid']:
            return result
        invalid[key] += 1
        settle.set_aside(output, result_path(output, *item))
    print(f'  {condition["id"]} {side}: 추가 시도를 다 썼습니다. 이 조건은 판정하지 못합니다')
    return result


def saved(directory, pattern):
    return [json.loads(path.read_text()) for path in sorted(directory.glob(pattern))]


def report(session, fingerprint):
    """요약을 쓰고 보여 준다."""
    results, replaced = ([result for result in saved(directory, pattern) if result.get('fingerprint') == fingerprint]
                         for directory, pattern in ((session.output, '*-r*.json'),
                                                    (session.output / 'replaced', '*.json')))
    conditions = summarize(results, replaced, session.smoke)
    path = session.output.parent / 'm6-summary.json'
    path.write_text(json.dumps({'smoke': session.smoke, 'fingerprint': fingerprint, 'conditions': conditions},
                               ensure_ascii=False, indent=2))
    shown = {True: '통과', False: '미통과', None: '판정 못 함'}
    print('\n[m6] 중앙값 (최소~최대)')
    for name, sides in conditions.items():
        for side, entry in sorted(sides.items(), reverse=True):
            print(f'  {name} {side}: 유효 {entry["valid_rounds"]}회')
            for view in VIEWS:
                values = ', '.join(f'{label} {value["median"]:.4g} ({value["min"]:.4g}~{value["max"]:.4g})'
                                   for label, value in entry[view].items())
                print(f'    [{VIEW_NAMES[view]}] {values}')
            for label in ('DSP 호출 수', '서킷이 열린 상한 ms', '멈춤 횟수', '뺀 비율', '커밋 뒤 503 건수'):
                if value := entry.get(label):
                    print(f'    {label}: {value["median"]:.4g} ({value["min"]:.4g}~{value["max"]:.4g})')
            if entry['verdict']:
                print('    판정: ' + ', '.join(f'{VIEW_NAMES[view]} {shown[entry["verdict"][view]]}' for view in VIEWS))
            for reason in entry['invalid_reasons']:
                print(f'    무효 {reason[:300]}')
    print(f'요약: {path}')
    return conditions


# ---- 실행 ----

def parser():
    root = argparse.ArgumentParser(description='ad-lab 광고 결정 1,000 RPS 측정 도구(M6)')
    root.add_argument('--before-jar', required=True, help='비교할 변경 전 앱 jar')
    root.add_argument('--smoke', action='store_true', help='두 조건을 짧게 1회씩. 도구 확인용이며 판정하지 않는다')
    root.add_argument('--resume', action='store_true', help='같은 날 같은 구성으로 잰 유효한 회차는 건너뛴다')
    return root


def main(argv=None):
    args = parser().parse_args(argv)
    before = pathlib.Path(args.before_jar).expanduser().resolve()
    if not before.is_file():
        raise SystemExit(f'변경 전 jar가 없습니다: {before}')

    signal.signal(signal.SIGTERM, run.terminate)
    signal.signal(signal.SIGHUP, run.terminate)
    run.LOCK_FILE.parent.mkdir(parents=True, exist_ok=True)
    with open(run.LOCK_FILE, 'a') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            raise SystemExit('다른 측정이 돌고 있습니다')
        output = run.WORK / ('smoke' if args.smoke else 'results') / 'm6'
        session = run.Session(output, run.SEED, args.smoke)
        if not run.MOCK_JAR.is_file() or not run.APP_JAR.is_file():
            raise SystemExit('jar가 없습니다. ./gradlew :bootJar :mock-dsp:bootJar를 먼저 실행하세요')
        after_sha = session.app_sha
        # 앱 jar와 같은 jar를 주면 여기서 끝난다
        _, before_sha = settle.stage_before_jar(before, output, after_sha)
        shas = {'before': before_sha, 'after': after_sha}
        session.tool_sha = {name: run.sha256(run.BENCH / name) for name in TOOL_FILES}
        session.environment = run.runtime_environment()
        date = session.date = str(kst_now().date())
        fingerprint = fingerprint_of({'app': after_sha, 'before': before_sha, 'mock': session.mock_sha,
                                      'code': session.code_sha, 'tool': session.tool_sha, 'seed': session.seed,
                                      'smoke': args.smoke, 'environment': session.environment}, date)
        rounds = planned(args.smoke)
        pending = []
        for item in rounds:
            path = result_path(output, *item)
            if args.resume and path.exists() and measure.reusable(json.loads(path.read_text()), fingerprint):
                print(f'[m6] {item[0]["id"]} {item[1]} {item[2]}회차: 이미 있어 건너뜀')
            else:
                pending.append(item)
        # 돌릴 것이 없으면 컨테이너를 건드리지 않는다
        if pending:
            require_time_before_midnight(kst_now(), len(pending), args.smoke)
            settle.preflight(args.smoke)
            run.require_own_project()
            subprocess.Popen(['caffeinate', '-ims', '-w', str(os.getpid())])
            try:
                session.open_files = run.raise_open_files()
                shutil.copyfile(run.APP_JAR, output / 'after.jar')
                if run.sha256(output / 'after.jar') != after_sha:
                    raise SystemExit('측정을 준비하는 동안 앱 jar가 바뀌었습니다')
                if args.resume:
                    invalid = invalid_counts(saved(output, '*-r*.json') + saved(output / 'replaced', '*.json'),
                                             fingerprint)
                else:
                    # 앞 결과는 지우지 않고 옮긴다. 유효한 실패는 요약의 판정에 남는다
                    invalid = collections.Counter()
                    for path in output.glob('*-r*.json'):
                        settle.set_aside(output, path)
                for item in pending:
                    attempt(output, item, invalid, lambda: run_round(session, fingerprint, shas, item))
            finally:
                session.processes.stop_all()
                run.remove_infrastructure(check=False)
        conditions = report(session, fingerprint)
        paths = [result_path(output, *item) for item in rounds]
    if not all(path.exists() and json.loads(path.read_text()).get('valid') for path in paths):
        return 1
    if args.smoke:
        # 판정은 하지 않지만 앱이 죽거나 멈춘 것은 도구 확인의 실패다
        return 1 if any(json.loads(path.read_text()).get('failure') for path in paths) else 0
    judged = [measure.pick(sides, 'after', 'verdict', 'whole') for sides in conditions.values()]
    return 0 if all(judged) else 1


if __name__ == '__main__':
    sys.exit(main())
