#!/usr/bin/env python3
"""광고 결정, 이벤트 수락, worker 강제 종료, 묶음 처리 측정(M1~M4). 사용법은 README.md를 본다."""
import argparse
import base64
import collections
import contextlib
import datetime
import fcntl
import hashlib
import hmac
import json
import os
import pathlib
import platform
import random
import re
import resource
import secrets
import shutil
import signal
import socket
import statistics
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
import zipfile
from http.client import HTTPException

import audit
import measure

BENCH = pathlib.Path(__file__).resolve().parent
ROOT = BENCH.parent
WORK = BENCH / 'work'
APP_JAR = ROOT / 'build' / 'libs' / 'ad-lab-0.0.1-SNAPSHOT.jar'
MOCK_JAR = ROOT / 'mock-dsp' / 'build' / 'libs' / 'mock-dsp.jar'

# 같은 컴퓨터의 다른 저장소와 컨테이너, 볼륨이 겹치지 않게 저장소 경로의 해시를 붙인다
PROJECT = 'ad-lab-bench-' + hashlib.sha256(str(ROOT).encode()).hexdigest()[:8]
POSTGRES = f'{PROJECT}-postgres-1'
KAFKA = f'{PROJECT}-kafka-1'
VOLUME_LABEL = 'com.adlab.bench.repo'
DB_PORT, KAFKA_PORT, MOCK_PORT = 15433, 19093, 18093
# 부하 중에 네트워크 멈춤을 보는 왕복 시험 컨테이너(M6, rtt.py)
RTT_PORT = 17777
PORTS = {'serving': 18180, 'collector': 18181, 'worker': 18182}
TOPIC = 'ad.raw-events.v1'
GROUP = 'ad-billing-v1'
PARTITIONS = 6
JVM_OPTIONS = ['-Xms1g', '-Xmx1g']
DB_POOL = 20
CONSUMER_CONCURRENCY = 3
# M4에서 한 건씩 처리(1)와 비교하는 묶음 크기(adlab.kafka.max-batch). 앱 기본값이 바뀌면 여기만 고친다
DEFAULT_MAX_BATCH = 200
SEED = 20261227
CPMS = (9_999, 10_000, 12_345)
MIN_FREE_BYTES = 20 * 1024 ** 3
BUSY_JAVA_PERCENT = 20.0
DRAIN_TIMEOUT = 300
POLL_DRAIN_SECONDS = 0.5
# M2에서 부하를 시작하고 이 시간 동안 serving의 지표를 읽어 서킷이 열린 시각을 찾는다. 모든 조건에서 같다
CIRCUIT_POLL_SECONDS = 5.0
CIRCUIT_POLL_SLEEP = 0.05
# 앱은 동시 호출 수를 호출이 끝날 때 기록한다. 서킷이 열린 것을 본 뒤 이만큼 지난 값을 전/후의 경계로 삼으면
# 열리기 전에 시작한 호출(길어야 80ms)이 모두 '전'에 들어간다. 그동안은 서킷이 열려 있어 새 호출이 없다
CIRCUIT_SETTLE_SECONDS = 0.3
LOCK_FILE = pathlib.Path.home() / '.cache' / 'ad-lab-bench' / 'lock'
COMPOSE_FILE = BENCH / 'compose.yml'
MOCK_IMAGE = f'{PROJECT}-mock-dsp'
BASE_IMAGES = ('postgres:18.7-alpine', 'apache/kafka:4.4.0')
# M3의 시계열에서 DB 건수는 offset 표본 몇 번에 한 번 읽는다(부하가 끝난 뒤에는 매번)
DB_SAMPLE_EVERY = 4
# M1, M2의 본 부하 중에 PostgreSQL의 CPU와 대기 이벤트를 읽는 간격. 첫 표본은 부하 시작 2초 뒤다
DB_MONITOR_SECONDS = 5
DB_MONITOR_FIRST_SECONDS = 2
# k6의 VU와 앱의 연결에 필요한 파일 디스크립터. 셸의 한도가 낮으면 이 도구와 자식 프로세스만 올린다
OPEN_FILES = 20_000
# --plan이 쓰는 worker 처리량(건/초, consumer 수별). 결과에 측정값이 있으면 그것을 쓴다
DEFAULT_THROUGHPUT = {3: 830, 6: 1400}
# 앱에는 이 환경 변수와 ADLAB_*만 넘긴다. 셸의 SPRING_*, ADLAB_* 설정이 측정에 끼지 않게 한다
APP_ENV_KEYS = ('PATH', 'HOME', 'LANG', 'LC_ALL', 'TMPDIR', 'USER')
# 기본값과 같더라도 결과에 남도록 명령줄로 고정한다
APP_ARGUMENTS = [
    f'--spring.datasource.hikari.maximum-pool-size={DB_POOL}',
    f'--adlab.kafka.partitions={PARTITIONS}',
    '--adlab.serving.budget=200ms',
    '--adlab.serving.db-concurrency=16',
    '--adlab.dsp.max-concurrent=40',
    '--adlab.dsp.max-budget=80ms',
    '--adlab.dsp.reserve=85ms',
    '--adlab.dsp.open-state-duration=5s',
]
# 결과에 영향을 주는 도구 파일. 하나라도 바뀌면 앞의 결과를 이어 쓰지 않는다
CODE_FILES = ('run.py', 'measure.py', 'audit.py', 'events.js', 'serving.js', 'OffsetProbe.java', 'compose.yml')

RATES = {'m1': (500, 1000, 3000), 'm2': (250, 500, 750, 1000), 'm3': (500,)}
SIX_CONSUMER_RATES = (1000, 3000)
FAULT_RATE = 500
FAULTS = {'normal': ('NORMAL', 30), 'delay': ('DELAY', 500), 'error': ('ERROR', 30)}
NORMAL_DELAY_MS = 30
# 지표의 max는 만료되지 않아(설정을 줘도) 워밍업 값이 섞인다. 동시 호출 수를 정수 경계의 누적 버킷으로 받아
# 두 시점의 차이에서 구간별 최댓값을 구한다
INFLIGHT_BUCKETS = 200
# 결과가 아직 없을 때 --plan이 쓰는 조건당 부대 시간(초). 시험 실행에서 잰 값이다
DEFAULT_OVERHEAD = {'m1': 25, 'm2': 15, 'm3': 70, 'm4': 25}


# ---- 조건 ----

def conditions(experiment):
    if experiment == 'm1':
        found = []
        for rate in RATES['m1']:
            found += [{'id': f'{method}-{rate}', 'method': method, 'rate': rate, 'concurrency': CONSUMER_CONCURRENCY}
                      for method in ('sync', 'kafka')]
            if rate in SIX_CONSUMER_RATES:
                found.append({'id': f'kafka-c6-{rate}', 'method': 'kafka', 'rate': rate, 'concurrency': PARTITIONS})
        return found
    if experiment == 'm2':
        # M2a(결정 처리 한계)와 M2b(DSP 장애). normal-on-500은 두 표가 함께 쓰므로 한 번만 잰다
        found = {}
        for group, fault, isolation, rate in (
                [('M2a', 'normal', 'on', rate) for rate in RATES['m2']]
                + [('M2b', fault, isolation, FAULT_RATE) for fault in FAULTS for isolation in ('on', 'off')]):
            condition = found.setdefault(f'{fault}-{isolation}-{rate}', {
                'id': f'{fault}-{isolation}-{rate}', 'fault': fault, 'isolation': isolation, 'rate': rate,
                'groups': []})
            condition['groups'].append(group)
        return list(found.values())
    if experiment == 'm4':
        found = [{'id': f'b{batch}-c{concurrency}-{rate}', 'method': 'kafka', 'rate': rate,
                  'concurrency': concurrency, 'max_batch': batch}
                 for concurrency, rate in ((CONSUMER_CONCURRENCY, 3000), (PARTITIONS, 3000),
                                           (CONSUMER_CONCURRENCY, 1000))
                 for batch in (1, DEFAULT_MAX_BATCH)]
        # 적체가 있는 상태에서 죽이는 것이 목적이라 처리 한계를 넘는 도착률을 쓴다
        found.append({'id': f'b{DEFAULT_MAX_BATCH}-kill-3000-session10s', 'method': 'kafka', 'rate': 3000,
                      'concurrency': CONSUMER_CONCURRENCY, 'max_batch': DEFAULT_MAX_BATCH,
                      'session_timeout_ms': 10_000, 'kill': True})
        return found
    # None은 앱 설정 그대로(Kafka 기본 45초)다
    return [{'id': f'kill-{rate}' + (f'-session{timeout // 1000}s' if timeout else ''), 'method': 'kafka',
             'rate': rate, 'concurrency': CONSUMER_CONCURRENCY, 'session_timeout_ms': timeout}
            for rate in RATES['m3'] for timeout in (None, 10_000)]


def smoke_conditions(experiment):
    """가장 낮은 부하의 조건. M2는 M2a의 가장 낮은 도착률과 M2b 전체, M4는 가장 낮은 부하의 묶음 처리 하나다."""
    found = conditions(experiment)
    if experiment == 'm4':
        found = [condition for condition in found if condition['max_batch'] == DEFAULT_MAX_BATCH]
    lowest = min(condition['rate'] for condition in found)
    return [condition for condition in found
            if condition['rate'] == lowest or 'M2b' in condition.get('groups', ())]


def ordered(items, repeat):
    """반복마다 순서를 바꾼다. 1회는 그대로, 2회는 거꾸로, 3회는 절반을 돌려서 뒤의 조건이 앞에 온다."""
    if repeat % 3 == 2:
        return items[::-1]
    if repeat % 3 == 0:
        half = len(items) // 2
        return items[half:] + items[:half]
    return list(items)


def kills_worker(experiment, condition):
    """본 부하 중에 worker를 강제 종료하는 조건인가. M3 전체와 M4의 kill 조건이다."""
    return experiment == 'm3' or bool((condition or {}).get('kill'))


def durations(experiment, smoke, condition=None):
    """(워밍업 초, 본 부하 초)"""
    if not smoke:
        return 30, 30
    return (10, 20) if kills_worker(experiment, condition) else (10, 12)


# ---- 명령과 컨테이너 ----

def run_command(command, input_text=None, timeout=600, check=True, env=None):
    result = subprocess.run(command, input=input_text, capture_output=True, text=True, timeout=timeout, env=env)
    if check and result.returncode:
        raise RuntimeError(f'{" ".join(map(str, command[:6]))} 실패: {result.stderr.strip()[-2000:]}')
    return result.stdout


def compose(*args, check=True):
    return run_command(['docker', 'compose', '-p', PROJECT, '-f', str(COMPOSE_FILE), *args], check=check,
                       env=dict(os.environ, BENCH_REPO=str(ROOT)))


def project_containers():
    """이 프로젝트 이름을 가진 컨테이너의 (이름, 만든 compose 파일)."""
    output = run_command(['docker', 'ps', '-a', '--filter', f'label=com.docker.compose.project={PROJECT}', '--format',
                          '{{.Names}}\t{{.Label "com.docker.compose.project.config_files"}}'])
    return [tuple(line.split('\t', 1)) for line in output.splitlines() if line]


def project_volumes():
    """이 프로젝트가 쓰는 볼륨의 (이름, 저장소 라벨). 컨테이너 없이 남은 것도 down -v가 지우므로 이름으로도 찾는다."""
    names = set(run_command(['docker', 'volume', 'ls', '-q', '--filter',
                             f'label=com.docker.compose.project={PROJECT}']).split())
    names |= {name for name in run_command(['docker', 'volume', 'ls', '-q']).split()
              if name.startswith(PROJECT + '_')}
    found = []
    for name in sorted(names):
        labels = json.loads(run_command(['docker', 'volume', 'inspect', '--format', '{{json .Labels}}', name]))
        found.append((name, (labels or {}).get(VOLUME_LABEL, '')))
    return found


def require_own_project():
    """down -v가 남의 것을 지우지 않게, 출처를 확인할 수 없는 컨테이너나 볼륨이 있으면 끝낸다."""
    containers = measure.foreign_project_containers(project_containers(), str(COMPOSE_FILE))
    if containers:
        raise SystemExit(f'{PROJECT} 프로젝트에 이 저장소의 {COMPOSE_FILE}로 만들지 않은 컨테이너가 있어 '
                         f'건드리지 않고 끝냅니다: {", ".join(containers)}')
    volumes = measure.foreign_volumes(project_volumes(), str(ROOT))
    if volumes:
        raise SystemExit(f'출처를 확인할 수 없는 볼륨이 있어 지우지 않고 끝냅니다: {", ".join(volumes)}\n'
                         '내용을 확인한 뒤 직접 지우세요')


def remove_infrastructure(check=True):
    require_own_project()
    compose('down', '-v', check=check)


def fresh_infrastructure():
    """조건마다 빈 DB와 빈 토픽에서 시작한다. 이미지는 세션에서 한 번 빌드한 것을 쓴다."""
    remove_infrastructure()
    compose('up', '-d', '--wait', '--no-build')


def psql(sql):
    return run_command(['docker', 'exec', '-i', POSTGRES, 'psql', '-U', 'adlab', '-d', 'adlab', '-qAt', '-F', '\t',
                        '-v', 'ON_ERROR_STOP=1'], input_text=sql)


def rows(sql):
    return [line.split('\t') for line in psql(sql).splitlines() if line]


def scalar(sql):
    return rows(sql)[0][0]


def kafka_tool(tool, *args, timeout=600, check=True):
    return run_command(['docker', 'exec', KAFKA, f'/opt/kafka/bin/{tool}.sh', '--bootstrap-server', 'kafka:19092',
                        *args], timeout=timeout, check=check)


class OffsetProbe:
    """끝 offset과 커밋 offset을 묻는 OffsetProbe.java 프로세스."""

    def __init__(self, session, log):
        with open(log, 'ab') as errors:
            self.process = subprocess.Popen(
                [java_home() + '/bin/java', '-cp', f'{session.probe_libs}/*', str(BENCH / 'OffsetProbe.java'),
                 f'127.0.0.1:{KAFKA_PORT}', TOPIC, GROUP],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=errors, text=True, env=tool_environment())
        session.processes.running.append(self.process)

    def read(self):
        """(파티션별 끝, 파티션별 커밋)"""
        self.process.stdin.write('\n')
        self.process.stdin.flush()
        return measure.parse_offsets(self.process.stdout.readline())


def topic_dump(count):
    """토픽을 처음부터 count건 읽어 event_id 목록을 돌려준다."""
    if not count:
        return []
    output = kafka_tool('kafka-console-consumer', '--topic', TOPIC, '--from-beginning', '--max-messages', str(count),
                        '--timeout-ms', '60000', check=False)
    return [json.loads(line)['eventId'] for line in output.splitlines() if line.startswith('{')]


# ---- 앱과 k6 ----

class Processes:
    """도구가 띄운 프로세스만 기억하고 끝낼 때 내린다."""

    def __init__(self):
        self.running = []

    def start(self, command, log, env=None):
        with open(log, 'wb') as out:
            process = subprocess.Popen(command, stdout=out, stderr=subprocess.STDOUT, env=env, cwd=log.parent)
        self.running.append(process)
        return process

    def stop(self, process):
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(30)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        if process in self.running:
            self.running.remove(process)

    def stop_all(self):
        for process in list(self.running):
            self.stop(process)


def java_home():
    return run_command(['/usr/libexec/java_home', '-v', '21']).strip()


def http(method, url, body=None, headers=None, timeout=5):
    request = urllib.request.Request(url, data=None if body is None else json.dumps(body).encode(), method=method,
                                     headers={'Content-Type': 'application/json', **(headers or {})})
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, response.read().decode()
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode()


def tool_environment():
    return {key: os.environ[key] for key in APP_ENV_KEYS if key in os.environ}


class ServingFailure(RuntimeError):
    """serving에 묻다가 난 실패. M6은 이것을 앱의 불통과로 본다."""


def asking_serving(call, *args):
    try:
        return call(*args)
    except (OSError, HTTPException, RuntimeError, ValueError) as error:
        raise ServingFailure(f'{type(error).__name__}: {error}') from error


class Run:
    """조건 하나를 도는 동안의 앱, 비밀값, 파일."""

    def __init__(self, session, directory):
        self.session = session
        self.directory = directory
        self.stage = '시작'
        self.dropped = {'warm': None, 'main': None}
        # 끝난 결정 부하에서 찾은 무효 사유와 RUN별 기존 결정 수. 뒤에서 예외가 나도 남는다
        self.load_reasons, self.existing_decisions = [], {}
        self.probe = None
        directory.mkdir(parents=True, exist_ok=True)

    def offsets(self):
        if self.probe is None:
            self.probe = OffsetProbe(self.session, self.directory / 'offset-probe.log')
        return self.probe.read()

    def app(self, role, intake='kafka', extra=(), wait=True, name=None, concurrency=CONSUMER_CONCURRENCY):
        port = PORTS[role]
        env = tool_environment()
        env.update(ADLAB_CLIENTS_PLAYER=self.session.client_token, ADLAB_TOKEN_ACTIVEKEYID='k1',
                   ADLAB_TOKEN_KEYS_K1=self.session.signing_key)
        command = [java_home() + '/bin/java', *JVM_OPTIONS, '-jar', str(self.session.app_jar),
                   '--spring.profiles.active=local',
                   f'--spring.datasource.url=jdbc:postgresql://127.0.0.1:{DB_PORT}/adlab',
                   f'--spring.kafka.bootstrap-servers=127.0.0.1:{KAFKA_PORT}',
                   f'--adlab.dsp.base-url=http://127.0.0.1:{MOCK_PORT}',
                   f'--adlab.roles={role}', f'--adlab.intake={intake}', f'--server.port={port}',
                   *self.session.app_arguments, f'--adlab.kafka.concurrency={concurrency}', *extra]
        log = self.directory / f'{name or role}.log'
        process = self.session.processes.start(command, log, env)
        if wait:
            self.wait_healthy(process, port, log)
            if role == 'worker':
                self.wait_for(lambda: log.read_text(errors='replace').count('partitions assigned:')
                              >= concurrency, 60, 'worker가 파티션을 받지 못했습니다')
        return process

    def wait_healthy(self, process, port, log):
        def healthy():
            if process.poll() is not None:
                raise RuntimeError(f'앱이 뜨지 않았습니다. {log}를 보세요')
            try:
                return http('GET', f'http://127.0.0.1:{port}/actuator/health')[0] == 200
            except OSError:
                return False
        self.wait_for(healthy, 90, f'앱이 응답하지 않습니다. {log}를 보세요')

    @staticmethod
    def wait_for(condition, timeout, message, interval=0.2):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if condition():
                return
            time.sleep(interval)
        raise RuntimeError(message)

    def k6(self, script, label, env, wait=True):
        summary = self.directory / f'{label}.summary.json'
        console = self.directory / f'{label}.console.log'
        for path in (summary, console):
            path.unlink(missing_ok=True)
        command = ['k6', 'run', '--quiet', '--no-usage-report', '--console-output', str(console), str(BENCH / script)]
        # 셸의 K6_* 설정이 부하를 바꾸지 않게 필요한 것만 넘긴다
        process = self.session.processes.start(
            command, self.directory / f'{label}.k6.log', dict(tool_environment(), SUMMARY=str(summary), **env))
        load = (process, summary, console)
        if wait:
            self.finish(load, int(env['SECONDS']) + 120)
        return load

    def finish(self, load, timeout):
        """k6가 끝나기를 기다려 종료 코드를 돌려준다."""
        process, summary, _ = load
        process.wait(timeout)
        self.session.processes.stop(process)
        if not summary.exists():
            raise RuntimeError(f'k6의 요약이 없습니다(종료 코드 {process.returncode}). {self.directory}를 보세요')
        return process.returncode


WAIT_EVENTS = """
    SELECT CASE WHEN wait_event IS NULL THEN 'CPU' ELSE wait_event_type || ':' || wait_event END, count(*)
    FROM pg_stat_activity
    WHERE datname = 'adlab' AND backend_type = 'client backend' AND state <> 'idle' AND pid <> pg_backend_pid()
    GROUP BY 1
"""


class DbMonitor:
    """부하 중에 PostgreSQL 컨테이너의 CPU 사용률과 대기 이벤트를 일정 간격으로 읽는다."""

    def __init__(self, seconds):
        self.samples, self.errors = [], 0
        self.started = time.time()
        self.end = self.started + seconds
        self.stopped = threading.Event()
        self.thread = threading.Thread(target=self.sample, daemon=True)
        self.thread.start()

    def sample(self):
        at = self.started + DB_MONITOR_FIRST_SECONDS
        while at < self.end and not self.stopped.wait(max(0.0, at - time.time())):
            try:
                waits = {name: int(count) for name, count in rows(WAIT_EVENTS)}
                cpu = measure.parse_percent(run_command(
                    ['docker', 'stats', '--no-stream', '--format', '{{.CPUPerc}}', POSTGRES], timeout=20))
                self.samples.append({'t': round(at - self.started, 1), 'cpu_percent': cpu, 'waits': waits})
            except (RuntimeError, ValueError, subprocess.TimeoutExpired):
                self.errors += 1
            at += DB_MONITOR_SECONDS

    def finish(self):
        self.stopped.set()
        self.thread.join(30)
        return {**measure.db_summary(self.samples), 'errors': self.errors,
                'interval_seconds': DB_MONITOR_SECONDS, 'series': self.samples}


def metric(data, name, key, default=0):
    return data['metrics'].get(name, {}).get('values', {}).get(key, default)


# ---- 결정 스냅샷과 추적 토큰 ----

def java_instant(value):
    """java.time.Instant.toString()과 같은 문자열. 소수부는 3자리 단위다."""
    text = value.strftime('%Y-%m-%dT%H:%M:%S')
    micro = value.microsecond
    if micro:
        text += f'.{micro // 1000:03d}' if micro % 1000 == 0 else f'.{micro:06d}'
    return text + 'Z'


def base64url(data):
    return base64.urlsafe_b64encode(data).rstrip(b'=').decode()


def sign_token(key, impression, session, decided_at, play_until, receive_until):
    """TrackingTokenCodec과 같은 형식: v1.<keyId>.<payload>.<HMAC-SHA256>"""
    payload = '|'.join([impression, session, java_instant(decided_at), java_instant(play_until),
                        java_instant(receive_until)])
    signed = 'v1.k1.' + base64url(payload.encode())
    return signed + '.' + base64url(hmac.new(key.encode(), signed.encode(), hashlib.sha256).digest())


def now_utc():
    return datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None)


def seed_events(run, label, rate, seconds, seed):
    """보낼 요청의 계획을 만들고 그 노출의 결정 스냅샷을 COPY로 넣는다.

    전체의 5%는 같은 eventId를, 5%는 같은 노출의 다른 eventId를 1초 안에 한 번 더 보낸다.
    """
    generator = random.Random(seed)
    order = measure.resend_order(rate * seconds, rate, generator)
    originals = sum(kind == 'first' for _, kind in order)
    decided = now_utc()
    play_until = decided + datetime.timedelta(minutes=15)
    receive_until = decided + datetime.timedelta(days=7)
    decisions, ads, firsts, served = [], [], [], {}
    for i in range(originals):
        impression, session = f'{label}-imp-{i}', f'{label}-ses-{i}'
        cpm = generator.choice(CPMS)
        served[impression] = cpm
        decisions.append('\t'.join([f'{label}-dec-{i}', session, 'break-1', 'bench', 'PARTIAL',
                                    'INSUFFICIENT_ELIGIBLE_ADS', f'{decided}+00', f'{play_until}+00',
                                    f'{receive_until}+00', '30', 'SLATE', 'k1']))
        ads.append('\t'.join([impression, f'{label}-dec-{i}', '0', 'DIRECT', 'bench-cmp', 'bench-cr', str(cpm), 'KRW',
                              'CPM_V1', 'https://media.example/bench.mp4', '30']))
        token = sign_token(run.session.signing_key, impression, session, decided, play_until, receive_until)
        firsts.append({'schemaVersion': 1, 'eventId': f'{label}-e-{i}', 'source': 'player', 'impressionId': impression,
                       'type': 'IMPRESSION', 'occurredAt': java_instant(decided), 'trackingToken': token})

    def entry(index, kind):
        body = firsts[index]
        if kind == 'again':
            body = dict(body, eventId=body['eventId'] + '-again')
        return {'impression': body['impressionId'], 'event': body['eventId'],
                'body': json.dumps(body, separators=(',', ':'))}

    psql('COPY ad_decision (decision_id, session_id, break_id, fingerprint, outcome, reason, decided_at, play_until, '
         'receive_until, remaining_sec, fallback, signing_key_id) FROM STDIN;\n' + '\n'.join(decisions) + '\n\\.\n'
         'COPY served_ad (impression_id, decision_id, slot_index, source, campaign_ref, creative_ref, cpm_krw, '
         'currency, billing_policy, media_ref, duration_sec) FROM STDIN;\n' + '\n'.join(ads) + '\n\\.\n')
    # 시드 작업의 뒤처리(체크포인트, 통계 갱신)가 부하 중에 일어나지 않게 한다
    psql('CHECKPOINT;\nANALYZE;\n')
    plan = run.directory / f'{label}.plan.json'
    plan.write_text(json.dumps([entry(index, kind) for index, kind in order]))
    return plan, served


def seed_placement(placement):
    """직접 광고가 30초 1개뿐인 LIVE 지면. 남는 30초는 DSP에 묻는다."""
    psql(f"""
        INSERT INTO placement VALUES ('{placement}', 'LIVE', '{{}}', 2, 60, 'SLATE') ON CONFLICT DO NOTHING;
        INSERT INTO campaign VALUES ('bench-cmp', 'ACTIVE', '2026-01-01Z', '2099-01-01Z', 1, 1) ON CONFLICT DO NOTHING;
        INSERT INTO campaign_policy VALUES ('bench-cmp', 1, 10000, '{{}}', '{{}}') ON CONFLICT DO NOTHING;
        INSERT INTO creative VALUES ('bench-cr', 'bench-cmp', 30, 'https://media.example/bench.mp4', TRUE, TRUE)
            ON CONFLICT DO NOTHING;
    """)


def check_token_format(run):
    """앱이 만든 토큰을 도구가 그대로 만들 수 있는지 확인한다. 다르면 M1, M3의 부하가 모두 403이 된다."""
    seed_placement('bench-token')
    app = run.app('serving')
    body = {'playbackSessionId': 'token-check', 'breakId': 'break-1', 'placementId': 'bench-token',
            'deviceType': 'CTV', 'contentType': 'LIVE', 'viewerKey': 'synthetic-viewer', 'requestedAds': 2,
            'breakDurationSec': 60}
    for _ in range(20):
        status, text = http('POST', f'http://127.0.0.1:{PORTS["serving"]}/v1/ad-decisions', body,
                            {'X-Client-Token': run.session.client_token})
        # 막 띄운 직후에는 예산을 넘겨 503일 수 있다
        if status == 200:
            break
        time.sleep(0.5)
    else:
        raise RuntimeError(f'토큰 대조용 결정을 받지 못했습니다: {status} {text}')
    ad = json.loads(text)['ads'][0]
    stored = rows("SELECT d.session_id, " + ', '.join(
        f"""to_char(d.{column} AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.US')"""
        for column in ('decided_at', 'play_until', 'receive_until'))
        + f" FROM served_ad s JOIN ad_decision d USING (decision_id) WHERE s.impression_id = '{ad['impressionId']}'")
    session, *times = stored[0]
    expected = sign_token(run.session.signing_key, ad['impressionId'], session,
                          *[datetime.datetime.strptime(value, '%Y-%m-%d %H:%M:%S.%f') for value in times])
    run.session.processes.stop(app)
    if expected != ad['trackingToken']:
        raise SystemExit('도구가 만든 추적 토큰이 앱의 토큰과 다릅니다. 측정을 시작하지 않습니다')
    print('  추적 토큰 형식 일치 확인')


# ---- M1, M3 ----

def event_load(run, label, plan, rate, seconds, wait=True):
    return run.k6('events.js', label, {
        'PLAN': str(plan), 'RATE': str(rate), 'SECONDS': str(seconds), 'TOKEN': run.session.client_token,
        'URL': f'http://127.0.0.1:{PORTS["collector"]}/v1/ad-events'}, wait=wait)


STATUSES = ('202', '429', '503', '0', 'other')


def k6_counts(data):
    return {name: metric(data, name, 'count') for name in ('iterations', 'http_reqs', 'dropped_iterations')}


def pressure_of(data, rate, short):
    """부하를 못 냈으면 그때의 응답 시간과 동시 요청 수를 사유에 함께 적는다. 앱이 느려서인지 보려는 것이다."""
    if not short:
        return None, short
    found = measure.load_pressure(rate, metric(data, 'http_req_duration', 'p(50)', None),
                                  metric(data, 'vus_max', 'max', None) or metric(data, 'vus_max', 'value', None))
    if found['p50_ms'] is None:
        return found, short
    return found, [*short, f'그때 응답 p50 {found["p50_ms"]:.0f}ms, 도착률×응답 시간 약 '
                           f'{found["concurrent_estimate"]}건, k6 VU {found["vus_max"]}']


def event_outcome(run, phase, load, exit_code, rate, seconds):
    """한 부하의 요청 기록과 k6 카운터, 무효 사유, 계획한 부하를 못 낸 이유."""
    data = json.loads(load[1].read_text())
    log = measure.parse_events(load[2].read_text(errors='replace'))
    counted = {status: metric(data, f'status_{status}', 'count') for status in STATUSES}
    logged = collections.Counter(str(status) if str(status) in STATUSES else 'other' for _, _, status, _, _ in log)
    run.dropped[phase] = metric(data, 'dropped_iterations', 'count')
    found = k6_counts(data)
    reasons = measure.load_integrity(logged, counted, exit_code)
    if len(log) != found['http_reqs']:
        reasons.append(f'요청 기록 {len(log)}건이 k6의 http_reqs {found["http_reqs"]}건과 다릅니다')
    starts = [start for *_, start, _ in log]
    short = measure.load_shortfall(rate, seconds, found['http_reqs'], found['dropped_iterations'],
                                   min(starts, default=None), max(starts, default=None))
    pressure, short = pressure_of(data, rate, short)
    return {'data': data, 'log': log, 'statuses': counted, 'counts': found, 'short': short, 'pressure': pressure,
            'reasons': [f'{phase}: {reason}' for reason in reasons]}


def counts():
    receipts, ledger = rows('SELECT (SELECT count(*) FROM event_receipt), (SELECT count(*) FROM ledger)')[0]
    return int(receipts), int(ledger)


def observe(run, method, load, planned_end, accepted_after_load, series=False):
    """표본을 모으며 처리가 끝나기를 기다린다. 판정은 모은 표본으로 한다(measure.completed_at).

    부하가 끝났을 시각(planned_end)부터 0.5초 간격으로 본다. series면 지금부터 모아 적체의 추이를 남긴다.
    accepted_after_load()는 k6가 끝난 뒤 (202를 받은 노출 수, 마지막 응답 시각)을 준다. 그 전에 모은 표본도
    판정에 쓰므로 k6가 늦게 끝나도 완료 시각이 밀리지 않는다.
    """
    deadline = planned_end + DRAIN_TIMEOUT
    samples, known, found, tick = [], None, None, 0
    while time.time() < deadline and found is None:
        after_load = time.time() >= planned_end
        if series or after_load:
            ends, committed = run.offsets() if method == 'kafka' else (None, None)
            receipts, ledger = counts() if after_load or tick % DB_SAMPLE_EVERY == 0 else (None, None)
            samples.append({'t': time.time(), 'ends': ends, 'committed': committed, 'receipts': receipts,
                            'ledger': ledger})
            tick += 1
        if known is None and load[0].poll() is not None:
            known = accepted_after_load()
        if known:
            found = measure.completed_at(samples, known[0], method, known[1])
        if found is None:
            time.sleep(POLL_DRAIN_SECONDS)
    if known is None:
        accepted_after_load()
    if found:
        messages = sum(found['ends'].values()) if method == 'kafka' else found['receipts']
    else:
        messages = sum(run.offsets()[0].values()) if method == 'kafka' else counts()[0]
    gaps = [b['t'] - a['t'] for a, b in zip(samples, samples[1:])]
    return {'drained': bool(found), 'observed_at': found['t'] if found else None, 'messages': messages,
            'interval_seconds': statistics.median(gaps) if gaps else None,
            'already_done_at_first_poll': bool(found and found['first_sample']), 'samples': samples}


def compact_series(samples, origin):
    return [{'t': round(sample['t'] - origin, 2),
             'end': None if sample['ends'] is None else sum(sample['ends'].values()),
             'committed': None if sample['committed'] is None else sum(sample['committed'].values()),
             'receipts': sample['receipts'], 'ledger': sample['ledger']} for sample in samples]


def run_load(run, phase, method, plan, rate, seconds, before_observing=None, accepted_before=0, series=False):
    """부하 하나를 걸고 처리가 끝날 때까지 관측한다. (부하의 결과, 관측, before_observing의 반환값)"""
    load = event_load(run, phase, plan, rate, seconds, wait=False)
    planned_end = time.time() + seconds
    context = before_observing(load) if before_observing else None
    outcome = {}

    def accepted_after_load():
        exit_code = run.finish(load, seconds + 120)
        outcome.update(event_outcome(run, phase, load, exit_code, rate, seconds))
        log = outcome['log']
        accepted = accepted_before + len({i for i, _, status, _, _ in log if status == 202})
        return accepted, max((start + duration for *_, start, duration in log), default=planned_end * 1000) / 1000

    completion = observe(run, method, load, planned_end, accepted_after_load, series=series)
    return outcome, completion, context


def acceptance_records(run, method, messages):
    """수락 기록의 event_id와, 끝까지 읽었고 더 늘지 않았는지."""
    if method == 'sync':
        records = {event for event, in rows('SELECT event_id FROM event_receipt')}
        return records, counts()[0] == messages
    dumped = topic_dump(messages)
    return set(dumped), len(dumped) == messages and sum(run.offsets()[0].values()) == messages


def ledger_rows(prefix_is_warm):
    """워밍업(w-)의 원장 또는 그 밖의 원장. 어느 쪽에도 속하지 않는 과금은 본 부하의 '예상 밖'으로 잡힌다."""
    negate = '' if prefix_is_warm else 'NOT '
    return [(impression, kind, int(amount)) for impression, kind, amount in rows(
        f"SELECT impression_id, entry_type, amount_milli_krw FROM ledger WHERE impression_id {negate}LIKE 'w-%'")]


def epoch(sql):
    value = psql(sql).strip()
    return float(value) if value else None


def cpu_seconds(process):
    """프로세스가 쓴 CPU 시간. 이미 끝났으면 None이다."""
    output = run_command(['ps', '-o', 'time=', '-p', str(process.pid)], check=False)
    return measure.parse_cpu_time(output) if process.poll() is None and output.strip() else None


def cpu_used(start, process):
    used = between(start, cpu_seconds(process))
    return None if used is None else round(used, 2)


def dead(processes):
    return [name for name, process in processes.items() if process.poll() is not None]


def between(start, end):
    return None if start is None or end is None else end - start


def requests_for_audit(log):
    return [(impression, event, status) for impression, event, status, _, _ in log]


def event_experiment(run, condition, seconds_warm, seconds, smoke, experiment):
    method, rate = condition['method'], condition['rate']
    timeout_ms = condition.get('session_timeout_ms')
    worker_args = ([f'--spring.kafka.consumer.properties.session.timeout.ms={timeout_ms}'] if timeout_ms else [])
    concurrency = condition['concurrency']
    max_batch = condition.get('max_batch')
    if max_batch:
        worker_args.append(f'--adlab.kafka.max-batch={max_batch}')
    kill = kills_worker(experiment, condition)
    run.stage = '앱 기동'
    processes = {'collector': run.app('collector', intake=method)}
    if method == 'kafka':
        processes['worker'] = run.app('worker', extra=worker_args, concurrency=concurrency)
    if not run.session.token_checked:
        run.stage = '토큰 대조'
        check_token_format(run)
        run.session.token_checked = True

    run.stage = '워밍업'
    plan, warm_served = seed_events(run, 'w', rate, seconds_warm, run.session.seed)
    warm, completion, _ = run_load(run, 'warm', method, plan, rate, seconds_warm)
    reasons = warm['reasons']
    records, complete = acceptance_records(run, method, completion['messages'])
    warm_check = audit.audit(requests_for_audit(warm['log']), records, complete, warm_served, ledger_rows(True))
    if not (completion['drained'] and warm_check['passed']):
        reasons.append('워밍업이 모두 처리되지 않았습니다: ' + json.dumps(summarize_audit(warm_check), ensure_ascii=False))
    warm_messages = completion['messages']
    warm_accepted = len({i for i, _, status, _, _ in warm['log'] if status == 202})

    run.stage = '본 부하'
    plan, served = seed_events(run, 'm', rate, seconds, run.session.seed + 1)
    cpu_start = {name: cpu_seconds(process) for name, process in processes.items()}
    cpu, monitors = {}, []

    def watch_database(load):
        monitors.append(DbMonitor(seconds))

    def interrupt_worker(load):
        run.stage = 'worker 강제 종료'
        killed, cpu_at_kill, processes['worker-restarted'], found = kill_and_restart(
            run, load, processes.pop('worker'), 5 if smoke else 10, warm_messages, rate, worker_args, concurrency)
        cpu['worker'] = between(cpu_start.pop('worker'), cpu_at_kill)
        cpu_start['worker-restarted'] = 0.0
        reasons.extend(found)
        return killed

    main_started = time.time()
    main, completion, killed = run_load(run, 'main', method, plan, rate, seconds,
                                        interrupt_worker if kill else watch_database,
                                        warm_accepted, series=True)
    database = monitors[0].finish() if monitors else None
    log, statuses = main['log'], main['statuses']
    reasons += main['reasons']
    cpu.update({name: cpu_used(cpu_start[name], process) for name, process in processes.items()})
    died = dead(processes)
    records, complete = acceptance_records(run, method, completion['messages'])

    run.stage = '검산'
    if killed:
        restarted = processes['worker-restarted']
        text = (run.directory / 'worker-restarted.log').read_text(errors='replace')
        if (restarted.poll() is not None or http('GET', f'http://127.0.0.1:{PORTS["worker"]}/actuator/health')[0] != 200
                or 'partitions assigned:' not in text):
            reasons.append('다시 띄운 worker가 정상이 아닙니다')
    checked = audit.audit(requests_for_audit(log), records, complete, served, ledger_rows(False))
    sent = len(log)
    load_start = min((start for *_, start, _ in log), default=None)
    load_end = max((start + duration for *_, start, duration in log), default=None)
    first_received = epoch("SELECT extract(epoch FROM min(received_at)) FROM event_receipt WHERE event_id LIKE 'm-%'")
    last_charged = epoch("SELECT extract(epoch FROM max(created_at)) FROM ledger WHERE impression_id LIKE 'm-%'")
    drained = completion['drained']
    values = main['data']['metrics'].get('accepted_ms', {}).get('values') or {}
    valid = checked['valid'] and not reasons
    processed = valid and checked['passed'] and drained and not died
    observed = completion['observed_at'] if processed else None
    result = {
        'sent': sent,
        'k6': {'warm': warm['counts'], 'main': main['counts']},
        'statuses': statuses,
        'ratio_429': statuses['429'] / sent if sent else None,
        'ratio_503': statuses['503'] / sent if sent else None,
        'ratio_connection_error': statuses['0'] / sent if sent else None,
        'accepted_ms': {name: values.get(key) for name, key in (('p50', 'p(50)'), ('p95', 'p(95)'), ('p99', 'p(99)'))},
        'drained': drained,
        'completion': {
            # 부하의 첫 요청부터, 모두 처리된 것을 처음 관측한 때까지(k6와 도구의 시계)
            'seconds_until_all_charged': between(load_start and load_start / 1000, observed),
            'seconds_after_load_end': between(load_end and load_end / 1000, observed),
            'observed_at': completion['observed_at'],
            'interval_seconds': completion['interval_seconds'],
            'already_done_at_first_poll': completion['already_done_at_first_poll'],
            # 보조 값. created_at은 INSERT 직전의 앱 시각이라 커밋보다 이르다
            'created_at_based_seconds': between(first_received, last_charged),
        },
        'cpu_seconds': {name: None if value is None else round(value, 2) for name, value in cpu.items()},
        'audit': summarize_audit(checked),
        'valid': valid,
        # 처리는 끝까지 했어도 계획한 부하를 못 냈으면 정상 결과가 아니다
        'processed': processed,
        'passed': processed and not main['short'] and not warm['short'],
        'generator_limit': main['short'],
        'generator_limit_warm': warm['short'],
        'load_pressure': main['pressure'],
        'invalid_reasons': reasons + ([] if checked['valid'] else ['검산을 할 수 없습니다(수락 기록 불완전 또는 예상 밖 응답)']),
    }
    if not kill:
        result['db'] = database
        result['series'] = compact_series(completion['samples'], main_started)
        # series의 t는 main_started 기준이므로 첫 요청 시각도 같은 기준으로 바꾼다
        result['ledger_rate'] = measure.ledger_rate(
            result['series'], None if load_start is None else load_start / 1000 - main_started, seconds)
        # sync는 요청 안에서 처리하므로 적체와 처리량이 따로 없다
        processing = measure.load_processing(completion['samples'], rate, load_start and load_start / 1000,
                                             load_end and load_end / 1000) if method == 'kafka' else None
        result['throughput'] = processing
        if processing and processing['inflow_short']:
            result['warnings'] = [f'토픽 유입이 초당 {processing["inflow_per_second"]:.0f}건으로 '
                                  f'도착률 {rate}보다 적습니다']
    if died:
        result['failure'] = f'{", ".join(died)} 프로세스가 부하 중에 죽었습니다'
    elif not processed and valid:
        result['failure'] = '모두 처리되지 않았습니다' if not drained else '검산 불일치 또는 202 없음'
    worker_logs = ('worker', 'worker-restarted') if kill else ('worker',)
    if max_batch:
        # 설정이 적용되지 않은 jar를 재면 비교가 성립하지 않는다
        applied = logged_settings(run, worker_logs, 'max.poll.records')
        result['max_poll_records_in_log'] = applied
        wrong = {name: found for name, found in applied.items() if found != [max_batch]}
        if wrong:
            result.update(valid=False, processed=False, passed=False)
            result['invalid_reasons'].append(f'consumer의 max.poll.records가 조건({max_batch})과 다릅니다: {wrong}')
    if kill:
        expected = [timeout_ms or 45_000]
        applied = logged_settings(run, worker_logs, 'session.timeout.ms')
        result['session_timeout_ms_in_log'] = applied
        wrong = {name: found for name, found in applied.items() if found != expected}
        if wrong:
            result.update(valid=False, processed=False, passed=False)
            result['invalid_reasons'].append(f'consumer의 session.timeout.ms가 조건({expected[0]})과 다릅니다: {wrong}')
    if killed:
        restarted_at = killed['restarted_at']
        samples = completion['samples']
        target, baseline = killed.pop('restart_ends'), killed.pop('restart_committed')
        killed['first_commit_seconds_after_restart'] = between(restarted_at, measure.first_commit_at(samples, baseline))
        killed['caught_up_seconds_after_restart'] = between(restarted_at, measure.caught_up_at(samples, target))
        killed['all_done_seconds_after_restart'] = between(restarted_at, observed)
        killed['series'] = compact_series(samples, restarted_at)
        killed['broker_log'] = [line[:300] for line in run_command(['docker', 'logs', KAFKA]).splitlines()
                                if GROUP in line and re.search(r'(?i)heartbeat|session|removed|removing|expir', line)][:10]
        result['kill'] = killed
        if killed['backlogged_before_kill']:
            result['warnings'] = [f'종료 직전에 적체가 {killed["backlog_at_kill"]}건 있었습니다(도착률 1초분 {rate}건 초과). '
                                  '따라잡은 시간에 처리량 부족이 섞입니다']
    return result


def logged_settings(run, names, key):
    """앱 로그에 찍힌 consumer 설정값. {로그 이름: 값 목록}"""
    return {name: sorted({int(value) for value in re.findall(
        re.escape(key) + r' = (\d+)', (run.directory / f'{name}.log').read_text(errors='replace'))})
        for name in names}


def kill_and_restart(run, load, worker, after, warm_messages, rate, worker_args, concurrency):
    """본 부하가 시작되고 after초 뒤 worker를 kill -9하고 5초 뒤 다시 띄운다. 도구가 띄운 PID에만 보낸다."""
    started = []

    def load_started():
        first = epoch("SELECT extract(epoch FROM min(received_at)) FROM event_receipt WHERE event_id LIKE 'm-%'")
        started.extend([first] if first else [])
        return bool(first)

    run.wait_for(load_started, 60, '본 부하의 수신이 시작되지 않았습니다', interval=0.1)
    time.sleep(max(0.0, started[0] + after - time.time()))
    messages = sum(run.offsets()[0].values()) - warm_messages
    receipts = int(scalar("SELECT count(*) FROM event_receipt WHERE event_id LIKE 'm-%'"))
    charged = int(scalar("SELECT count(*) FROM ledger WHERE impression_id LIKE 'm-%'"))
    cpu = cpu_seconds(worker)
    ends, committed = run.offsets()
    backlog = sum(ends.values()) - sum(committed.values())
    behind = measure.backlogged(ends, committed, rate)
    reasons = []
    if load[0].poll() is not None:
        reasons.append('종료하기 전에 본 부하가 끝났습니다')
    if worker.poll() is not None:
        reasons.append('종료하기 전에 worker가 이미 죽어 있었습니다')
    killed_at = time.time()
    worker.send_signal(signal.SIGKILL)
    worker.wait()
    if worker.returncode != -signal.SIGKILL:
        reasons.append(f'worker의 종료 코드가 -9가 아닙니다: {worker.returncode}')
    run.session.processes.stop(worker)
    time.sleep(5)
    # 따라잡아야 할 끝. 다시 띄우기 직전에 읽는다
    ends, committed = run.offsets()
    restarted_at = time.time()
    restarted = run.app('worker', wait=False, name='worker-restarted', extra=worker_args, concurrency=concurrency)
    killed = {'pid': worker.pid, 'killed_at': killed_at, 'restarted_at': restarted_at,
              'seconds_after_load_start': killed_at - started[0], 'messages_at_kill': messages,
              'receipts_at_kill': receipts, 'charged_at_kill': charged,
              'backlog_at_kill': backlog, 'backlogged_before_kill': behind,
              'messages_at_restart': sum(ends.values()) - warm_messages,
              'backlog_at_restart': sum(ends.values()) - sum(committed.values()),
              'restart_ends': ends, 'restart_committed': committed}
    return killed, cpu, restarted, reasons


def summarize_audit(checked):
    """결과 파일에는 어긋난 ID를 앞의 20개만 남긴다."""
    return {key: ({'count': len(value), 'first': value[:20]} if isinstance(value, list) else value)
            for key, value in checked.items()}


# ---- M2 ----

def mock_fault(mode, delay_ms):
    status, text = http('PUT', f'http://127.0.0.1:{MOCK_PORT}/mock-dsp/v1/fault', {'mode': mode, 'delayMs': delay_ms})
    if status != 200:
        raise RuntimeError(f'Mock 장애 설정 실패: {status} {text}')


def serving_metrics():
    """serving의 DSP 지표. 결과별 누적 호출 수와 동시 호출 수의 누적 버킷."""
    text = http('GET', f'http://127.0.0.1:{PORTS["serving"]}/actuator/prometheus')[1]
    calls = {result: float(value) for result, value
             in re.findall(r'^adlab_dsp_call_seconds_count\{[^}]*result="([^"]+)"[^}]*\} (\S+)', text, re.M)}
    buckets = {float(bound): float(value) for bound, value
               in re.findall(r'^adlab_dsp_inflight_bucket\{[^}]*le="([^"]+)"[^}]*\} (\S+)', text, re.M)}
    if not buckets:
        raise RuntimeError('동시 호출 버킷이 없습니다. SLO 설정이 적용되지 않았습니다')
    return {'calls': calls, 'inflight': buckets}


def inflight_max(before, after):
    """두 시점 사이에 기록한 동시 호출 수의 최댓값. 호출이 없으면 0, 경계를 넘으면 None."""
    total = after[float('inf')] - before[float('inf')]
    return next((None if bound == float('inf') else int(bound)
                 for bound in sorted(after) if after[bound] - before[bound] >= total), 0) if total else 0


def decision_load(run, label, rate, seconds, wait=True):
    return run.k6('serving.js', label, {
        'RATE': str(rate), 'SECONDS': str(seconds), 'TOKEN': run.session.client_token, 'RUN': label,
        'URL': f'http://127.0.0.1:{PORTS["serving"]}'}, wait=wait)


def wait_circuit_closed(run):
    """정상 상태에서 결정 5건이 모두 DSP 광고를 받고 서킷 차단이 늘지 않을 때까지 기다린다."""
    attempt = [0]

    def closed():
        before = serving_metrics()['calls'].get('circuit_open', 0)
        for _ in range(5):
            attempt[0] += 1
            body = {'playbackSessionId': f'probe-{attempt[0]}', 'breakId': 'break-1', 'placementId': 'bench-m2',
                    'deviceType': 'CTV', 'contentType': 'LIVE', 'viewerKey': 'synthetic-viewer', 'requestedAds': 2,
                    'breakDurationSec': 60}
            status, text = http('POST', f'http://127.0.0.1:{PORTS["serving"]}/v1/ad-decisions', body,
                                {'X-Client-Token': run.session.client_token})
            if status != 200 or not any(ad['source'] == 'DSP' for ad in json.loads(text)['ads']):
                return False
        return serving_metrics()['calls'].get('circuit_open', 0) == before

    run.wait_for(closed, 60, '정상 상태에서 DSP 광고를 받지 못합니다(서킷이 닫히지 않음)', interval=1)


def decision_outcome(run, phase, load, exit_code, rate, seconds):
    """한 부하의 요청, 통계, 무효 사유, 계획한 부하를 못 낸 이유."""
    data = json.loads(load[1].read_text())
    requests = measure.parse_decisions(load[2].read_text(errors='replace'))
    run.dropped[phase] = metric(data, 'dropped_iterations', 'count')
    stats = measure.decision_stats(requests)
    counted = {name[2:]: value['values']['count'] for name, value in data['metrics'].items()
               if name.startswith('n_') and value['values']['count']}
    found = k6_counts(data)
    reasons = [*measure.load_integrity(stats['counts'], counted, exit_code), *measure.invalid_decisions(stats)]
    if len(requests) != found['http_reqs']:
        reasons.append(f'요청 기록 {len(requests)}건이 k6의 http_reqs {found["http_reqs"]}건과 다릅니다')
    starts = [start for start, *_ in requests]
    short = measure.load_shortfall(rate, seconds, found['http_reqs'], found['dropped_iterations'],
                                   min(starts, default=None), max(starts, default=None))
    pressure, short = pressure_of(data, rate, short)
    return {'requests': requests, 'stats': stats, 'counts': found, 'short': short, 'pressure': pressure,
            'reasons': [f'{phase}: {reason}' for reason in reasons]}


def watch_circuit(run, load, before):
    """부하를 시작하고 일정 시간 serving의 지표를 읽어, circuit_open이 처음 늘어난 것을 찾는다.

    열린 시각은 '늘지 않은 것을 마지막으로 읽기 시작한 때'와 '늘어난 것을 처음 읽은 때' 사이다.
    격리를 끈 조건처럼 열리지 않아도 같은 시간 동안 읽어, 읽는 부하가 조건마다 같게 한다.
    """
    deadline = time.time() + CIRCUIT_POLL_SECONDS
    previous, found, settled, scrapes, intervals = time.time(), None, None, [], []
    while time.time() < deadline and load[0].poll() is None:
        started = time.time()
        try:
            metrics = serving_metrics()
        except OSError:
            time.sleep(CIRCUIT_POLL_SLEEP)
            continue
        finished = time.time()
        scrapes.append(finished - started)
        intervals.append(started - previous)
        if found is None and metrics['calls'].get('circuit_open', 0) > before['calls'].get('circuit_open', 0):
            found = (previous, finished, metrics)
        elif found and settled is None and started >= found[1] + CIRCUIT_SETTLE_SECONDS:
            settled = metrics
        previous = started
        time.sleep(CIRCUIT_POLL_SLEEP)
    polling = {'polls': len(scrapes), 'window_seconds': CIRCUIT_POLL_SECONDS,
               'interval_ms_median': statistics.median(intervals) * 1000 if intervals else None,
               'scrape_ms_median': statistics.median(scrapes) * 1000 if scrapes else None}
    return (*found, settled) if found else None, polling


def decision_experiment(run, condition, seconds_warm, seconds, steps=(), beside=None):
    """결정 부하 하나. steps는 목표 부하로 데우기 전에 돌릴 (도착률, 초) 목록이고, beside는 본 부하 동안만 여는
    컨텍스트 관리자다. steps를 주면 단계마다 시작하기 전에 그 RUN의 결정이 DB에 몇 건 있는지도 센다."""
    rate = condition['rate']
    run.existing_decisions = existing = {}
    run.load_reasons = loaded = []

    def count_existing(label):
        if steps:
            existing[label] = int(scalar(f"SELECT count(*) FROM ad_decision WHERE session_id LIKE '{label}-%'"))

    run.stage = '앱 기동'
    serving = run.app('serving', extra=[
        f'--adlab.dsp.isolation-enabled={"true" if condition["isolation"] == "on" else "false"}',
        '--management.metrics.distribution.slo.adlab.dsp.inflight='
        + ','.join(map(str, range(1, INFLIGHT_BUCKETS + 1)))])
    seed_placement('bench-m2')
    psql('CHECKPOINT;\nANALYZE;\n')
    mock_fault('NORMAL', NORMAL_DELAY_MS)

    run.stage = '워밍업'
    stepped, step_reasons, step_short = [], [], []
    for step_rate, step_seconds in steps:
        label = f'step-{step_rate}'
        count_existing(label)
        load = decision_load(run, label, step_rate, step_seconds, wait=False)
        found = decision_outcome(run, label, load, run.finish(load, step_seconds + 120), step_rate, step_seconds)
        step_reasons += found['reasons']
        loaded += found['reasons']
        step_short += [f'{label}: {reason}' for reason in found['short']]
        stepped.append({'label': label, 'rate': step_rate, 'seconds': step_seconds, 'counts': found['counts'],
                        'stats': found['stats'], 'generator_limit': found['short']})
    count_existing('warm')
    load = decision_load(run, 'warm', rate, seconds_warm, wait=False)
    warm = decision_outcome(run, 'warm', load, run.finish(load, seconds_warm + 120), rate, seconds_warm)
    loaded += warm['reasons']
    reasons = step_reasons + warm['reasons']
    warm_short = step_short + warm['short']
    asking_serving(wait_circuit_closed, run)

    run.stage = '본 부하'
    mode, delay = FAULTS[condition['fault']]
    mock_fault(mode, delay)
    cpu_start = cpu_seconds(serving)
    count_existing('main')
    before = asking_serving(serving_metrics)
    with beside if beside is not None else contextlib.nullcontext():
        load = decision_load(run, 'main', rate, seconds, wait=False)
        monitor = DbMonitor(seconds)
        opened, polling = asking_serving(watch_circuit, run, load, before)
        exit_code = run.finish(load, seconds + 120)
    died = dead({'serving': serving})
    # 지표를 읽지 못하면 0이 아니라 없음이다. 부하 결과는 남긴다
    after = None
    if not died:
        try:
            after = asking_serving(serving_metrics)
        except ServingFailure:
            pass
    cpu = cpu_used(cpu_start, serving)
    database = monitor.finish()
    mock_fault('NORMAL', NORMAL_DELAY_MS)

    main = decision_outcome(run, 'main', load, exit_code, rate, seconds)
    requests = main['requests']
    loaded += main['reasons']
    reasons += main['reasons']
    first_block, snapshot, settled = None, None, None
    if opened and requests:
        lower, upper, snapshot, settled = opened
        first = min(start for start, *_ in requests)
        first_block = {'lower_ms': round(lower * 1000 - first), 'upper_ms': round(upper * 1000 - first),
                       'upper_ms_exact': upper * 1000 - first}
    calls = measure.split_calls(before['calls'], snapshot and snapshot['calls'], after and after['calls'])
    peaks = {}
    if after:
        peaks['total'] = inflight_max(before['inflight'], after['inflight'])
        if settled:
            peaks['before_block'] = inflight_max(before['inflight'], settled['inflight'])
            peaks['after_block'] = inflight_max(settled['inflight'], after['inflight'])
    # 동시 호출 지표의 표본 수가 실제로 보낸 호출 수다
    sent = None if after is None else int(after['inflight'][float('inf')] - before['inflight'][float('inf')])
    valid = not reasons and bool(requests)
    processed = valid and not died
    return {
        'whole': main['stats'],
        'k6': {'warm': warm['counts'], 'main': main['counts']},
        'first_block': first_block,
        # 지표를 읽는 시간 창 뒤에 처음 차단됐으면 전/후를 나눌 수 없다
        'blocked_after_poll_window': first_block is None and bool(calls and calls['total'].get('circuit_open')),
        'polling': polling,
        'dsp_calls': calls,
        'dsp_attempts': measure.dsp_attempts(calls and calls['total'], sent),
        'inflight_max': peaks,
        'cpu_seconds': {'serving': cpu},
        'db': database,
        'load_pressure': main['pressure'],
        'requests_log': str(load[2]),
        'valid': valid,
        'processed': processed,
        'passed': processed and not main['short'] and not warm_short,
        'generator_limit': main['short'],
        'generator_limit_warm': warm_short,
        'invalid_reasons': reasons,
        **({'steps': stepped, 'existing_decisions': existing} if steps else {}),
        **({'failure': 'serving 프로세스가 부하 중에 죽었습니다'} if died else {}),
    }


def mock_check(run, rate, seconds):
    """Mock만 500ms 지연으로 받아 낼 수 있는지 본다. 못 받으면 M2의 도착률을 낮춰야 한다."""
    mock_fault('DELAY', 500)
    load = run.k6('serving.js', 'mock-check', {'MODE': 'mock', 'RATE': str(rate), 'SECONDS': str(seconds),
                                               'URL': f'http://127.0.0.1:{MOCK_PORT}'}, wait=False)
    exit_code = run.finish(load, seconds + 120)
    mock_fault('NORMAL', NORMAL_DELAY_MS)
    data = json.loads(load[1].read_text())
    result = {'rate': rate, 'seconds': seconds, 'exit_code': exit_code,
              'ok': metric(data, 'n_MOCK_ok', 'count'), 'failed': metric(data, 'n_MOCK_failed', 'count'),
              'dropped_iterations': metric(data, 'dropped_iterations', 'count'),
              'duration_ms': data['metrics'].get('http_req_duration', {}).get('values')}
    result['short'] = measure.load_shortfall(rate, seconds, result['ok'] + result['failed'],
                                             result['dropped_iterations'], None, None)
    result['passed'] = result['ok'] > 0 and not result['failed'] and not result['short'] and not exit_code
    return result


# ---- 시작 전 확인과 환경 ----

def other_containers():
    lines = run_command(['docker', 'ps', '--format',
                         '{{.Names}}\t{{.Image}}\t{{.Label "com.docker.compose.project"}}']).splitlines()
    # 이름이 비슷해도 프로젝트 라벨이 다르면 남의 컨테이너다
    return [f'{name} ({image})' for name, image, project in (line.split('\t') for line in lines)
            if project != PROJECT]


def busy_java():
    def sample():
        found = {}
        for line in run_command(['ps', '-axo', 'pid=,pcpu=,command=']).splitlines():
            pid, cpu, command = line.split(None, 2)
            if re.match(r'\S*/?java(\s|$)', command):
                found[pid] = (float(cpu), command[:120])
        return found
    first = sample()
    time.sleep(2)
    return [f'{pid} {cpu}% {command}' for pid, (cpu, command) in sample().items()
            if cpu >= BUSY_JAVA_PERCENT and first.get(pid, (0,))[0] >= BUSY_JAVA_PERCENT]


def on_ac_power():
    return 'AC Power' in run_command(['pmset', '-g', 'batt'])


def preflight():
    """측정값이 흔들리는 조건이면 무엇 때문인지 보여 주고 끝낸다. 아무것도 멈추지 않는다."""
    if not shutil.which('k6'):
        raise SystemExit('k6가 없습니다. `brew install k6`로 설치하세요')
    for jar in (APP_JAR, MOCK_JAR):
        if not jar.is_file():
            raise SystemExit(f'jar가 없습니다: {jar}\n./gradlew :bootJar :mock-dsp:bootJar를 먼저 실행하세요')
    problems = []
    if not on_ac_power():
        problems.append('전원이 배터리입니다')
    free = shutil.disk_usage(BENCH).free
    if free < MIN_FREE_BYTES:
        problems.append(f'디스크 여유가 {free / 1024 ** 3:.1f} GB입니다({MIN_FREE_BYTES // 1024 ** 3} GB 필요)')
    for container in other_containers():
        problems.append(f'다른 컨테이너가 돌고 있습니다: {container}')
    for process in busy_java():
        problems.append(f'다른 Java 프로세스가 CPU를 쓰고 있습니다: {process}')
    # 우리 컨테이너가 남아 있는 것은 compose down으로 치우므로, 그때는 인프라 포트를 보지 않는다
    ours = run_command(['docker', 'ps', '-q', '--filter', f'label=com.docker.compose.project={PROJECT}']).strip()
    for port in [*PORTS.values(), *([] if ours else [DB_PORT, KAFKA_PORT, MOCK_PORT, RTT_PORT])]:
        with socket.socket() as probe:
            if probe.connect_ex(('127.0.0.1', port)) == 0:
                problems.append(f'포트 {port}를 이미 누가 쓰고 있습니다')
    if problems:
        raise SystemExit('측정을 시작하지 않습니다.\n  ' + '\n  '.join(problems))


def sha256(path):
    return hashlib.sha256(pathlib.Path(path).read_bytes()).hexdigest()


def output_of(*command):
    return subprocess.run(command, capture_output=True, text=True, cwd=ROOT).stdout.strip() or None


def runtime_environment():
    """결과를 섞을 수 있는지에 영향을 주는 실행 환경. 이미지가 없으면 받고 Mock 이미지는 빌드한다."""
    images = {}
    for image in BASE_IMAGES:
        if not output_of('docker', 'image', 'inspect', '--format', '{{.Id}}', image):
            run_command(['docker', 'pull', image])
        images[image] = run_command(['docker', 'image', 'inspect', '--format', '{{.Id}}', image]).strip()
    compose('build', 'mock-dsp')
    images['mock-dsp'] = run_command(['docker', 'image', 'inspect', '--format', '{{.Id}}', MOCK_IMAGE]).strip()
    limits = json.loads(compose('config', '--format', 'json'))['services']
    return {
        'docker': run_command(['docker', 'info', '--format',
                               'CPU {{.NCPU}}, 메모리 {{.MemTotal}} bytes, {{.ServerVersion}}']).strip(),
        'container_limits': {name: {'cpus': service.get('cpus'), 'mem_limit': service.get('mem_limit')}
                             for name, service in limits.items()},
        'images': images,
        'java': run_command([java_home() + '/bin/java', '--version']).splitlines()[0],
        'k6': run_command(['k6', 'version']).strip(),
    }


def describe(session):
    return {
        **session.environment,
        'cpu': output_of('sysctl', '-n', 'machdep.cpu.brand_string') or platform.machine(),
        'cpu_count': os.cpu_count(),
        'memory_bytes': int(output_of('sysctl', '-n', 'hw.memsize') or 0),
        'os': platform.platform(),
        'jvm_options': JVM_OPTIONS,
        'app_arguments': session.app_arguments,
        'app_environment_keys': list(APP_ENV_KEYS),
        'open_files': session.open_files,
        'compose_project': PROJECT,
        'seed': session.seed,
        'git_commit': output_of('git', 'rev-parse', 'HEAD'),
        'app_jar_sha256': session.app_sha,
        'mock_jar_sha256': session.mock_sha,
        'ac_power': on_ac_power(),
    }


# ---- 실행 ----

class Session:
    def __init__(self, output, seed, smoke):
        self.output = output
        self.seed = seed
        self.smoke = smoke
        self.processes = Processes()
        self.client_token = secrets.token_hex(16)
        self.signing_key = secrets.token_hex(32)
        self.token_checked = False
        # 앱에 주는 인자. M6은 변경 전·후 jar마다 바꾼다
        self.app_arguments = APP_ARGUMENTS
        self.environment = None
        self.open_files = None
        self.app_jar = output / 'app.jar'
        self.probe_libs = output / 'probe-lib'
        self.app_sha = sha256(APP_JAR) if APP_JAR.is_file() else None
        self.mock_sha = sha256(MOCK_JAR) if MOCK_JAR.is_file() else None
        self.code_sha = {name: sha256(BENCH / name) for name in CODE_FILES}

    def fingerprint(self, experiment):
        """결과를 이어 쓰거나 합칠 수 있는지 가르는 값."""
        warm, seconds = durations(experiment, self.smoke)
        return measure.fingerprint({'app': self.app_sha, 'mock': self.mock_sha, 'code': self.code_sha,
                                    'seed': self.seed, 'experiment': experiment, 'warm': warm, 'seconds': seconds,
                                    'environment': self.environment})

    def prepare(self):
        """측정을 시작할 때 한 번 한다."""
        self.output.mkdir(parents=True, exist_ok=True)
        # 측정 중에 다시 빌드해도 같은 jar를 재도록 복사해 둔다
        shutil.copyfile(APP_JAR, self.app_jar)
        shutil.rmtree(self.probe_libs, ignore_errors=True)
        self.probe_libs.mkdir()
        with zipfile.ZipFile(self.app_jar) as jar:
            for entry in jar.namelist():
                if re.match(r'BOOT-INF/lib/(kafka-clients|slf4j-api)-.*\.jar$', entry):
                    (self.probe_libs / pathlib.Path(entry).name).write_bytes(jar.read(entry))


def result_path(output, experiment, condition, repeat):
    return output / experiment / f'{condition["id"]}-r{repeat}.json'


def previous_result(session, experiment, condition, repeat):
    """이어 돌릴 때 건너뛸 결과. 구성이 다르거나 무효면 None이라 다시 잰다."""
    path = result_path(session.output, experiment, condition, repeat)
    if not path.exists():
        return None
    result = json.loads(path.read_text())
    return result if measure.reusable(result, session.fingerprint(experiment)) else None


def fresh_directory(parent):
    """실행마다 새 디렉터리. 앞 실행의 로그가 판정에 섞이지 않는다."""
    return parent / f'{time.strftime("%Y%m%d-%H%M%S")}-{time.time_ns() % 1_000_000:06d}'


def run_condition(session, experiment, condition, repeat):
    path = result_path(session.output, experiment, condition, repeat)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.unlink(missing_ok=True)
    seconds_warm, seconds = durations(experiment, session.smoke, condition)
    run = Run(session, fresh_directory(path.with_suffix('')))
    result = {'experiment': experiment, 'condition': condition, 'repeat': repeat, 'smoke': session.smoke,
              'fingerprint': session.fingerprint(experiment), 'warm_seconds': seconds_warm, 'seconds': seconds,
              'started_at': time.time()}

    def save(measured):
        result.update(measured, dropped=run.dropped,
                      elapsed_seconds=round(time.time() - result['started_at'], 1))
        path.write_text(json.dumps(result, ensure_ascii=False, indent=2))

    try:
        run.stage = '인프라 기동'
        fresh_infrastructure()
        if experiment == 'm2':
            measured = decision_experiment(run, condition, seconds_warm, seconds)
        else:
            measured = event_experiment(run, condition, seconds_warm, seconds, session.smoke, experiment)
        # 앱과 k6를 내린 뒤에 본다. 다른 작업이 도중에 시작됐으면 무효라 --resume이 다시 잰다
        session.processes.stop_all()
        run.stage = '방해 요소 확인'
        found = measure.interference(other_containers(), busy_java(), on_ac_power())
        if found:
            measured.update(valid=False, processed=False, passed=False,
                            invalid_reasons=[*measured.get('invalid_reasons', []), *found])
        run.stage = '환경 기록'
        measured['environment'] = describe(session)
        save(measured)
    except BaseException as error:
        # 무엇이 실패했는지 결과로 남긴다. 중단 신호(SystemExit, Ctrl+C)는 남긴 뒤 그대로 올린다
        message = f'{type(error).__name__}: {error}'[:2000]
        save({'valid': False, 'passed': False, 'stage': run.stage, 'error': message,
              'invalid_reasons': [f'{run.stage} 단계에서 실패: {message}']})
        if not isinstance(error, Exception):
            raise
    finally:
        session.processes.stop_all()
    print(f'  통과 {result["passed"]}, 유효 {result["valid"]}, 버려진 반복 {run.dropped}, '
          f'{result["elapsed_seconds"]:.0f}초 -> {path}')
    for reason in result.get('invalid_reasons', []):
        print(f'    무효: {reason[:300]}')
    return result


def summarize(session, experiment, repeats):
    results = [json.loads(path.read_text()) for path in sorted((session.output / experiment).glob('*-r*.json'))]
    summary = measure.summarize(
        results, experiment, repeats, session.fingerprint(experiment),
        lambda log: measure.parse_decisions(pathlib.Path(log).read_text(errors='replace')))
    path = session.output / f'{experiment}-summary.json'
    path.write_text(json.dumps(summary, ensure_ascii=False, indent=2))

    def shown(value):
        return '-' if value is None else (
            f'{value["median"]:.4g} ({value["min"]:.4g}~{value["max"]:.4g}, n={value["n"]})')

    print(f'\n[{experiment}] 중앙값 (최소~최대)')
    for name, entry in summary.items():
        flags = [text for condition, text in (
            (not entry['passed'], '실패'),
            (entry['generator_limit'], f'부하 발생기 한계: {", ".join(entry.get("generator_limit_phases", []))}'),
            (entry['invalid'], f'무효 {entry["invalid"]}회'), (entry['incomplete'], f'미완료 {entry["incomplete"]}회'))
            if condition]
        if entry.get('warned'):
            flags.append('주의')
        group = f' ({"/".join(entry["groups"])})' if entry.get('groups') else ''
        print(f'  {name}{group} x{entry["repeats"]} {"[" + ", ".join(flags) + "]" if flags else ""}')
        if entry.get('followed'):
            print(f'    worker: 도착률을 따라감 {entry["followed"]}회(처리 한계는 알 수 없음)')
        if entry.get('db', {}).get('samples') or entry.get('db', {}).get('errors'):
            db = entry['db']
            print(f'    DB 표본 {db["samples"]}개, 조회 오류 {db["errors"]}건, 표본당 대기 이벤트 {db["waits_per_sample"]}')
        print(f'    버려진 반복: {entry["dropped"]}')
        for label, value in entry['values'].items():
            print(f'    {label}: {shown(value)}')
        for phase, found in entry.get('phases', {}).items():
            print(f'    [{phase}] 요청 {shown(found["requests"])}, p50 {shown(found["p50 ms"])} ms, '
                  f'p99 {shown(found["p99 ms"])} ms, 503 {shown(found["503 비율"])}')
            for key, ratio in found['ratios'].items():
                print(f'      {key}: {shown(ratio)}')
        if 'audit' in entry:
            print(f'    검산 합계: {entry["audit"]}')
        for problem in entry['problems']:
            print(f'    {problem[:300]}')
    limit = {name: entry for name, entry in summary.items() if 'M2a' in (entry.get('groups') or [])}
    if limit:
        print('  [M2a 도착률별] 도착률: 결정 p95 / p99 ms, 503 비율, DSP를 부르지 않음 비율, DSP_TIMEOUT 비율')
        for name, entry in sorted(limit.items(), key=lambda item: int(item[0].rsplit('-', 1)[1])):
            values = {key: entry['values'].get(key)
                      for key in ('결정 p95 ms', '결정 p99 ms', '503 비율', 'DSP를 부르지 않음 비율', 'DSP_TIMEOUT 비율')}
            print(f'    {name.rsplit("-", 1)[1]}: ' + ', '.join(shown(value) for value in values.values()))
    print(f'요약: {path}')
    return all(entry['passed'] for entry in summary.values())


def saved_results(experiment):
    for path in [*WORK.glob(f'results/{experiment}/*-r*.json'), *WORK.glob(f'smoke/{experiment}/*-r*.json')]:
        result = json.loads(path.read_text())
        if result.get('valid'):
            yield result


def overhead(experiment, kill=False):
    """조건당 부대 시간(부하 밖의 시간)의 중앙값. 적체를 처리한 결과는 빼고, 적체 시간은 따로 더한다.

    M4는 강제 종료 조건(kill)의 부대 시간이 달라 따로 구한다.
    """
    values = [result['elapsed_seconds'] - result['warm_seconds'] - result['seconds']
              for result in saved_results(experiment)
              if (result.get('throughput') or {}).get('followed', True)
              and (experiment != 'm4' or kills_worker(experiment, result['condition']) == kill)]
    default = DEFAULT_OVERHEAD['m3' if kill else experiment]
    return (statistics.median(values), len(values)) if values else (default, 0)


def worker_rates():
    """consumer 수별 worker 처리량. 적체가 있었던 결과의 중앙값이고 없으면 기본값이다."""
    measured = collections.defaultdict(list)
    for result in saved_results('m1'):
        found = result.get('throughput') or {}
        if found.get('per_second'):
            measured[result['condition'].get('concurrency', CONSUMER_CONCURRENCY)].append(found['per_second'])
    return {count: statistics.median(measured[count]) if measured[count] else default
            for count, default in DEFAULT_THROUGHPUT.items()}


def plan(experiments, repeats):
    total, rates = 0, worker_rates()
    for experiment in experiments:
        found = conditions(experiment)
        warm, seconds = durations(experiment, False)
        extra, samples = overhead(experiment)
        extras = [overhead(experiment, True)[0] if experiment == 'm4' and condition.get('kill') else extra
                  for condition in found]
        drain = 0
        if experiment in ('m1', 'm4'):
            # kafka는 처리량보다 빠른 부하의 적체가 워밍업과 본 부하 뒤에 각각 남는다
            drain = sum(measure.drain_seconds(condition['rate'], phase, rates[condition['concurrency']])
                        for condition in found if condition['method'] == 'kafka' for phase in (warm, seconds))
        estimate = repeats * (len(found) * (warm + seconds) + sum(extras) + drain) + (60 if experiment == 'm2' else 0)
        total += estimate
        basis = f'결과 {samples}개의 중앙값' if samples else '기본값'
        detail = f' + 적체 처리 {drain}초' if drain else ''
        print(f'{experiment}: (조건 {len(found)}개 x (부하 {warm + seconds}초 + 부대 {extra:.0f}초({basis})){detail}) '
              f'x {repeats}회 = 약 {estimate / 60:.0f}분')
        if experiment == 'm4':
            print(f'  강제 종료 조건의 부대 시간은 {overhead(experiment, True)[0]:.0f}초로 따로 계산. '
                  '묶음 조건의 적체도 한 건씩 처리하는 속도로 계산한 상한이다')
    print(f'worker 처리량 가정(건/초, consumer 수별): { {count: round(rate) for count, rate in rates.items()} }')
    print(f'합계 약 {total / 60:.0f}분')


def parser():
    root = argparse.ArgumentParser(description='ad-lab 측정 도구')
    root.add_argument('experiment', choices=('m1', 'm2', 'm3', 'm4', 'all'))
    root.add_argument('--only', help='조건 하나만 돌린다(예: kafka-500, delay-on-1000, kill-1000)')
    root.add_argument('--resume', action='store_true', help='같은 jar로 이미 잰 결과는 건너뛴다')
    root.add_argument('--reps', type=int, default=None, help='반복 횟수(기본 3, --smoke는 1)')
    root.add_argument('--smoke', action='store_true', help='가장 낮은 부하를 짧게 돌려 도구만 확인한다')
    root.add_argument('--plan', action='store_true', help='예상 시간만 계산해 출력한다')
    root.add_argument('--seed', type=int, default=SEED)
    return root


def experiments_of(name):
    """all은 M1~M3다. M4는 따로 부른다."""
    return ('m1', 'm2', 'm3') if name == 'all' else (name,)


def selected(experiment, args):
    if args.only:
        return [condition for condition in conditions(experiment) if condition['id'] == args.only]
    return smoke_conditions(experiment) if args.smoke else conditions(experiment)


def terminate(signum, frame):
    # finally가 돌아 띄운 프로세스와 컨테이너를 정리하게 한다
    raise SystemExit(128 + signum)


def raise_open_files():
    """파일 디스크립터의 한도가 낮으면 이 프로세스에서만 올린다. 자식 프로세스(k6, 앱)가 물려받는다."""
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    target = measure.nofile_target(soft, hard, OPEN_FILES)
    if target:
        resource.setrlimit(resource.RLIMIT_NOFILE, (target, hard))
    return {'limit': target or soft, 'raised_from': soft if target else None}


def pending_runs(session, experiments, repeats, args):
    """돌릴 (실험, 조건, 회차)와, 건너뛴 것 중에 실패한 결과가 있는지."""
    pending, skipped_failure = [], False
    for experiment in experiments:
        for repeat in range(1, repeats + 1):
            for condition in ordered(selected(experiment, args), repeat):
                previous = previous_result(session, experiment, condition, repeat) if args.resume else None
                if previous is None:
                    pending.append((experiment, condition, repeat))
                    continue
                skipped_failure |= not previous['passed']
                print(f'[{experiment}] {condition["id"]} {repeat}회차: 이미 있어 건너뜀'
                      f'{"" if previous["passed"] else " (실패한 결과)"}')
    return pending, skipped_failure


def main(argv=None):
    args = parser().parse_args(argv)
    experiments = experiments_of(args.experiment)
    repeats = args.reps or (1 if args.smoke else 3)
    if args.plan:
        plan(experiments, repeats)
        return 0
    if not any(selected(experiment, args) for experiment in experiments):
        raise SystemExit(f'돌릴 조건이 없습니다: {args.only}')

    signal.signal(signal.SIGTERM, terminate)
    signal.signal(signal.SIGHUP, terminate)
    LOCK_FILE.parent.mkdir(parents=True, exist_ok=True)
    with open(LOCK_FILE, 'a') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            raise SystemExit('다른 측정이 돌고 있습니다')
        session = Session(WORK / ('smoke' if args.smoke else 'results'), args.seed, args.smoke)
        if not MOCK_JAR.is_file() or not APP_JAR.is_file():
            raise SystemExit('jar가 없습니다. ./gradlew :bootJar :mock-dsp:bootJar를 먼저 실행하세요')
        # 환경이 결과의 구성에 들어가므로 먼저 읽는다. 이미지만 만들고 컨테이너는 건드리지 않는다
        session.environment = runtime_environment()
        pending, failed = pending_runs(session, experiments, repeats, args)
        # 돌릴 것이 없으면 컨테이너를 건드리지 않는다
        if pending:
            preflight()
            require_own_project()
            subprocess.Popen(['caffeinate', '-ims', '-w', str(os.getpid())])
            try:
                session.open_files = raise_open_files()
                session.prepare()
                decision_runs = [condition for experiment, condition, _ in pending if experiment == 'm2']
                for experiment, condition, repeat in pending:
                    if experiment == 'm2' and decision_runs:
                        # 첫 M2 조건 직전에 한 번 한다. 실패해도 앞에서 잰 M1 결과는 남는다
                        check_mock(session, decision_runs)
                        decision_runs = []
                    print(f'[{experiment}] {condition["id"]} {repeat}회차', flush=True)
                    failed |= not run_condition(session, experiment, condition, repeat)['passed']
            finally:
                session.processes.stop_all()
                remove_infrastructure(check=False)
        for experiment in experiments:
            if (session.output / experiment).is_dir():
                failed |= not summarize(session, experiment, repeats)
    return 1 if failed else 0


def check_mock(session, chosen):
    rate = max(condition['rate'] for condition in chosen)
    seconds = 10 if session.smoke else 20
    path = session.output / 'm2' / 'mock-check.json'
    print(f'[m2] Mock 단독 점검: 500ms 지연, {rate} RPS, {seconds}초', flush=True)
    path.parent.mkdir(parents=True, exist_ok=True)
    run = Run(session, fresh_directory(path.with_suffix('')))
    try:
        fresh_infrastructure()
        result = mock_check(run, rate, seconds)
    finally:
        session.processes.stop_all()
    path.write_text(json.dumps(result, ensure_ascii=False, indent=2))
    print(f'  {json.dumps(result, ensure_ascii=False)}')
    if not result['passed']:
        raise SystemExit(f'Mock이 {rate} RPS를 받아 내지 못했습니다. M2의 도착률을 낮춰야 합니다')


if __name__ == '__main__':
    sys.exit(main())
