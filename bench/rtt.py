#!/usr/bin/env python3
"""부하 중에 앱과 무관한 TCP 왕복을 재 네트워크 멈춤을 기록한다.

python3 rtt.py <포트> <출력 파일>

200바이트를 보내고 그대로 받는 왕복을 2ms 쉬며 되풀이하다가 SIGTERM을 받으면 결과를 쓰고 끝낸다. 별도 프로세스라
도구의 다른 일이 멈춤으로 보이지 않는다.
"""
import json
import os
import pathlib
import signal
import socket
import sys
import time

import measure

HOST = '127.0.0.1'
SIZE = 200
PAUSE_SECONDS = 0.002
# 이보다 오래 걸린 왕복이 멈춤이다
STALL_MS = 50
# 받기를 기다리는 동안 이 간격으로 종료 신호를 본다
POLL_SECONDS = 0.01
CONNECT_TIMEOUT = 30


def round_trip(connection, stopped):
    """한 번의 왕복. (걸린 ms, 끝까지 받았는지). 받는 중에 stopped()가 참이 되면 거기서 끊는다."""
    started = time.monotonic()
    connection.sendall(b'x' * SIZE)
    received = 0
    while received < SIZE:
        try:
            data = connection.recv(SIZE - received)
        except TimeoutError:
            if stopped():
                return (time.monotonic() - started) * 1000, False
            continue
        if not data:
            raise ConnectionError('왕복 시험의 연결이 끊겼습니다')
        received += len(data)
    return (time.monotonic() - started) * 1000, True


def connect(port, timeout=CONNECT_TIMEOUT):
    """왕복이 한 번 성공한 연결. Docker의 포트 중계는 컨테이너 안이 준비되기 전에도 연결을 받았다가 끊는다."""
    deadline = time.monotonic() + timeout
    while True:
        connection = None
        try:
            connection = socket.create_connection((HOST, port), timeout=1)
            connection.settimeout(POLL_SECONDS)
            attempt = time.monotonic() + 1
            if round_trip(connection, lambda: time.monotonic() > attempt)[1]:
                return connection
            raise ConnectionError('첫 왕복에 응답이 없습니다')
        except OSError:
            if connection:
                connection.close()
            if time.monotonic() >= deadline:
                raise
            time.sleep(0.1)


def record(connection, stopped):
    """stopped()가 참이 될 때까지 왕복한다. 끝낼 때 진행 중이던 왕복은 이미 STALL_MS를 넘었을 때만 남긴다."""
    durations, stalls, longest = [], [], 0.0
    while not stopped():
        sent_at = time.time() * 1000
        duration, complete = round_trip(connection, stopped)
        if complete:
            durations.append(duration)
        if duration > STALL_MS:
            stalls.append([round(sent_at), round(sent_at + duration)])
        if complete or duration > STALL_MS:
            longest = max(longest, duration)
        time.sleep(PAUSE_SECONDS)
    durations.sort()
    return {'count': len(durations), 'p50_ms': measure.percentile(durations, 0.5),
            'p99_ms': measure.percentile(durations, 0.99), 'max_ms': longest, 'stalls': stalls}


def main(argv):
    port, output = int(argv[0]), pathlib.Path(argv[1])
    stopping = []
    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, lambda *_: stopping.append(True))
    with connect(port) as connection:
        # decide.py는 이 줄을 본 뒤에 부하를 시작한다
        print('ready', flush=True)
        found = record(connection, lambda: bool(stopping))
    # 쓰다 만 파일을 읽지 않게 이름을 바꿔 놓는다
    partial = output.with_name(output.name + '.partial')
    partial.write_text(json.dumps(found))
    os.replace(partial, output)


if __name__ == '__main__':
    main(sys.argv[1:])
