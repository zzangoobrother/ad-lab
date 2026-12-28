// M1, M3의 이벤트 부하. run.py가 만든 계획 파일의 요청을 고정 도착률로 보낸다.
// 요청마다 "REQ <노출 ID> <eventId> <상태 코드> <시작 epoch ms> <응답 ms>"를 콘솔에 남긴다. 상태 0은 시간 초과나 연결 오류다.
import http from 'k6/http';
import exec from 'k6/execution';
import { SharedArray } from 'k6/data';
import { Counter, Trend } from 'k6/metrics';

const RATE = Number(__ENV.RATE);
const SECONDS = Number(__ENV.SECONDS);
const plan = new SharedArray('plan', () => JSON.parse(open(__ENV.PLAN)));

const accepted = new Trend('accepted_ms', true);
const statuses = {};
for (const status of ['202', '429', '503', '0', 'other']) {
  statuses[status] = new Counter(`status_${status}`);
}

export const options = {
  scenarios: {
    events: {
      executor: 'constant-arrival-rate',
      rate: RATE,
      timeUnit: '1s',
      duration: `${SECONDS}s`,
      preAllocatedVUs: Math.min(Math.max(100, Math.ceil(RATE / 2)), 1500),
      // 응답이 1초 안팎으로 느려져도 3000 EPS를 계속 보낼 수 있게 둔다
      maxVUs: 4000,
    },
  },
  summaryTrendStats: ['count', 'p(50)', 'p(95)', 'p(99)', 'max'],
  discardResponseBodies: true,
};

export default function () {
  const n = exec.scenario.iterationInTest;
  // 계획은 도착률x시간만큼이다. 반올림으로 한두 번 더 불리면 보내지 않는다
  if (n >= plan.length) {
    return;
  }
  const event = plan[n];
  const started = Date.now();
  const response = http.post(__ENV.URL, event.body, {
    headers: { 'Content-Type': 'application/json', 'X-Client-Token': __ENV.TOKEN },
    timeout: '10s',
  });
  console.log(`REQ ${event.impression} ${event.event} ${response.status} ${started} ${response.timings.duration}`);
  (statuses[String(response.status)] || statuses.other).add(1);
  if (response.status === 202) {
    accepted.add(response.timings.duration);
  }
}

export function handleSummary(data) {
  return { [__ENV.SUMMARY]: JSON.stringify(data) };
}
