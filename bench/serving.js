// M2의 결정 부하. MODE=mock이면 결정 API 없이 Mock DSP만 직접 부른다(Mock 단독 점검).
// 요청마다 "DEC <시작 epoch ms> <응답 ms> <상태> <outcome> <reason> <번호> <직접 광고 0|1>"을 콘솔에 남긴다.
// 구간은 run.py가 나눈다. 번호와 직접 광고 여부는 decide.py가 쓴다.
import http from 'k6/http';
import exec from 'k6/execution';
import { Counter } from 'k6/metrics';

const MODE = __ENV.MODE || 'decision';
const RATE = Number(__ENV.RATE);
const SECONDS = Number(__ENV.SECONDS);
const REASONS = ['none', 'INSUFFICIENT_ELIGIBLE_ADS', 'NO_ELIGIBLE_AD', 'PLACEMENT_CHANGED', 'DSP_NO_BID',
  'DSP_TIMEOUT', 'DSP_ERROR', 'DSP_INVALID', 'DSP_REJECTED'];
const KEYS = ['HTTP_503', 'HTTP_0', 'HTTP_other', 'PARSE', 'MOCK_ok', 'MOCK_failed', 'FILLED_none'];
for (const outcome of ['PARTIAL', 'NO_FILL']) {
  for (const reason of REASONS) {
    KEYS.push(`${outcome}_${reason}`);
  }
}

const counters = {};
for (const key of KEYS) {
  counters[key] = new Counter(`n_${key}`);
}

export const options = {
  scenarios: {
    load: {
      executor: 'constant-arrival-rate',
      rate: RATE,
      timeUnit: '1s',
      duration: `${SECONDS}s`,
      // 500ms 지연에서는 도착률의 절반만큼 동시에 진행 중이다. 도중에 VU를 만들다 반복을 버리지 않게 두 배를 둔다
      preAllocatedVUs: Math.min(Math.max(100, RATE), 1500),
      maxVUs: 2000,
    },
  },
  summaryTrendStats: ['count', 'p(50)', 'p(95)', 'p(99)', 'max'],
};

function send(n) {
  if (MODE === 'mock') {
    return http.post(`${__ENV.URL}/mock-dsp/v1/bid`, JSON.stringify({
      id: `check-${n}`,
      imp: [{ id: '1', video: { mimes: ['video/mp4'], minduration: 1, maxduration: 30 },
        bidfloor: 0, bidfloorcur: 'KRW' }],
      tmax: 80,
      cur: ['KRW'],
    }), { headers: { 'Content-Type': 'application/json' }, timeout: '5s' });
  }
  return http.post(`${__ENV.URL}/v1/ad-decisions`, JSON.stringify({
    playbackSessionId: `${__ENV.RUN}-${n}`,
    breakId: 'break-1',
    placementId: 'bench-m2',
    deviceType: 'CTV',
    contentType: 'LIVE',
    viewerKey: 'synthetic-viewer',
    requestedAds: 2,
    breakDurationSec: 60,
  }), { headers: { 'Content-Type': 'application/json', 'X-Client-Token': __ENV.TOKEN }, timeout: '5s' });
}

// [세는 키, outcome, reason, 직접 광고 포함 여부]
function classify(response) {
  if (MODE === 'mock') {
    return [response.status === 200 ? 'MOCK_ok' : 'MOCK_failed', '-', 'none', 0];
  }
  if (response.status !== 200) {
    const key = response.status === 503 ? 'HTTP_503' : response.status === 0 ? 'HTTP_0' : 'HTTP_other';
    return [key, '-', 'none', 0];
  }
  try {
    const body = response.json();
    const reason = body.reason || 'none';
    const key = `${body.outcome}_${reason}`;
    const direct = (body.ads || []).some((ad) => ad.source === 'DIRECT') ? 1 : 0;
    return [KEYS.includes(key) ? key : 'PARSE', KEYS.includes(key) ? body.outcome : 'PARSE', reason, direct];
  } catch (e) {
    return ['PARSE', 'PARSE', 'none', 0];
  }
}

export default function () {
  const started = Date.now();
  const number = exec.scenario.iterationInTest;
  const response = send(number);
  const [key, outcome, reason, direct] = classify(response);
  counters[key].add(1);
  if (MODE !== 'mock') {
    console.log(`DEC ${started} ${response.timings.duration} ${response.status} ${outcome} ${reason} ${number} ${direct}`);
  }
}

export function handleSummary(data) {
  return { [__ENV.SUMMARY]: JSON.stringify(data) };
}
