import http from 'k6/http';
import { check, sleep } from 'k6';
import { Trend } from 'k6/metrics';

const healthLatency = new Trend('health_latency');

export const options = {
  scenarios: {
    submitters: {
      executor: 'constant-arrival-rate',
      rate: 20, timeUnit: '1s', duration: '3m',
      preAllocatedVUs: 50, maxVUs: 200,
      exec: 'submit',
    },
    readers: {
      executor: 'constant-vus',
      vus: 20, duration: '3m',
      exec: 'readHealth',
    },
  },
  thresholds: {
    'health_latency': ['p(99)<100'],
  },
};

export function submit() {
  http.post('http://localhost:8000/jobs',
    JSON.stringify({ job_type: 'heavy', payload: { seconds_per_stage: 90 } }),
    { headers: { 'Content-Type': 'application/json' } });
}

export function readHealth() {
  const res = http.get('http://localhost:8000/health');
  healthLatency.add(res.timings.duration);
  check(res, { 'health ok': (r) => r.status === 200 });
  sleep(0.5);
}
