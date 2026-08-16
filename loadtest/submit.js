import http from 'k6/http';
import { check } from 'k6';
import { Trend } from 'k6/metrics';

const submitLatency = new Trend('submit_latency');

export const options = {
  stages: [
    { duration: '30s', target: 100 },
    { duration: '2m',  target: 100 },
    { duration: '30s', target: 0 },
  ],
  thresholds: {
    'submit_latency': ['p(95)<300', 'p(99)<800'],
    'http_req_failed': ['rate<0.01'],
  },
};

export default function () {
  const res = http.post('http://localhost:8000/jobs',
    JSON.stringify({ job_type: 'heavy', payload: { seconds_per_stage: 60 } }),
    { headers: { 'Content-Type': 'application/json' } });

  submitLatency.add(res.timings.duration);
  check(res, { 'accepted 202': (r) => r.status === 202 });
}
