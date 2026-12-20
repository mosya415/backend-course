import http from 'k6/http';
import exec from 'k6/execution';
import { check } from 'k6';
import { Rate, Trend } from 'k6/metrics';

const ids = JSON.parse(open(__ENV.ITEM_IDS_FILE || './item_ids.json'));
if (!Array.isArray(ids) || ids.length === 0 || ids.some((id) => !Number.isInteger(id) || id <= 0)) {
  throw new Error('Seed load/item_ids.json using python -m scripts.seed first');
}

const rate = Number(__ENV.RATE || 50);
const base = __ENV.BASE_URL || 'http://localhost:8000';
const available = new Rate('simple_predict_available');
const onTime = new Rate('simple_predict_on_time');
const successfulLatency = new Trend('simple_predict_success_ms', true);

export const options = {
  scenarios: {
    open: {
      executor: 'constant-arrival-rate',
      rate,
      timeUnit: '1s',
      duration: __ENV.DURATION || '1m',
      preAllocatedVUs: Number(__ENV.PRE_VUS || Math.max(20, Math.ceil(rate * 0.35))),
      maxVUs: Number(__ENV.MAX_VUS || Math.max(50, Math.ceil(rate * 0.8))),
    },
  },
  thresholds: {
    simple_predict_available: ['rate>=0.995'],
    simple_predict_on_time: ['rate>=0.99'],
  },
  summaryTrendStats: ['p(50)', 'p(95)', 'p(99)', 'max'],
  discardResponseBodies: true,
};

export default function () {
  // A shuffled, nonrepeating sample (modulo the seed size) for cold benchmarks.
  const item = __ENV.CACHE_MODE === 'unique'
    ? ids[exec.scenario.iterationInTest % ids.length]
    : ids[Math.floor(Math.random() * ids.length)];
  const response = http.post(`${base}/simple_predict?item_id=${item}`, null, {
    tags: { name: '/simple_predict' },
    timeout: '5s',
  });
  available.add(response.status >= 200 && response.status < 500);
  onTime.add(response.status !== 0 && response.timings.duration <= 400);
  if (response.status === 200) {
    successfulLatency.add(response.timings.duration);
  }
  check(response, { 'prediction returns HTTP 200': (r) => r.status === 200 });
}
