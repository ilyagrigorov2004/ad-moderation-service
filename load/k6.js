import { check } from 'k6';
import http from 'k6/http';
import { SharedArray } from 'k6/data';
import { Rate } from 'k6/metrics';

const itemIds = new SharedArray('seeded ad IDs', () => JSON.parse(open('./items.json')));
const baseUrl = __ENV.BASE_URL || 'http://localhost:8000';
const rate = Number(__ENV.RATE || 50);
const preAllocatedVUs = Number(__ENV.PREALLOCATED_VUS || Math.ceil(rate * 0.5) + 10);
const available = new Rate('simple_predict_available');
const fast = new Rate('simple_predict_fast');

export const options = {
  scenarios: {
    simple_predict: {
      executor: 'constant-arrival-rate',
      rate,
      timeUnit: '1s',
      duration: __ENV.DURATION || '60s',
      preAllocatedVUs,
      maxVUs: Number(__ENV.MAX_VUS || preAllocatedVUs * 2),
    },
  },
  summaryTrendStats: ['avg', 'min', 'med', 'p(95)', 'p(99)', 'max'],
  thresholds: {
    simple_predict_available: ['rate>=0.995'],
    simple_predict_fast: ['rate>=0.99'],
    dropped_iterations: ['count==0'],
    checks: ['rate>=0.995'],
  },
};

export default function () {
  const itemId = itemIds[Math.floor(Math.random() * itemIds.length)];
  const response = http.post(`${baseUrl}/simple_predict?item_id=${itemId}`, null, {
    tags: { name: '/simple_predict' },
    timeout: '5s',
  });
  check(response, { 'вернулся результат модерации': (r) => r.status === 200 });
  available.add(response.status > 0 && response.status < 500);
  fast.add(response.status > 0 && response.timings.duration <= 350);
}
