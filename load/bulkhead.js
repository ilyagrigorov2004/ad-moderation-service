import exec from 'k6/execution';
import http from 'k6/http';
import { SharedArray } from 'k6/data';
import { Rate, Trend } from 'k6/metrics';

const itemIds = new SharedArray('unique ads', () => JSON.parse(open('./items-bulkhead.json')));
const baseUrl = __ENV.BASE_URL || 'http://localhost:8000';
const endpoint = __ENV.ENDPOINT || '/simple_predict';
const rate = Number(__ENV.RATE || 650);
const duration = Number(__ENV.BURST_SECONDS || 25);
const probeRate = 5;
const probeSeconds = 12;
const successDuration = new Trend('overload_success_duration', true);
const overloadErrors = new Rate('overload_errors');
const rejected = new Rate('overload_model_rejected');

if (itemIds.length <= rate * duration + probeRate * probeSeconds) {
  throw new Error('Seed more ads for the selected rate and duration.');
}
if (endpoint !== '/simple_predict' && endpoint !== '/predict') {
  throw new Error('ENDPOINT must be /simple_predict or /predict.');
}

export const options = {
  scenarios: {
    overload: {
      executor: 'constant-arrival-rate',
      rate,
      timeUnit: '1s',
      duration: `${duration}s`,
      preAllocatedVUs: Number(__ENV.PREALLOCATED_VUS || 300),
      maxVUs: Number(__ENV.MAX_VUS || 600),
    },
    recovery: {
      executor: 'constant-arrival-rate',
      exec: 'probe',
      startTime: `${duration}s`,
      rate: probeRate,
      timeUnit: '1s',
      duration: `${probeSeconds}s`,
      preAllocatedVUs: 20,
    },
  },
  summaryTrendStats: ['p(50)', 'p(95)', 'p(99)'],
};

function predict(itemId) {
  const params = {
    tags: { name: endpoint },
    timeout: '5s',
  };
  if (endpoint === '/predict') {
    const body = JSON.stringify({
      item_id: itemId,
      seller_id: 1,
      is_verified_seller: true,
      name: 'Benchmark ad',
      description: 'Bulkhead benchmark',
      category: 1,
      images_qty: 1,
    });
    params.headers = { 'Content-Type': 'application/json' };
    return http.post(`${baseUrl}${endpoint}`, body, params);
  }
  return http.post(`${baseUrl}${endpoint}?item_id=${itemId}`, null, params);
}

export default function () {
  const response = predict(itemIds[exec.scenario.iterationInTest]);
  overloadErrors.add(response.status !== 200);
  rejected.add(response.status === 503 && response.headers['Retry-After'] !== undefined);
  if (response.status === 200) {
    successDuration.add(response.timings.duration);
  }
}

export function probe() {
  const index = itemIds.length - 1 - exec.scenario.iterationInTest;
  const started = Date.now() - exec.scenario.startTime;
  const response = predict(itemIds[index]);
  console.log(JSON.stringify({
    type: 'recovery_probe',
    started_ms: started,
    elapsed_ms: Date.now() - exec.scenario.startTime,
    status: response.status,
    duration_ms: response.timings.duration,
  }));
}
