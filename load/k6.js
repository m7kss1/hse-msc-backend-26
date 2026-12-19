import http from 'k6/http';
import { check } from 'k6';
import { Rate } from 'k6/metrics';
import { SharedArray } from 'k6/data';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8000';
const RATE = Number(__ENV.RATE || 50);
const DURATION = __ENV.DURATION || '2m';
const ASYNC_RATE = Number(__ENV.ASYNC_RATE || 0);
const ITEMS = __ENV.ITEMS || 'items.json';

const items = new SharedArray('items', () => JSON.parse(open(`./${ITEMS}`)));
const serverErrors = new Rate('server_errors');

const scenarios = {
  simple_predict: {
    executor: 'constant-arrival-rate',
    exec: 'simplePredict',
    rate: RATE,
    timeUnit: '1s',
    duration: DURATION,
    preAllocatedVUs: Math.max(20, RATE),
    maxVUs: Math.max(200, RATE * 4),
  },
};

if (ASYNC_RATE > 0) {
  scenarios.async_predict = {
    executor: 'constant-arrival-rate',
    exec: 'asyncPredict',
    rate: ASYNC_RATE,
    timeUnit: '1s',
    duration: DURATION,
    preAllocatedVUs: 10,
    maxVUs: 100,
  };
}

export const options = {
  discardResponseBodies: true,
  scenarios,
  thresholds: {
    'server_errors{scenario:simple_predict}': ['rate<0.005'],
    'http_req_duration{name:simple_predict}': ['p(99)<300'],
  },
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
};

function randomItem() {
  return items[Math.floor(Math.random() * items.length)];
}

export function simplePredict() {
  const response = http.get(`${BASE_URL}/simple_predict?item_id=${randomItem()}`, {
    tags: { name: 'simple_predict' },
  });
  serverErrors.add(response.status >= 500);
  check(response, { 'status 200': (r) => r.status === 200 });
}

export function asyncPredict() {
  const response = http.post(
    `${BASE_URL}/async_predict`,
    JSON.stringify({ item_id: randomItem() }),
    { headers: { 'Content-Type': 'application/json' }, tags: { name: 'async_predict' } },
  );
  check(response, { 'status 200': (r) => r.status === 200 });
}
