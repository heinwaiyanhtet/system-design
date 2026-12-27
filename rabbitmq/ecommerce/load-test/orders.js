import http from 'k6/http';
import { check, sleep } from 'k6';
import { Rate } from 'k6/metrics';
import exec from 'k6/execution';

const base = 'http://127.0.0.1:' + (__ENV.LAB_PORT || '8080');
const batches = Number(__ENV.BATCHES || 1000);
if (!Number.isInteger(batches) || batches < 1 || batches > 5000) {
  throw new Error('BATCHES must be an integer between 1 and 5000');
}
const count = batches * 10;
const verified = new Rate('orders_verified');

export const options = {
  scenarios: {
    orders: {
      executor: 'shared-iterations',
      vus: 20,
      iterations: count,
      maxDuration: '6m',
    },
  },
  thresholds: {
    checks: ['rate==1'],
    'http_req_duration{type:order}': ['p(95)<100'],
    orders_verified: ['rate==1'],
  },
};

export function setup() {
  const stats = http.get(base + '/stats').json();
  if (stats.Connected === false) throw new Error('Wait for RabbitMQ to reconnect');
  if (stats.Paused.some(Boolean)) throw new Error('Resume all three services first');
  const prefix = 'k6-' + Date.now();
  console.log('Test ID ' + prefix);
  return { prefix, start: Date.now() + 500 };
}

export default function ({ prefix, start }) {
  // Ten orders every 60 ms = 10,000 per minute. Pace against a fixed clock
  // so request latency does not accumulate across batches.
  const i = exec.scenario.iterationInTest;
  const wait = start + Math.floor(i / 10) * 60 - Date.now();
  if (wait > 0) sleep(wait / 1000);

  const order = { id: prefix + '-' + (i + 1), sku: 'BOOK-01', quantity: 1 };
  const response = http.post(base + '/orders', JSON.stringify(order), {
    headers: { 'Content-Type': 'application/json' },
    tags: { type: 'order' },
    timeout: '6s',
  });
  check(response, { 'order accepted': (r) => r.status === 202 });
}

export function teardown({ prefix }) {
  const url = base + '/runs/' + prefix + '?count=' + count;
  const deadline = Date.now() + 10000;
  let r;
  do {
    r = http.get(url).json();
    if (r.Complete === count) break;
    sleep(0.2);
  } while (Date.now() < deadline);
  console.log('Payment, inventory, email (unique IDs): ' + r.Processed.join(', '));
  console.log('Run result ' + JSON.stringify(r));
  console.log('Inspect ' + url);
  verified.add(r.Accepted === count && r.Complete === count &&
    r.Processed.every(n => n === count) && r.Duplicates === 0 &&
    r.ElapsedMS <= batches * 60);
}
