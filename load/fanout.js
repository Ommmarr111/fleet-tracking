// k6 run load/fanout.js
// End-to-end latency: from the timestamp a vehicle puts on its ping until a SignalR client receives that ping.
// Sender and receivers are the same k6 process, so there is one clock and no skew.
import exec from 'k6/execution';
import { Counter, Trend } from 'k6/metrics';
import { WebSocket } from 'k6/websockets';
import { BASE, report, sendBatch, pollStats, statsScenario, SERVER_METRICS, TREND_STATS, VEHICLES, vehicleId } from './lib.js';

const VEHICLE_SUBSCRIBERS = Number(__ENV.VEHICLE_SUBSCRIBERS || 50);
const VEHICLES_EACH = Number(__ENV.VEHICLES_EACH || 20);
const FLEET_SUBSCRIBERS = Number(__ENV.FLEET_SUBSCRIBERS || 10);
const SECONDS = Number(__ENV.SECONDS || 60);
const RS = '\x1e'; // SignalR's JSON record separator

const vehicleLatency = new Trend('fanout_vehicle_latency_ms');
const fleetLatency = new Trend('fanout_fleet_latency_ms');
const received = new Counter('fanout_messages');
const subscribed = new Counter('fanout_subscribed');
const failures = new Counter('fanout_connection_failures');

const subscribers = (fn, vus) => ({
  executor: 'per-vu-iterations', exec: fn, vus, iterations: 1, maxDuration: `${SECONDS + 30}s`,
});

export const options = {
  summaryTrendStats: TREND_STATS,
  scenarios: {
    vehicle_subscribers: subscribers('watchVehicles', VEHICLE_SUBSCRIBERS),
    fleet_subscribers: subscribers('watchFleet', FLEET_SUBSCRIBERS),
    ingest: {
      executor: 'constant-arrival-rate', exec: 'ingest', rate: VEHICLES, timeUnit: '1s',
      duration: `${SECONDS}s`, preAllocatedVUs: 100, maxVUs: 500, startTime: '5s',
    },
    stats: { ...statsScenario(`${SECONDS}s`), startTime: '5s' },
  },
  thresholds: {
    fanout_vehicle_latency_ms: ['p(95)<1000'],
    fanout_fleet_latency_ms: ['p(95)<1000'],
    fanout_subscribed: [`count==${VEHICLE_SUBSCRIBERS + FLEET_SUBSCRIBERS}`],
    'http_req_duration{scenario:ingest}': ['p(95)<100'],
    'http_req_failed{scenario:ingest}': ['rate<0.001'],
    'dropped_iterations{scenario:ingest}': ['count>=0'],
  },
};

export function ingest() {
  sendBatch(exec.scenario.iterationInTest, 1);
}

export const stats = pollStats;

export function watchVehicles() {
  const first = exec.scenario.iterationInTest * VEHICLES_EACH;
  const ids = Array.from({ length: VEHICLES_EACH }, (_, i) => vehicleId(first + i));
  subscribe('SubscribeVehicles', [ids], (message, now) => {
    if (message.target === 'Position') vehicleLatency.add(now - Date.parse(message.arguments[0].recordedAt));
  });
}

export function watchFleet() {
  subscribe('SubscribeAll', [], (message, now) => {
    if (message.target !== 'Positions') return;
    // Hundreds of points per message: one random point keeps the sample unbiased and k6 cheap.
    const batch = message.arguments[0];
    fleetLatency.add(now - Date.parse(batch[Math.floor(Math.random() * batch.length)].recordedAt));
  });
}

function subscribe(method, args, onInvocation) {
  const ws = new WebSocket(`${BASE.replace('http', 'ws')}/hubs/fleet`);
  let ping, closing = false;

  ws.onopen = () => {
    ws.send(JSON.stringify({ protocol: 'json', version: 1 }) + RS);
    ws.send(JSON.stringify({ type: 1, invocationId: '1', target: method, arguments: args }) + RS);
    ping = setInterval(() => ws.send(JSON.stringify({ type: 6 }) + RS), 10000);
    setTimeout(() => { closing = true; ws.close(); }, (SECONDS + 7) * 1000);
  };
  ws.onmessage = (event) => {
    const now = Date.now(); // before parsing, so k6's own work isn't counted
    for (const record of event.data.split(RS)) {
      if (!record) continue;
      const message = JSON.parse(record);
      if (message.type === 1) {
        received.add(1);
        onInvocation(message, now);
      } else if (message.type === 3 && !message.error) {
        subscribed.add(1);
      }
    }
  };
  ws.onerror = () => failures.add(1);
  ws.onclose = () => {
    clearInterval(ping);
    if (!closing) failures.add(1);
  };
}

export function handleSummary(data) {
  return report(data, __ENV.NAME || 'fanout', [
    'fanout_vehicle_latency_ms', 'fanout_fleet_latency_ms', 'fanout_messages', 'fanout_subscribed',
    'fanout_connection_failures', 'http_req_duration{scenario:ingest}', 'http_req_failed{scenario:ingest}',
    'dropped_iterations{scenario:ingest}', ...SERVER_METRICS,
  ]);
}
