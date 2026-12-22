import http from 'k6/http';
import { Counter, Gauge, Rate, Trend } from 'k6/metrics';

export const BASE = __ENV.BASE_URL || 'http://localhost:5180';
export const VEHICLES = Number(__ENV.VEHICLES || 500);
export const TREND_STATS = ['avg', 'med', 'p(95)', 'p(99)', 'max'];

const FIRST_ID = 100000; // out of the simulator's way
const shed = new Rate('ingest_shed_503');
const points = new Counter('points_accepted');

export const vehicleId = (n) => FIRST_ID + (n % VEHICLES);

function position(id, now) {
  // Each vehicle circles its own center, about 1 km across and once every 10 minutes.
  const angle = ((now / 600000 + id / VEHICLES) % 1) * 2 * Math.PI;
  const lat = 52.4 + ((id * 7919) % 1000) / 4000 + 0.005 * Math.sin(angle);
  const lon = 13.2 + ((id * 104729) % 1000) / 2500 + 0.008 * Math.cos(angle);
  return { lat, lon };
}

/** One request with `count` points from consecutive vehicles, stamped with the current time. */
export function sendBatch(firstVehicle, count) {
  const now = Date.now();
  const ts = new Date(now).toISOString();
  const batch = { batchId: crypto.randomUUID(), points: [] };
  for (let i = 0; i < count; i++) {
    const id = vehicleId(firstVehicle + i);
    batch.points.push({ vehicleId: id, ts, ...position(id, now), speedKmh: 40, heading: 90 });
  }

  const res = http.post(`${BASE}/api/v1/ingest/batches`, JSON.stringify(batch), {
    headers: { 'Content-Type': 'application/json' },
    responseCallback: http.expectedStatuses(202), // anything else counts as an error, 503 included
  });
  shed.add(res.status === 503);
  if (res.status === 202) points.add(count);
}

// Server-side view of the same run, polled once a second.
const server = {
  persistQueue: new Trend('server_persist_queue_batches'),
  flushP95: new Trend('server_flush_p95_ms'),
  flushMax: new Trend('server_flush_max_ms'),
  claimP95: new Trend('server_flush_claim_p95_ms'),
  copyP95: new Trend('server_flush_copy_p95_ms'),
  copyMax: new Trend('server_flush_copy_max_ms'),
  commitP95: new Trend('server_flush_commit_p95_ms'),
  commitMax: new Trend('server_flush_commit_max_ms'),
  broadcastP95: new Trend('server_broadcast_lag_p95_ms'),
  lost: new Gauge('server_points_lost'),
  dropped: new Gauge('server_live_points_dropped'),
  circuitClosed: new Rate('server_redis_circuit_closed'),
};

export function pollStats() {
  const s = http.get(`${BASE}/api/v1/stats`).json();
  server.persistQueue.add(s.persistQueueDepth);
  server.flushP95.add(s.flushMs.p95);
  server.flushMax.add(s.flushMs.max);
  server.claimP95.add(s.flushClaimMs.p95);
  server.copyP95.add(s.flushCopyMs.p95);
  server.copyMax.add(s.flushCopyMs.max);
  server.commitP95.add(s.flushCommitMs.p95);
  server.commitMax.add(s.flushCommitMs.max);
  server.broadcastP95.add(s.broadcastLagMs.p95);
  server.lost.add(s.pointsLost);
  server.dropped.add(s.livePointsDropped);
  server.circuitClosed.add(s.redisCircuit === 'closed');
}

export const statsScenario = (duration) => ({
  executor: 'constant-arrival-rate', exec: 'stats', rate: 1, timeUnit: '1s', duration, preAllocatedVUs: 2,
});

/** Prints the metrics that matter and saves everything k6 measured. `name` is the results file. */
export function report(data, name, metrics) {
  const lines = [`\n${name}`];
  for (const metric of metrics) {
    const m = data.metrics[metric];
    if (!m) continue;
    const values = Object.entries(m.values)
      .filter(([, v]) => typeof v === 'number')
      .map(([k, v]) => `${k}=${Number.isInteger(v) ? v : v.toFixed(k === 'rate' ? 4 : 2)}`);
    lines.push(`  ${metric.padEnd(48)} ${values.join('  ')}`);
  }
  return {
    stdout: lines.join('\n') + '\n',
    [`load/results/${name}.json`]: JSON.stringify(data, null, 2),
  };
}

export const SERVER_METRICS = [
  'server_persist_queue_batches', 'server_flush_p95_ms', 'server_flush_max_ms', 'server_flush_claim_p95_ms',
  'server_flush_copy_p95_ms', 'server_flush_copy_max_ms', 'server_flush_commit_p95_ms',
  'server_flush_commit_max_ms', 'server_broadcast_lag_p95_ms', 'server_points_lost',
  'server_live_points_dropped', 'server_redis_circuit_closed',
];
