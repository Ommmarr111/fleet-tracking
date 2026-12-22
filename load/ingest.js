// k6 run load/ingest.js                       500 vehicles, one ping per second each, one HTTP request per ping, 2 min
// k6 run -e PROFILE=burst load/ingest.js      10-point batches: 500 req/s, burst to BURST_RATE, back to 500
// Run from the repository root; results go to load/results.
import exec from 'k6/execution';
import { report, sendBatch, pollStats, statsScenario, SERVER_METRICS, TREND_STATS, VEHICLES } from './lib.js';

const PROFILE = __ENV.PROFILE || 'sustained';
const DURATION = __ENV.DURATION || '2m';
const BURST_RATE = Number(__ENV.BURST_RATE || 2000);
const POINTS = PROFILE === 'burst' ? 10 : 1;

const main = PROFILE === 'burst'
  ? {
    executor: 'ramping-arrival-rate', startRate: 500, timeUnit: '1s', preAllocatedVUs: 200, maxVUs: 1000,
    stages: [
      { target: 500, duration: '15s' },
      { target: BURST_RATE, duration: '5s' },
      { target: BURST_RATE, duration: '30s' },
      { target: 500, duration: '5s' },
      { target: 500, duration: '20s' },
    ],
  }
  : {
    executor: 'constant-arrival-rate', rate: VEHICLES, timeUnit: '1s', duration: DURATION,
    preAllocatedVUs: 100, maxVUs: 500,
  };

export const options = {
  summaryTrendStats: TREND_STATS,
  scenarios: {
    // JIT and connection setup, kept out of the reported numbers by the scenario tag.
    warmup: { executor: 'constant-arrival-rate', exec: 'ingest', rate: 200, timeUnit: '1s', duration: '10s', preAllocatedVUs: 50 },
    main: { ...main, exec: 'ingest', startTime: '10s' },
    stats: { ...statsScenario(PROFILE === 'burst' ? '75s' : DURATION), startTime: '10s' },
  },
  // Thresholds also make k6 report these per scenario.
  thresholds: {
    'http_req_duration{scenario:main}': PROFILE === 'burst' ? ['p(95)<1000'] : ['p(95)<50', 'p(99)<200'],
    'http_req_failed{scenario:main}': [PROFILE === 'burst' ? 'rate<0.05' : 'rate<0.001'],
    'http_reqs{scenario:main}': ['count>0'],
    'dropped_iterations{scenario:main}': ['count>=0'],
    'server_points_lost': ['value==0'],
  },
};

export function ingest() {
  sendBatch(exec.scenario.iterationInTest * POINTS, POINTS);
}

export const stats = pollStats;

export function handleSummary(data) {
  return report(data, __ENV.NAME || `ingest-${PROFILE}`, [
    'http_reqs{scenario:main}', 'http_req_duration{scenario:main}', 'http_req_failed{scenario:main}',
    'ingest_shed_503', 'dropped_iterations{scenario:main}', 'points_accepted', ...SERVER_METRICS,
  ]);
}
