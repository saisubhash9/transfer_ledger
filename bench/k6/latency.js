import exec from 'k6/execution';
import { Counter, Trend } from 'k6/metrics';
import {
  DEFAULT_BASE_URL,
  accountPair,
  fundAccounts,
  integerEnv,
  operationRandom,
  postTransfer,
  seedAccounts,
} from './lib.js';

const baseUrl = __ENV.BASE_URL || DEFAULT_BASE_URL;
const rate = integerEnv('RATE', 100, 1);
const warmup = integerEnv('WARMUP', 15, 1);
const duration = integerEnv('DURATION', 30, 1);
const shape = __ENV.SHAPE || 'uniform';
const hotShare = Number(__ENV.HOT_SHARE || 0.3);
const accounts = integerEnv('ACCOUNTS', 200, 2);
const seed = integerEnv('SEED', 42);
const runName = __ENV.RUN_NAME;
const label = __ENV.LABEL || '';

if (!runName) throw new Error('RUN_NAME is required');
if (shape !== 'uniform' && shape !== 'hot') throw new Error('SHAPE must be uniform or hot');
if (!Number.isFinite(hotShare) || hotShare < 0 || hotShare > 1) {
  throw new Error('HOT_SHARE must be between 0 and 1');
}

// k6 emits HTTP metrics before JavaScript can inspect the response status.
// Record the same duration in a custom trend that can carry the outcome tag.
const transferDuration = new Trend('transfer_duration', true);
const transferOutcomes = new Counter('transfer_outcomes');

const scenarioDefaults = {
  executor: 'constant-arrival-rate',
  rate,
  timeUnit: '1s',
  preAllocatedVUs: 50,
  maxVUs: 400,
};

export const options = {
  setupTimeout: '10m',
  scenarios: {
    warmup: { ...scenarioDefaults, duration: `${warmup}s`, tags: { phase: 'warmup' } },
    measure: {
      ...scenarioDefaults,
      startTime: `${warmup}s`,
      duration: `${duration}s`,
      tags: { phase: 'measure' },
    },
  },
  thresholds: {
    'http_req_duration{phase:measure}': ['max>=0'],
    'transfer_duration{phase:measure,outcome:posted}': ['max>=0'],
    'transfer_duration{phase:measure,outcome:busy}': ['max>=0'],
    'transfer_duration{phase:measure,outcome:error}': ['max>=0'],
    'transfer_outcomes{phase:measure,outcome:posted}': ['count>=0'],
    'transfer_outcomes{phase:measure,outcome:rejected}': ['count>=0'],
    'transfer_outcomes{phase:measure,outcome:busy}': ['count>=0'],
    'transfer_outcomes{phase:measure,outcome:error}': ['count>=0'],
    'http_reqs{phase:measure}': ['count>=0'],
    dropped_iterations: ['count>=0'],
  },
  summaryTrendStats: ['p(50)', 'p(95)', 'p(99)', 'max', 'avg', 'count'],
};

export function setup() {
  const { customers, external } = seedAccounts(baseUrl, accounts, 300_000_000, runName);
  if (shape === 'hot') {
    fundAccounts(baseUrl, external, [customers[0]], 2_000_000_000, `${runName}-hot`);
  }
  const t0 = Date.now();
  return {
    customers,
    measureStartMs: t0 + warmup * 1000,
    measureEndMs: t0 + (warmup + duration) * 1000,
  };
}

function pickAccounts(count, random) {
  if (shape === 'hot' && random() < hotShare) {
    const other = 1 + Math.floor(random() * (count - 1));
    return random() < 0.5 ? [0, other] : [other, 0];
  }
  return accountPair(count, random);
}

function classify(status) {
  if (status === 201) return 'posted';
  if (status === 422) return 'rejected';
  if (status === 503) return 'busy';
  return 'error';
}

export default function (data) {
  const phase = exec.scenario.name;
  const index = exec.scenario.iterationInTest;
  const random = operationRandom(seed, index * 2 + (phase === 'measure' ? 1 : 0));
  const [from, to] = pickAccounts(data.customers.length, random);
  const amount = 1 + Math.floor(random() * 1000);
  const key = `lat-${runName}-${phase}-${index}`;
  const res = postTransfer(baseUrl, key, data.customers[from], data.customers[to], amount, { phase });
  const tags = { phase, outcome: classify(res.status) };
  transferDuration.add(res.timings?.duration ?? 0, tags);
  transferOutcomes.add(1, tags);
}

function latencyStats(metrics, name) {
  const values = metrics[name]?.values ?? {};
  const rounded = (stat) => Math.round((values[stat] ?? 0) * 10) / 10;
  return { p50: rounded('p(50)'), p95: rounded('p(95)'), p99: rounded('p(99)'), max: rounded('max') };
}

export function handleSummary(data) {
  const metrics = data.metrics;
  const requests = metrics['http_reqs{phase:measure}']?.values.count ?? 0;
  const statusCounts = {};
  for (const outcome of ['posted', 'rejected', 'busy', 'error']) {
    statusCounts[outcome] = metrics[`transfer_outcomes{phase:measure,outcome:${outcome}}`]?.values.count ?? 0;
  }

  const summary = {
    run_name: runName,
    label,
    shape,
    hot_share: hotShare,
    rate,
    warmup_s: warmup,
    duration_s: duration,
    measure_start_ms: data.setup_data?.measureStartMs ?? 0,
    measure_end_ms: data.setup_data?.measureEndMs ?? 0,
    requests,
    achieved_rps: requests / duration,
    dropped_iterations: metrics.dropped_iterations?.values.count ?? 0,
    latency_ms: {
      all: latencyStats(metrics, 'http_req_duration{phase:measure}'),
      posted: latencyStats(metrics, 'transfer_duration{phase:measure,outcome:posted}'),
      busy: latencyStats(metrics, 'transfer_duration{phase:measure,outcome:busy}'),
      error: latencyStats(metrics, 'transfer_duration{phase:measure,outcome:error}'),
    },
    status_counts: statusCounts,
  };
  return { [`/bench/tmp/latency/${runName}.json`]: JSON.stringify(summary, null, 2) };
}
