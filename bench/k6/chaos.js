import { sleep } from 'k6';
import exec from 'k6/execution';
import http from 'k6/http';
import { Counter } from 'k6/metrics';
import {
  DEFAULT_BASE_URL,
  accountPair,
  integerEnv,
  isRetryable,
  operationRandom,
  postTransfer,
  seedAccounts,
  transferRequest,
} from './lib.js';

const baseUrl = __ENV.BASE_URL || DEFAULT_BASE_URL;
const transfers = integerEnv('TRANSFERS', 10000, 1);
const rate = integerEnv('RATE', 100, 1);
const accounts = integerEnv('ACCOUNTS', 1000, 2);
const seed = integerEnv('SEED', 42);
// Low enough that some accounts run dry, so the run also proves rejections (422) under load.
const funding = integerEnv('FUNDING', 150000, 1);
const maxAttempts = 8;

const opsPosted = new Counter('ops_posted');
const opsRejected = new Counter('ops_rejected');
const opsUnknown = new Counter('ops_unknown');
const opsCompleted = new Counter('ops_completed');
const reuseConflicts = new Counter('reuse_conflicts');
const clientRetries = new Counter('client_retries');

export const options = {
  setupTimeout: '10m',
  scenarios: {
    chaos: {
      executor: 'constant-arrival-rate',
      rate,
      timeUnit: '1s',
      duration: `${Math.ceil(transfers / rate)}s`,
      // Clients wait out outages (retries with backoff), so many ops are in flight at once.
      // Allocate up front: k6 drops iterations when it has to create VUs mid-run.
      preAllocatedVUs: 600,
      maxVUs: 2000,
      // An op can run two full retry sequences, each with eight 10s timeouts.
      gracefulStop: '4m',
    },
  },
};

export function setup() {
  // Resolve the timestamp once so all VUs use the same run ID.
  const runId = __ENV.RUN_ID || String(Date.now());
  return { ...seedAccounts(baseUrl, accounts, funding, runId), runId };
}

function chooseKind(random) {
  const draw = random();
  if (draw < 0.74) return 'single';
  if (draw < 0.91) return 'resend';
  if (draw < 0.99) return 'concurrent';
  return 'reuse';
}

function recordResponse(op, res) {
  op.requests += 1;
  op.statuses[res.status] = (op.statuses[res.status] || 0) + 1;
  if (res.headers?.['Idempotent-Replayed'] === 'true') {
    op.replayed += 1;
  }
  if (res.status === 201 || res.status === 422) {
    try {
      const id = res.json('id');
      if (id) op.transfer_id = id;
    } catch {
      // Keep the status and log the op even when the API returns malformed JSON.
    }
  }
}

function send(op, amount, copies) {
  let pending = copies;
  let lastResponse;
  let lastFinal;

  for (let attempt = 0; attempt < maxAttempts && pending > 0; attempt += 1) {
    if (attempt > 0) {
      sleep(Math.min(0.25 * 2 ** (attempt - 1), 4));
      clientRetries.add(pending);
    }

    // Retry only copies that still need an answer. When both do, keep them concurrent.
    let responses;
    if (pending === 2) {
      const request = transferRequest(baseUrl, op.key, op.from, op.to, amount);
      responses = http.batch([request, request]);
    } else {
      responses = [postTransfer(baseUrl, op.key, op.from, op.to, amount)];
    }
    for (const res of responses) {
      recordResponse(op, res);
      lastResponse = res;
      if (!isRetryable(res)) {
        pending -= 1;
        lastFinal = res;
      }
    }
  }
  return lastFinal || lastResponse;
}

export default function (data) {
  const i = exec.scenario.iterationInTest;
  if (i >= transfers) return;

  const random = operationRandom(seed, i);
  const [fromIndex, toIndex] = accountPair(data.customers.length, random);
  const amount = 1 + Math.floor(random() * 50_000);
  const op = {
    i,
    key: `op-${data.runId}-${i}`,
    kind: chooseKind(random),
    from: data.customers[fromIndex],
    to: data.customers[toIndex],
    amount,
    outcome: 'unknown',
    transfer_id: null,
    reuse_status: null,
    requests: 0,
    replayed: 0,
    statuses: {},
  };

  const first = send(op, amount, op.kind === 'concurrent' ? 2 : 1);
  if (!isRetryable(first)) op.outcome = first.status;
  if (op.kind === 'resend') {
    const second = send(op, amount, 1);
    if (!isRetryable(second)) op.outcome = second.status;
  } else if (op.kind === 'reuse') {
    op.reuse_status = send(op, amount + 1, 1).status;
    if (op.reuse_status === 409) reuseConflicts.add(1);
  }

  // Unexpected final statuses stay in the log so the reconciler can fail the op.
  if (op.outcome === 201) opsPosted.add(1);
  if (op.outcome === 422) opsRejected.add(1);
  if (op.outcome === 'unknown') opsUnknown.add(1);
  opsCompleted.add(1);
  console.log('OP ' + JSON.stringify(op));
}

export function handleSummary(data) {
  const metrics = data.metrics;
  const ops = metrics.ops_completed?.values.count ?? 0;
  const requests = metrics.http_reqs?.values.count ?? 0;
  const p95 = metrics.http_req_duration?.values['p(95)'] ?? 0;
  return {
    '/bench/tmp/chaos/k6-summary.json': JSON.stringify(data),
    stdout: `ops=${ops} requests=${requests} http_req_duration p95=${p95.toFixed(1)}ms\n`,
  };
}
