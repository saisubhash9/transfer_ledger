import { sleep } from 'k6';
import http from 'k6/http';

export const DEFAULT_BASE_URL = 'http://ledger-api:8080';
const MAX_AMOUNT_MINOR = 100_000_000;
const BATCH_SIZE = 50;

export function mulberry32(seed) {
  let state = seed >>> 0;
  return function () {
    state = (state + 0x6d2b79f5) >>> 0;
    let value = Math.imul(state ^ (state >>> 15), state | 1);
    value ^= value + Math.imul(value ^ (value >>> 7), value | 61);
    return ((value ^ (value >>> 14)) >>> 0) / 4294967296;
  };
}

export function operationRandom(seed, index) {
  // Use an odd multiplier to give each 32-bit index a different initial state.
  return mulberry32(seed ^ Math.imul(index, 0x9e3779b1));
}

export function integerEnv(name, fallback, minimum = Number.MIN_SAFE_INTEGER) {
  const value = Number(__ENV[name] || fallback);
  if (!Number.isSafeInteger(value) || value < minimum) {
    throw new Error(`${name} must be an integer >= ${minimum}`);
  }
  return value;
}

export function accountPair(count, random) {
  const from = Math.floor(random() * count);
  let to = Math.floor(random() * (count - 1));
  if (to >= from) {
    to += 1;
  }
  return [from, to];
}

function jsonParams(headers = {}, tags = {}) {
  return {
    headers: { 'Content-Type': 'application/json', ...headers },
    timeout: '10s',
    redirects: 0,
    tags,
  };
}

function accountRequest(baseUrl, kind) {
  return {
    method: 'POST',
    url: `${baseUrl}/accounts`,
    body: JSON.stringify({ kind, currency: 'USD' }),
    params: jsonParams(),
  };
}

function requireCreated(res, description) {
  if (res.status !== 201) {
    throw new Error(`${description} returned ${res.status}: ${res.body || res.error || ''}`);
  }
}

function accountId(res, description) {
  requireCreated(res, description);
  const id = res.json('id');
  if (!id) {
    throw new Error(`${description} returned 201 without an account id`);
  }
  return id;
}

export function createAccount(baseUrl, kind) {
  const request = accountRequest(baseUrl, kind);
  return accountId(http.post(request.url, request.body, request.params), `create ${kind} account`);
}

export function transferRequest(baseUrl, key, from, to, amount, tags) {
  return {
    method: 'POST',
    url: `${baseUrl}/transfers`,
    body: JSON.stringify({
      fromAccountId: from,
      toAccountId: to,
      amountMinor: amount,
      currency: 'USD',
    }),
    params: jsonParams({ 'Idempotency-Key': key }, tags),
  };
}

export function postTransfer(baseUrl, key, from, to, amount, tags) {
  const request = transferRequest(baseUrl, key, from, to, amount, tags);
  return http.post(request.url, request.body, request.params);
}

export function fundAccounts(baseUrl, external, customers, fundingPerAccount, runId) {
  const requests = [];
  const split = fundingPerAccount > MAX_AMOUNT_MINOR;

  // Funding transfers all debit one external account, so under SERIALIZABLE most of a batch
  // conflicts and gets 503. Retry those with the same key, as a real client would.
  function sendBatch() {
    let pending = requests.slice();
    for (let attempt = 0; pending.length > 0; attempt += 1) {
      if (attempt > 0) {
        if (attempt > 12) {
          throw new Error(`${pending.length} funding transfers still failing after ${attempt} attempts`);
        }
        sleep(Math.min(0.05 * 2 ** attempt, 2));
      }
      const responses = http.batch(pending);
      const retry = [];
      responses.forEach((res, index) => {
        if (isRetryable(res)) {
          retry.push(pending[index]);
        } else {
          requireCreated(res, `funding transfer ${pending[index].params.headers['Idempotency-Key']}`);
        }
      });
      pending = retry;
    }
    requests.length = 0;
  }

  customers.forEach((customer, index) => {
    const key = `seed-${runId}-${index}`;
    let remaining = fundingPerAccount;
    for (let part = 0; remaining > 0; part += 1) {
      const amount = Math.min(remaining, MAX_AMOUNT_MINOR);
      const partKey = split ? `${key}-${part}` : key;
      requests.push(transferRequest(baseUrl, partKey, external, customer, amount));
      remaining -= amount;
      if (requests.length === BATCH_SIZE) {
        sendBatch();
      }
    }
  });
  if (requests.length > 0) {
    sendBatch();
  }
}

export function seedAccounts(baseUrl, count, fundingPerAccount, runId) {
  const external = createAccount(baseUrl, 'external');
  const customers = [];
  for (let offset = 0; offset < count; offset += BATCH_SIZE) {
    const requests = [];
    for (let i = offset; i < Math.min(offset + BATCH_SIZE, count); i += 1) {
      requests.push(accountRequest(baseUrl, 'customer'));
    }
    const responses = http.batch(requests);
    responses.forEach((res, index) => {
      customers.push(accountId(res, `create customer account ${offset + index}`));
    });
  }
  fundAccounts(baseUrl, external, customers, fundingPerAccount, runId);
  return { customers, external };
}

export function isRetryable(res) {
  return [0, 500, 502, 503, 504].includes(res.status);
}
