import assert from 'node:assert/strict';
import { createReadStream } from 'node:fs';
import { createInterface } from 'node:readline';
import { percentiles } from './client.mjs';

const workerBatchLimit = 8;
const nsPerMs = 1_000_000;
const durationUnitNs = { h: 3600e9, m: 60e9, s: 1e9, ms: nsPerMs, 'µs': 1000, 'μs': 1000, ns: 1 };

const sampleQuery = `WITH task_counts AS (
  SELECT count(*) AS tasks, count(*) FILTER (WHERE status = 'RUNNING') AS running,
    count(*) FILTER (WHERE status = 'QUEUED') AS queued,
    count(*) FILTER (WHERE status = 'COMPLETED') AS completed,
    count(*) FILTER (WHERE status = 'CANCELED') AS canceled,
    count(*) FILTER (WHERE duration_seconds IS NOT NULL) AS timed,
    count(*) FILTER (WHERE duration_seconds IS NOT NULL AND status = 'COMPLETED'
      AND finished_at IS DISTINCT FROM deadline_at) AS bad_timers
  FROM tasks WHERE cluster_id = 'local' AND tenant_id = 'local'
), operation_counts AS (
  SELECT count(*) AS operations, count(*) FILTER (WHERE state = 'PENDING') AS pending,
    count(*) FILTER (WHERE state = 'REJECTED') AS rejected,
    min(created_at) FILTER (WHERE state = 'PENDING') AS oldest
  FROM operations WHERE cluster_id = 'local' AND tenant_id = 'local'
), connections AS (
  SELECT count(*) AS total, count(*) FILTER (WHERE wait_event_type = 'Lock') AS blocked,
    count(*) FILTER (WHERE state LIKE 'idle in transaction%') AS idle_tx
  FROM pg_stat_activity WHERE datname = current_database() AND backend_type = 'client backend' AND pid <> pg_backend_pid()
)
SELECT json_build_object('generation', generation, 'revision', revision::text, 'policy', policy,
  'observedAtMicros', (extract(epoch FROM clock_timestamp()) * 1000000)::bigint::text,
  'tasks', t.tasks, 'active', t.running + t.queued, 'running', t.running, 'queued', t.queued,
  'completed', t.completed, 'canceled', t.canceled, 'timed', t.timed, 'badTimers', t.bad_timers,
  'operations', o.operations, 'pending', o.pending, 'rejected', o.rejected, 'oldestPendingAt', o.oldest,
  'connections', c.total, 'blockedConnections', c.blocked, 'idleTransactions', c.idle_tx,
  'deadlocks', (SELECT deadlocks FROM pg_stat_database WHERE datname = current_database()),
  'databaseBytes', pg_database_size(current_database()),
  'allocations', (SELECT count(*) FROM allocations WHERE cluster_id = 'local'),
  'brokenAllocations', (SELECT count(*) FROM (
    SELECT t.id FROM tasks t LEFT JOIN allocations a ON (a.cluster_id, a.task_id) = (t.cluster_id, t.id)
      WHERE t.cluster_id = 'local' GROUP BY t.cluster_id, t.id
      HAVING count(a.slot) <> CASE WHEN t.status = 'RUNNING' THEN t.gpus ELSE 0 END
        OR bool_or(a.node IS DISTINCT FROM t.node) FILTER (WHERE a.slot IS NOT NULL)
  ) bad),
  'brokenSubmits', (SELECT count(*) FROM (
    SELECT o.id FROM operations o LEFT JOIN tasks t
      ON (t.cluster_id, t.tenant_id, t.submit_operation_id) = (o.cluster_id, o.tenant_id, o.id)
      WHERE o.cluster_id = 'local' AND o.kind = 'submit'
      GROUP BY o.cluster_id, o.tenant_id, o.id
      HAVING count(t.id) <> CASE WHEN o.state = 'APPLIED' THEN 1 ELSE 0 END
  ) bad))
FROM cluster CROSS JOIN task_counts t CROSS JOIN operation_counts o CROSS JOIN connections c WHERE id = 'local'`;

// The finalized tuple's xmin identifies the transaction that made its receipt visible.
const operationsQuery = `SELECT json_build_object('id', id, 'key', key, 'kind', kind, 'state', state, 'seq', seq::text,
  'status', result -> 'statusCode', 'taskId', result #>> '{body,task,id}', 'taskStatus', result #>> '{body,task,status}',
  'revision', result #>> '{body,revision}', 'createdAt', created_at, 'resolvedAt', resolved_at,
  'createdAtMicros', (extract(epoch FROM created_at) * 1000000)::bigint::text,
  'resolutionMs', (extract(epoch FROM resolved_at - created_at) * 1000)::double precision,
  'resolutionTx', xmin::text, 'sqlBatchId', first_value(id) OVER resolution_batch,
  'sqlBatchSize', count(*) OVER resolution_batch, 'sqlBatchIndex', row_number() OVER resolution_batch)
FROM operations WHERE cluster_id = 'local' AND tenant_id = 'local'
WINDOW resolution_batch AS (PARTITION BY xmin::text ORDER BY seq ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
ORDER BY seq`;

export async function readDatabase(stack, cleanup = false) {
  return JSON.parse(await stack.sql(sampleQuery, cleanup));
}

export class Evidence {
  constructor(stack, client, record) {
    this.stack = stack;
    this.client = client;
    this.record = record;
    this.samples = [];
    this.receipts = new Map();
    this.pausedBatches = [];
    this.offset = 0;
  }

  expectPausedBatch(operationIds, observedAtMicros) {
    this.pausedBatches.push({ operationIds, observedAtMicros });
  }

  async sample(check = true) {
    const [database, containers] = await Promise.all([readDatabase(this.stack), this.stack.resources()]);
    const row = this.record('samples', { database, containers });
    this.samples.push(row);
    if (check) {
      assert.equal(database.generation, this.client.generation);
      assert.equal(database.deadlocks, 0);
      assert.equal(database.brokenAllocations, 0);
      assert.equal(database.brokenSubmits, 0);
      assert.equal(database.badTimers, 0);
      assert(database.allocations <= 6);
      for (const [name, resource] of Object.entries(containers)) {
        assert.equal(resource.status, 'running', `${name} is not running`);
        assert(!resource.health || resource.health === 'healthy', `${name} is ${resource.health}`);
        assert.equal(resource.oomKilled, false, `${name} was OOM-killed`);
        assert.equal(resource.restartCount, 0, `${name} restarted`);
        assert.equal(resource.startedAt, this.samples[0].containers[name].startedAt, `${name} was stopped and started`);
      }
    }
    return database;
  }

  async auditDatabase(database) {
    assert.equal(database.pending, 0, 'cannot reconcile an undrained dataset');
    assert.equal(database.rejected, 0);
    const raw = await this.stack.sql(operationsQuery);
    const rows = raw ? raw.split('\n').map(line => JSON.parse(line)) : [];
    assert.equal(rows.length, database.operations);
    const outstanding = this.client.operations.length - this.offset;
    assert.equal(rows.length, outstanding, 'HTTP writes and PostgreSQL receipts differ');
    const byKey = new Map(rows.map(row => [row.key, row]));
    assert.equal(byKey.size, rows.length);
    for (let i = this.offset; i < this.client.operations.length; i++) {
      const http = this.client.operations[i];
      const receipt = byKey.get(http.key);
      assert(receipt, `missing SQL receipt for ${http.key}`);
      if (http.operationId) assert.equal(http.operationId, receipt.id);
      for (const field of ['kind', 'status', 'taskId', 'taskStatus', 'revision']) {
        assert.equal(receipt[field], http[field], `receipt ${receipt.id} ${field} differs between SQL and HTTP`);
      }
      assert.equal(receipt.state, 'APPLIED');
      assert(Number.isFinite(receipt.resolutionMs) && receipt.resolutionMs >= 0, `bad SQL resolution timing for ${receipt.id}`);
      assert(!this.receipts.has(receipt.id), `duplicate SQL operation ${receipt.id}`);
      const row = this.record('receipts', { ...receipt, generation: database.generation, policy: database.policy,
        requestId: http.requestId, writePhase: http.phase });
      this.receipts.set(receipt.id, row);
      http.operationId = receipt.id;
      http.sqlMs = receipt.resolutionMs;
    }
    this.offset = this.client.operations.length;
  }

  async auditLogs(path, expectedExpirations) {
    const apiWrites = new Map();
    const commits = new Map();
    const errors = [];
    const warnings = [];
    let expired = 0;
    const lines = createInterface({ input: createReadStream(path), crlfDelay: Infinity });
    for await (const line of lines) {
      if (/(?:^|\s)(?:ERROR|FATAL|PANIC)(?:\s|:|$)|\bpanic:/.test(line)) errors.push(line);
      if (/worker (?:scan will retry|notification listener disconnected)/.test(line)) warnings.push(line);
      const apiWrite = line.includes('api request') && line.includes('method=POST');
      const commit = line.includes('worker cycle committed');
      if (!apiWrite && !commit) continue;
      const fields = Object.fromEntries(Array.from(line.matchAll(/\b(\w+)=("(?:[^"\\]|\\.)*"|[^\s]+)/g),
        ([, key, value]) => [key, value === '""' ? '' : value]));
      if (apiWrite) {
        assert(fields.requestId && !apiWrites.has(fields.requestId), 'duplicate or missing API log request ID');
        apiWrites.set(fields.requestId, fields);
      } else {
        assert.equal(fields.cluster, 'local');
        // Expirations are per decision, including commandless commits, unlike shared batch timings.
        expired += unsigned(fields.expired, 'expired');
        if (fields.operation) {
          assert(!commits.has(fields.operation), `duplicate Worker commit ${fields.operation}`);
          const worker = line.slice(0, line.indexOf('|')).trim().match(/(?:^|-)worker-(\d+)$/)?.[1];
          assert(worker, `missing Worker instance in commit ${fields.operation}`);
          commits.set(fields.operation, { ...fields, worker: `worker-${worker}` });
        }
      }
    }
    const { operations } = this.client;
    assert.equal(this.receipts.size, operations.length);
    assert.equal(apiWrites.size, operations.length, 'unpaired API POST logs');
    assert.equal(commits.size, operations.length, 'unpaired Worker commit logs');
    const batches = new Map();
    for (const operation of operations) {
      const { operationId } = operation;
      const receipt = this.receipts.get(operationId);
      const api = apiWrites.get(operation.requestId);
      const worker = commits.get(operationId);
      assert(receipt && api && worker, `missing SQL/API/Worker evidence for ${operationId}`);
      assert.equal(api.operationId, operationId);
      assert.equal(Number(api.status), operation.initialStatus);
      assert.equal(api.action, operation.kind);
      assert.equal(worker.action, operation.kind);
      assert.equal(worker.task, operation.taskId);
      assert.equal(worker.policy, receipt.policy);
      assert.equal(worker.revision, operation.revision);
      assert.equal(Number(worker.result), operation.status);

      const { batchId } = worker;
      const batchSize = unsigned(worker.batchSize, `${operationId} batchSize`);
      const batchIndex = unsigned(worker.batchIndex, `${operationId} batchIndex`);
      const transaction = `${operationId} PostgreSQL transaction ${receipt.resolutionTx}`;
      assert(batchSize >= 1 && batchSize <= workerBatchLimit, `${operationId} invalid batch size ${batchSize}`);
      assert.equal(batchId, receipt.sqlBatchId, `${transaction} first operation`);
      assert.equal(batchSize, receipt.sqlBatchSize, `${transaction} batch size`);
      assert.equal(batchIndex, receipt.sqlBatchIndex, `${transaction} batch order`);

      const queueWaitNs = durationNs(worker.queueWait);
      const commandWaitNs = durationNs(worker.commandWait);
      const lockNs = durationNs(worker.lockWait);
      const cycleNs = durationNs(worker.cycleTime);
      assert.equal(commandWaitNs, Math.round(receipt.resolutionMs * nsPerMs), `${operationId} commandWait differs from SQL`);
      assert(queueWaitNs <= commandWaitNs, `${operationId} batch was claimed after command resolution`);
      assert(lockNs <= cycleNs, `${batchId} lockWait exceeds cycleTime`);
      // Wait durations share the SQL clock. Reconstruct the claim instant without
      // truncating PostgreSQL timestamps to the millisecond precision of Date.
      const claimedAtNs = BigInt(receipt.createdAtMicros) * 1000n + BigInt(queueWaitNs);
      const batch = batches.get(batchId);
      if (batch) {
        assert.equal(batch.worker, worker.worker, `${batchId} multiple Worker instances`);
        assert.equal(batch.lockNs, lockNs, `${batchId} inconsistent lockWait`);
        assert.equal(batch.cycleNs, cycleNs, `${batchId} inconsistent cycleTime`);
        assert.equal(batch.claimedAtNs, claimedAtNs, `${batchId} inconsistent queueWait claim time`);
        batch.seen++;
      } else {
        batches.set(batchId, { batchSize, worker: worker.worker, lockNs, cycleNs, claimedAtNs, seen: 1 });
      }

      const candidates = unsigned(worker.candidates, `${operationId} candidates`);
      const placed = unsigned(worker.placed, `${operationId} placed`);
      assert(placed <= candidates, `${operationId} placed more tasks than Plan received`);
      if (operation.expectedCandidates !== undefined) {
        assert.equal(candidates, operation.expectedCandidates, `${operationId} unexpected Plan candidate count`);
      }
      const metrics = { lockMs: lockNs / nsPerMs, cycleMs: cycleNs / nsPerMs, worker: worker.worker,
        batchId, batchSize, batchIndex, queueWaitMs: queueWaitNs / nsPerMs, commandWaitMs: commandWaitNs / nsPerMs, candidates };
      Object.assign(operation, metrics);
      this.record('commits', { operationId, writePhase: operation.phase, ...metrics,
        placed, expired: Number(worker.expired), revision: worker.revision });
    }
    let multiCommandBatches = 0;
    for (const [batchId, batch] of batches) {
      assert.equal(batch.seen, batch.batchSize, `${batchId} missing Worker batch members`);
      if (batch.batchSize > 1) multiCommandBatches++;
    }
    for (const { operationIds, observedAtMicros } of this.pausedBatches) {
      const { batchId } = commits.get(operationIds[0]);
      const batch = batches.get(batchId);
      assert.equal(batch.batchSize, operationIds.length, 'visible paused backlog must be claimed in one batch');
      assert(operationIds.every(id => commits.get(id)?.batchId === batchId), 'paused backlog split across Worker batches');
      assert(batch.claimedAtNs >= BigInt(observedAtMicros) * 1000n, 'paused backlog queueWait ends before the pending SQL observation');
    }
    assert.equal(expired, expectedExpirations, 'Worker expiry logs disagree with verified timed tasks');
    assert.equal(errors.length, 0, `runtime logs reported errors; first: ${errors[0]}`);
    return { matched: operations.length, batches: batches.size, multiCommandBatches, expired,
      errors: errors.length, warnings: warnings.length, firstWarning: warnings[0] ?? null };
  }
}

function unsigned(text, field) {
  assert.match(text ?? '', /^\d+$/, `missing or invalid ${field}`);
  const value = Number(text);
  assert(Number.isSafeInteger(value), `${field} exceeds integer precision`);
  return value;
}

function durationNs(text) {
  // time.Duration may include several units, e.g. 1m2.5s, or be written as 0s.
  assert.match(text ?? '', /^(?:\d+(?:\.\d+)?(?:ms|[µμ]s|ns|h|m|s))+$/);
  let total = 0;
  for (const [, number, symbol] of text.matchAll(/(\d+(?:\.\d+)?)(ms|[µμ]s|ns|h|m|s)/g)) total += Number(number) * durationUnitNs[symbol];
  const ns = Math.round(total);
  assert(Number.isSafeInteger(ns), `duration exceeds nanosecond precision: ${text}`);
  return ns;
}

export function writeMetrics(operations) {
  const metric = (name, rows = operations) => percentiles(rows.map(row => row[name]));
  // The first command owns batch observations, even if a reporting window splits the batch.
  const batches = operations.filter(row => row.batchIndex === 1);
  const batchSizeHistogram = {};
  for (const { batchSize } of batches) batchSizeHistogram[batchSize] = (batchSizeHistogram[batchSize] ?? 0) + 1;
  return {
    count: operations.length, accepted202: operations.filter(row => row.initialStatus === 202).length,
    queued: operations.filter(row => row.taskStatus === 'QUEUED').length,
    initialHttpMs: metric('initialMs'), endToEndMs: metric('ms'), sqlResolutionMs: metric('sqlMs'),
    workerLockMs: metric('lockMs', batches), workerCycleMs: metric('cycleMs', batches),
    workerQueueWaitMs: metric('queueWaitMs'), workerCommandWaitMs: metric('commandWaitMs'), workerCandidates: metric('candidates'),
    workerBatchCount: batches.length, workerBatchSize: metric('batchSize', batches), workerBatchSizeHistogram: batchSizeHistogram,
    submitMs: metric('ms', operations.filter(row => row.kind === 'submit')),
    actionMs: metric('ms', operations.filter(row => row.kind !== 'submit')),
    byWorker: Object.fromEntries(Object.entries(Object.groupBy(operations, row => row.worker)).map(([key, rows]) => [key, rows.length])),
  };
}

export function resourceMetrics(samples) {
  const stats = values => ({ first: values[0] ?? null, last: values.at(-1) ?? null, ...percentiles(values) });
  const nonNull = values => values.filter(value => value != null);
  if (!samples.length) return { count: 0 };
  const { containers } = samples[0];
  return {
    count: samples.length,
    postgres: Object.fromEntries(['connections', 'blockedConnections', 'idleTransactions', 'databaseBytes', 'deadlocks', 'tasks', 'pending']
      .map(name => [name, stats(samples.map(({ database }) => database[name]))])),
    containers: Object.fromEntries(Object.keys(containers).map(name => {
      const values = samples.map(row => row.containers[name]);
      return [name, Object.fromEntries(['rssBytes', 'cgroupBytes', 'anonymousBytes', 'pid1FileDescriptors', 'restartCount']
        .map(metric => [metric, stats(nonNull(values.map(value => value[metric])))]))];
    })),
  };
}
