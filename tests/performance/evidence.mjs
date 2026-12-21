import assert from 'node:assert/strict';
import { createReadStream } from 'node:fs';
import { createInterface } from 'node:readline';
import { percentiles } from './client.mjs';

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

const operationsQuery = `SELECT json_build_object('id', id, 'key', key, 'kind', kind, 'state', state,
  'status', result -> 'statusCode', 'taskId', result #>> '{body,task,id}', 'taskStatus', result #>> '{body,task,status}',
  'revision', result #>> '{body,revision}', 'createdAt', created_at, 'resolvedAt', resolved_at,
  'resolutionMs', (extract(epoch FROM resolved_at - created_at) * 1000)::double precision)
FROM operations WHERE cluster_id = 'local' AND tenant_id = 'local' ORDER BY seq`;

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
    this.offset = 0;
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
      const row = this.record('receipts', { ...receipt, generation: database.generation, requestId: http.requestId, writePhase: http.phase });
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
        assert.match(fields.expired ?? '', /^\d+$/);
        expired += Number(fields.expired);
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
    for (const operation of operations) {
      const api = apiWrites.get(operation.requestId);
      const worker = commits.get(operation.operationId);
      assert(api && worker, `missing API/Worker logs for ${operation.operationId}`);
      assert.equal(api.operationId, operation.operationId);
      assert.equal(Number(api.status), operation.initialStatus);
      assert.equal(api.action, operation.kind);
      assert.equal(worker.action, operation.kind);
      assert.equal(worker.task, operation.taskId);
      assert.equal(worker.revision, operation.revision);
      assert.equal(Number(worker.result), operation.status);
      operation.lockMs = durationMs(worker.lockWait);
      operation.cycleMs = durationMs(worker.cycleTime);
      operation.worker = worker.worker;
      this.record('commits', { operationId: operation.operationId, writePhase: operation.phase,
        worker: operation.worker, lockMs: operation.lockMs, cycleMs: operation.cycleMs,
        placed: Number(worker.placed), expired: Number(worker.expired), revision: worker.revision });
    }
    assert.equal(expired, expectedExpirations, 'Worker expiry logs disagree with verified timed tasks');
    assert.equal(errors.length, 0, `runtime logs reported errors; first: ${errors[0]}`);
    return { matched: operations.length, expired, errors: errors.length, warnings: warnings.length, firstWarning: warnings[0] ?? null };
  }
}

function durationMs(text) {
  // time.Duration may include several units, e.g. 1m2.5s, or be written as 0s.
  const unit = { h: 3600_000, m: 60_000, s: 1000, ms: 1, 'µs': 0.001, 'μs': 0.001, ns: 0.000001 };
  assert.match(text ?? '', /^(?:\d+(?:\.\d+)?(?:ms|[µμ]s|ns|h|m|s))+$/);
  let total = 0;
  for (const [, number, symbol] of text.matchAll(/(\d+(?:\.\d+)?)(ms|[µμ]s|ns|h|m|s)/g)) total += Number(number) * unit[symbol];
  return total;
}

export function writeMetrics(operations) {
  const time = (name, rows = operations) => percentiles(rows.map(row => row[name]));
  return {
    count: operations.length, accepted202: operations.filter(row => row.initialStatus === 202).length,
    queued: operations.filter(row => row.taskStatus === 'QUEUED').length,
    initialHttpMs: time('initialMs'), endToEndMs: time('ms'), sqlResolutionMs: time('sqlMs'),
    workerLockMs: time('lockMs'), workerCycleMs: time('cycleMs'),
    submitMs: time('ms', operations.filter(row => row.kind === 'submit')),
    actionMs: time('ms', operations.filter(row => row.kind !== 'submit')),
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
