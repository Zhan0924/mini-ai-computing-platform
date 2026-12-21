import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';

const snapshotPath = '/api/v1/snapshot';
const dashboardPath = `${snapshotPath}?view=dashboard`;
const operationPath = '/api/v1/operations/';
export const pageSize = 20;
const uuid = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
const decimal = /^(?:0|[1-9][0-9]*)$/;
const activeStatuses = new Set(['RUNNING', 'QUEUED']);
export const isActive = task => activeStatuses.has(task.status);
export const idOrder = (a, b) => BigInt(a.id) < BigInt(b.id) ? -1 : (a.id === b.id ? 0 : 1);

export function percentiles(values) {
  if (!values.length) return { count: 0, p50: null, p95: null, p99: null };
  const sorted = values.sort((a, b) => a - b);
  const at = p => Number(sorted[Math.ceil(sorted.length * p) - 1].toFixed(3));
  return { count: sorted.length, p50: at(0.5), p95: at(0.95), p99: at(0.99), max: at(1) };
}

export async function parallel(count, concurrency, run) {
  let next = 0;
  let failure;
  await Promise.all(Array.from({ length: Math.min(count, concurrency) }, async () => {
    while (!failure && next < count) {
      try {
        await run(next++);
      } catch (error) {
        failure ??= error;
      }
    }
  }));
  if (failure) throw failure;
}

export function assertSnapshot(snapshot, type) {
  assert(Array.isArray(snapshot.tasks) && Array.isArray(snapshot.nodes));
  const tasks = new Map(snapshot.tasks.map(task => [task.id, task]));
  assert.equal(tasks.size, snapshot.tasks.length, 'snapshot contains duplicate tasks');
  for (const task of snapshot.tasks) {
    assert.equal(typeof task.id, 'string');
    assert.match(task.id, /^[1-9][0-9]*$/);
    assert(isActive(task) || task.status === 'COMPLETED' || task.status === 'CANCELED', `unexpected status ${task.status}`);
    if (type === 'dashboard') assert(isActive(task), 'terminal task leaked into active dashboard tasks');
  }
  const seenSlots = new Set();
  const holdings = new Map();
  for (const node of snapshot.nodes) {
    for (const slot of node.slots) {
      const key = `${node.name}/${slot.index}`;
      assert(!seenSlots.has(key), `duplicate physical slot ${key}`);
      seenSlots.add(key);
      assert(!slot.occupied, 'unexpected hidden occupancy in single-tenant fixture');
      if (slot.taskId === null) continue;
      const task = tasks.get(slot.taskId);
      assert(task, `slot ${key} has unknown owner ${slot.taskId}`);
      assert.equal(task.status, 'RUNNING');
      assert.equal(task.node, node.name);
      holdings.set(task.id, (holdings.get(task.id) ?? 0) + 1);
    }
  }
  assert.equal(seenSlots.size, 6, 'fixture must have six physical slots');
  for (const task of snapshot.tasks) {
    assert.equal(holdings.get(task.id) ?? 0, task.status === 'RUNNING' ? task.gpus : 0, `wrong allocation count for task ${task.id}`);
  }
}

export function assertUnchanged(view, known) {
  assert.deepEqual(Object.keys(view).sort(), ['generation', 'oldestPendingAt', 'revision', 'serverTime', 'unchanged']);
  assert.equal(view.unchanged, true);
  assert.equal(view.generation, known.generation);
  assert.equal(view.revision, known.revision);
  assert(Date.parse(view.serverTime) >= Date.parse(known.serverTime), 'database server time went backwards');
}

export class Client {
  constructor(origin, signal, record) {
    this.origin = origin;
    this.signal = signal;
    this.record = record;
    this.operations = [];
    this.reads = [];
  }

  async request(path, options, deadline = Infinity) {
    const started = performance.now();
    const timeout = Math.max(1, Math.min(12_000, Math.ceil(deadline - started)));
    try {
      const response = await fetch(this.origin + path, {
        ...options, redirect: 'error',
        signal: AbortSignal.any([this.signal, AbortSignal.timeout(timeout)]),
      });
      const bytes = await response.arrayBuffer();
      const ms = performance.now() - started;
      const text = Buffer.from(bytes).toString('utf8');
      const type = response.headers.get('content-type');
      assert(type?.startsWith('application/json'), `${path}: HTTP ${response.status}, expected JSON, got ${type}`);
      return { response, body: JSON.parse(text), bytes: bytes.byteLength, ms };
    } catch (error) {
      this.record('requestErrors', { path, method: options?.method ?? 'GET', error: String(error), ms: performance.now() - started });
      throw new Error(`${options?.method ?? 'GET'} ${path}: ${error.message}`, { cause: error });
    }
  }

  async connect(database) {
    this.generation = undefined;
    assert.equal(database.operations, 0, 'refusing to load a nonempty database');
    assert.equal(database.allocations, 0, 'refusing to load an already allocated database');
    const snapshot = await this.snapshot('full');
    assert.equal(snapshot.generation, database.generation, 'API does not match this Compose project’s database');
    assert.equal(snapshot.revision, '0');
    assert.equal(snapshot.tasks.length, 0);
    assert.equal(snapshot.policy, 'skip-best');
    assert.equal(snapshot.oldestPendingAt, null);
    this.generation = snapshot.generation;
    return snapshot;
  }

  async snapshot(type = 'dashboard', known, { inspect = true, measured = false } = {}) {
    let path = type === 'full' ? snapshotPath : dashboardPath;
    if (type === 'unchanged') {
      path += `&${new URLSearchParams({ generation: known.generation, since: known.revision })}`;
    }
    const view = await this.#read(path, type, measured);
    if (view.unchanged === true) {
      assert.equal(type, 'unchanged');
      assertUnchanged(view, known);
    } else if (inspect) {
      const shape = type === 'full' ? 'full' : 'dashboard';
      assertSnapshot(view, shape);
      if (shape === 'dashboard') this.#assertHistory(view.history);
      else assert(!Object.hasOwn(view, 'history'), 'default snapshot must retain its legacy shape');
    }
    return view;
  }

  async history(before) {
    assert.match(before, /^[1-9][0-9]*$/);
    const path = `/api/v1/history?${new URLSearchParams({ before, generation: this.generation })}`;
    const view = await this.#read(path, 'history', false);
    this.#assertHistory(view);
    return view;
  }

  #assertHistory(page) {
    assert(Array.isArray(page?.tasks) && page.tasks.length <= pageSize, 'invalid or oversized history page');
    assert(page.tasks.every(task => task.status === 'COMPLETED' || task.status === 'CANCELED'));
    assert(page.nextBefore === null || (page.tasks.length === pageSize && page.nextBefore === page.tasks.at(-1).id), 'invalid history cursor');
  }

  async #read(path, type, measured) {
    const { response, body, bytes, ms } = await this.request(path);
    const row = this.record('reads', { type, measured, requestId: response.headers.get('x-request-id'),
      status: response.status, ms, bytes, generation: body.generation, revision: body.revision,
      tasks: body.tasks?.length, historyTasks: body.history?.tasks?.length, oldestPendingAt: body.oldestPendingAt,
      unchanged: body.unchanged === true });
    this.reads.push(row);
    assert.equal(response.status, 200, `${path}: ${body.code ?? response.status}`);
    assert.equal(typeof body.generation, 'string');
    assert.match(body.generation, uuid);
    if (this.generation) assert.equal(body.generation, this.generation);
    assert.equal(typeof body.revision, 'string');
    assert.match(body.revision, decimal);
    if (type !== 'history') {
      assert(Number.isFinite(Date.parse(body.serverTime)), `invalid serverTime from ${path}`);
      assert(body.oldestPendingAt === null || Number.isFinite(Date.parse(body.oldestPendingAt)), `invalid oldestPendingAt from ${path}`);
    }
    return body;
  }

  submit(name, gpus, durationSeconds, deferred = false) {
    return this.#post('submit', '/api/v1/tasks', { name, gpus, durationSeconds }, deferred);
  }

  end(task, action) {
    return this.#post(action, `/api/v1/tasks/${task.id}/${action}`, {}, false, task.id);
  }

  async #post(kind, path, payload, deferred, target) {
    assert(this.generation, 'refusing writes before binding the API to the isolated database');
    const key = randomUUID();
    const started = performance.now();
    const { response, body, ms } = await this.request(path, {
      method: 'POST', body: JSON.stringify(payload), headers: {
        'Content-Type': 'application/json', 'Idempotency-Key': key, 'X-Cluster-Generation': this.generation,
      },
    });
    const operation = {
      key, target, kind, started, initialMs: ms, initialStatus: response.status,
      requestId: response.headers.get('x-request-id'), generation: this.generation, polls: 0,
    };
    assert.match(operation.requestId ?? '', uuid, 'missing API request correlation ID');
    if (response.status === 202) {
      this.record('accepted', { key, kind, requestId: operation.requestId, operationId: body.id, initialMs: ms, status: response.status });
      assert.match(body.id ?? '', uuid);
      assert.equal(body.state, 'PENDING');
      assert.equal(body.result, null);
      assert.equal(response.headers.get('location'), operationPath + body.id);
      operation.operationId = body.id;
      return deferred ? operation : this.finish(operation);
    }
    assert(!deferred, `Worker was paused but POST returned ${response.status}`);
    return this.#finish(operation, response.status, body);
  }

  async finish(operation) {
    const deadline = operation.started + 30_000;
    while (performance.now() < deadline) {
      const { response, body } = await this.request(operationPath + operation.operationId, undefined, deadline);
      operation.polls++;
      assert.equal(response.status, 200, `receipt ${operation.operationId}: HTTP ${response.status}`);
      assert.equal(body.id, operation.operationId);
      if (body.state === 'APPLIED' || body.state === 'REJECTED') {
        return this.#finish(operation, body.result.statusCode, body.result.body);
      }
      assert.equal(body.state, 'PENDING');
      assert.equal(body.result, null);
      await delay(50, undefined, { signal: this.signal });
    }
    this.record('requestErrors', { ...operation, error: 'receipt polling deadline reached' });
    assert.fail(`receipt ${operation.operationId} did not resolve within 30 seconds`);
  }

  #finish(operation, status, body) {
    const { started, ...details } = operation;
    const task = body.task;
    const row = this.record('operations', { ...details, status, ms: performance.now() - started, taskId: task?.id,
      taskStatus: task?.status, revision: body.revision, errorCode: body.code });
    this.operations.push(row);
    assert.equal(status, operation.kind === 'submit' ? 201 : 200, `${operation.kind} ${operation.key}: ${body.code ?? status}`);
    assert.equal(typeof task?.id, 'string');
    assert.match(task.id, /^[1-9][0-9]*$/);
    assert.equal(typeof body.revision, 'string');
    assert.match(body.revision, decimal);
    if (operation.target) assert.equal(task.id, operation.target);
    return task;
  }
}
