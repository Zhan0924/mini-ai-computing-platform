import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import { assertUnchanged, idOrder, isActive, pageSize, parallel, percentiles } from './client.mjs';
import { readDatabase, resourceMetrics, writeMetrics } from './evidence.mjs';

const variants = ['full', 'dashboard', 'unchanged'];
const elapsedSeconds = started => (performance.now() - started) / 1000;
const rate = (count, seconds) => Number((count / seconds).toFixed(3));

function assertState(db, expected) {
  for (const [field, value] of Object.entries(expected)) assert.equal(db[field], value, `PostgreSQL ${field}`);
}

function assertDrained(db, tasks, operations, revision = operations) {
  assertState(db, { tasks, operations, revision: String(revision), active: 0, allocations: 0, pending: 0, rejected: 0,
    oldestPendingAt: null, brokenAllocations: 0, brokenSubmits: 0, deadlocks: 0 });
}

function sameVersion(view, reference) {
  assert.equal(view.generation, reference.generation);
  assert.equal(view.revision, reference.revision);
}

function compareViews(full, dashboard) {
  sameVersion(dashboard, full);
  assert.equal(dashboard.policy, full.policy);
  assert.deepEqual(dashboard.nodes, full.nodes);
  assert.deepEqual(dashboard.tasks, full.tasks.filter(isActive));
  assert.equal(dashboard.oldestPendingAt, full.oldestPendingAt);
  const terminal = full.tasks.filter(task => !isActive(task));
  assert.deepEqual(dashboard.history.tasks, terminal.slice(0, pageSize));
  assert.equal(dashboard.history.nextBefore, terminal.length > pageSize ? terminal[pageSize - 1].id : null);
  return terminal;
}

async function verifyHistory(client, full, dashboard) {
  const terminal = compareViews(full, dashboard);
  let page = dashboard.history;
  let offset = page.tasks.length;
  while (page.nextBefore !== null) {
    page = await client.history(page.nextBefore);
    sameVersion(page, full);
    const expected = terminal.slice(offset, offset + pageSize);
    assert(expected.length > 0, 'history emitted a cursor past its final row');
    assert.deepEqual(page.tasks, expected, `history page at offset ${offset} skipped, repeated, or reordered rows`);
    offset += expected.length;
    assert.equal(page.nextBefore, offset < terminal.length ? expected.at(-1).id : null);
  }
  assert.equal(offset, terminal.length, 'history traversal ended early');
}

function readMetrics(reads) {
  return {
    count: reads.length, httpBodyMs: percentiles(reads.map(row => row.ms)),
    responseBytes: percentiles(reads.map(row => row.bytes)),
  };
}

export function summarize(run) {
  const { report, client, evidence } = run;
  const readsByShape = rows => Object.fromEntries(Object.entries(Object.groupBy(rows, row =>
    row.type === 'unchanged' && !row.unchanged ? 'dashboard-refresh' : row.type,
  )).map(([shape, reads]) => [shape, readMetrics(reads)]));
  const writesByPhase = Object.groupBy(client.operations, row => row.phase);
  report.writes = writeMetrics(client.operations);
  report.reads = readsByShape(client.reads);
  report.resources = resourceMetrics(evidence.samples);
  if (report.mode === 'performance') {
    report.writesByPhase = Object.fromEntries(Object.entries(writesByPhase).map(([name, operations]) => [name, writeMetrics(operations)]));
    for (const phase of report.phases) {
      if (Object.hasOwn(report.writesByPhase, phase.phase)) phase.writes = report.writesByPhase[phase.phase];
    }
    const levels = Object.groupBy(report.phases.filter(phase => phase.scenario === 'write-load'), phase => phase.concurrency);
    report.writeLoad = Object.fromEntries(Object.entries(levels).map(([concurrency, rounds]) => {
      const ops = rounds.flatMap(round => writesByPhase[round.phase]);
      return [concurrency, { rounds: rounds.length,
        writesPerSecond: rate(ops.length, rounds.reduce((total, item) => total + item.seconds, 0)), ...writeMetrics(ops) }];
    }));
  } else {
    const { startElapsedMs, requestedSeconds } = report.soak;
    const windows = Math.ceil(requestedSeconds / 600);
    // The last window includes the final in-flight cycle, even if it straddles the load deadline.
    const windowFor = row => Math.min(windows - 1, Math.floor(Math.max(0, row.elapsedMs - startElapsedMs) / 600_000));
    const writes = Object.groupBy(client.operations, windowFor);
    const reads = Object.groupBy(client.reads, windowFor);
    const samples = Object.groupBy(evidence.samples, windowFor);
    report.soak.windows = Array.from({ length: windows }, (_, i) => ({
      fromSeconds: i * 600, toSeconds: Math.min(requestedSeconds, (i + 1) * 600),
      writes: writeMetrics(writes[i] ?? []), reads: readsByShape(reads[i] ?? []), resources: resourceMetrics(samples[i] ?? []),
    }));
  }
}

export async function runPerformance(run, quick) {
  const { client, evidence, stack, mark, phase } = run;
  const rounds = quick ? [1, 8] : [64, 32, 8, 1, 8, 64, 32, 1, 32, 8, 64, 1];
  await evidence.sample();
  for (const [i, concurrency] of rounds.entries()) {
    const name = `write-${i + 1}-c${concurrency}`;
    mark(name, name);
    if (i > 0) await reset(run);
    const tasks = quick ? (concurrency === 1 ? 8 : 24) : (concurrency === 1 ? 256 : 1536);
    const started = performance.now();
    await parallel(tasks, concurrency, async j => {
      const task = await client.submit(`load-${j}`, 1);
      assert.equal((await client.end(task, 'cancel')).status, 'CANCELED');
    });
    const seconds = elapsedSeconds(started);
    phase({ scenario: 'write-load', concurrency, tasks, seconds, writesPerSecond: rate(2 * tasks, seconds) });
    const snapshot = await client.snapshot('full');
    assert.equal(snapshot.revision, String(tasks * 2));
    assert.equal(snapshot.tasks.length, tasks);
    assert(snapshot.tasks.every(task => task.status === 'CANCELED'));
    const db = await evidence.sample();
    assertDrained(db, tasks, tasks * 2);
    await evidence.auditDatabase(db);
  }

  mark('history-setup', 'history');
  await reset(run);
  const a = await client.submit('history-holder-a', 4);
  const b = await client.submit('history-holder-b', 2);
  const q = await client.submit('history-still-queued', 1);
  assert.equal(q.status, 'QUEUED');
  const sizes = quick ? [24, 48] : [256, 1024, 4096];
  const concurrency = quick ? [1, 4] : [1, 8];
  const requests = quick ? 8 : 120;
  let previous = 0;
  for (const [i, size] of sizes.entries()) {
    mark(`history-build-${size}`);
    await parallel(size - previous, quick ? 4 : 32, async j => {
      const task = await client.submit(`history-${previous + j}`, 1);
      await client.end(task, 'cancel');
    });
    previous = size;
    const db = await evidence.sample();
    assertState(db, { tasks: size + 3, active: 3, queued: 1, allocations: 6, operations: 2 * size + 3,
      pending: 0, revision: String(2 * size + 3) });
    mark(`history-page-check-${size}`);
    const full = await client.snapshot('full');
    const dashboard = await client.snapshot('dashboard');
    sameVersion(full, db);
    const terminal = full.tasks.filter(task => !isActive(task));
    assert.equal(terminal.length, size);
    assert.deepEqual(terminal.map(task => task.id), terminal.toSorted((a, b) => idOrder(b, a)).map(task => task.id));
    assert.equal(dashboard.tasks.length, 3);
    assert(dashboard.tasks.some(task => task.id === q.id && task.waitReason === 'CAPACITY'));
    await verifyHistory(client, full, dashboard);

    for (const [j, clients] of concurrency.entries()) {
      // Rotate measurement order across data sizes and concurrency to reduce warm-cache bias.
      for (let v = 0; v < variants.length; v++) {
        const variant = variants[(i + j + v) % variants.length];
        mark(`history-${size}-c${clients}-${variant}`);
        const first = client.reads.length;
        const started = performance.now();
        await parallel(requests, clients, async () => {
          const view = await client.snapshot(variant, dashboard, { inspect: false, measured: true });
          sameVersion(view, dashboard);
          if (variant === 'unchanged') assertUnchanged(view, dashboard);
          else assert.equal(view.tasks.length, variant === 'full' ? size + 3 : 3);
          if (variant === 'dashboard') assert.equal(view.history.tasks.length, pageSize);
        });
        const seconds = elapsedSeconds(started);
        phase({ scenario: 'history-read', variant, historyTasks: size, concurrency: clients, seconds,
          readsPerSecond: rate(requests, seconds), ...readMetrics(client.reads.slice(first)) });
      }
      const results = run.report.phases.filter(row => row.scenario === 'history-read' && row.historyTasks === size && row.concurrency === clients);
      const bytes = variant => results.find(row => row.variant === variant).responseBytes.p50;
      assert(bytes('unchanged') < bytes('dashboard') && bytes('dashboard') < bytes('full'), 'bounded and unchanged responses should transfer fewer bytes');
    }
  }
  mark('history-drain');
  await client.end(a, 'complete');
  await client.end(b, 'complete');
  await client.end(q, 'cancel');
  const historyEnd = await evidence.sample();
  assertDrained(historyEnd, previous + 3, 2 * previous + 6);
  await evidence.auditDatabase(historyEnd);

  mark('backlog-setup', 'backlog');
  await reset(run);
  const holdA = await client.submit('backlog-holder-a', 4);
  const holdB = await client.submit('backlog-holder-b', 2);
  const stable = await client.snapshot('dashboard');
  assert.equal(stable.oldestPendingAt, null);
  const deferred = [];
  await stack.dc(['pause', 'worker']);
  try {
    mark('backlog-durable');
    await parallel(4, 4, async i => { deferred[i] = await client.submit(`backlog-durable-${i}`, 1, undefined, true); });
    const pending = await readDatabase(stack);
    sameVersion(pending, stable);
    assertState(pending, { tasks: 2, active: 2, allocations: 6, pending: 4, operations: 6 });
    const polled = await client.snapshot('unchanged', stable);
    assertUnchanged(polled, stable);
    assert.notEqual(polled.oldestPendingAt, null);
    assert.equal(Date.parse(polled.oldestPendingAt), Date.parse(pending.oldestPendingAt), 'conditional response lost the current pending timestamp');
    const operationIds = deferred.map(receipt => receipt.operationId);
    evidence.expectPausedBatch(operationIds, pending.observedAtMicros);
    for (const receipt of deferred) receipt.expectedCandidates = 0;
    phase({ scenario: 'durable-backlog', pending: pending.pending, oldestPendingAt: pending.oldestPendingAt,
      observedAtMicros: pending.observedAtMicros, operationIds, revision: pending.revision });
  } finally {
    await stack.dc(['unpause', 'worker'], { cleanup: true });
  }
  mark('backlog-recovery');
  const queue = await Promise.all(deferred.map(receipt => client.finish(receipt)));
  assert(queue.every(task => task.status === 'QUEUED'));
  const recovered = await client.snapshot('unchanged', stable);
  assert.notEqual(recovered.unchanged, true, 'real revision change returned unchanged');
  assert.equal(recovered.oldestPendingAt, null);
  assert.equal(recovered.tasks.length, queue.length + 2);
  // Docker can still report unhealthy just after unpause. Require both original
  // workers to pass their next probes before starting the timed depth samples.
  const workers = stack.containers.filter(c => c.service === 'worker').map(c => c.id);
  const deadline = performance.now() + 12_000;
  while (!(await stack.inspect(workers)).every(c => c.health === 'healthy')) {
    assert(performance.now() < deadline, 'worker health did not recover after unpause');
    await delay(250, undefined, { signal: run.signal });
  }

  const batchSize = quick ? 8 : 256;
  const batches = quick ? 2 : 4;
  const clients = quick ? 4 : 32;
  for (let batch = 0; batch < batches; batch++) {
    mark(`backlog-depth-${batch + 1}`);
    const count = batchSize - (batch === 0 ? queue.length : 0);
    const started = performance.now();
    await parallel(count, clients, async i => {
      const task = await client.submit(`backlog-${batch}-${i}`, 1);
      assert.equal(task.status, 'QUEUED');
      assert.equal(task.waitReason, 'CAPACITY');
      queue.push(task);
    });
    const seconds = elapsedSeconds(started);
    const snapshot = await client.snapshot('dashboard');
    assert.equal(snapshot.tasks.filter(task => task.status === 'QUEUED').length, queue.length);
    const db = await evidence.sample();
    assertState(db, { active: queue.length + 2, queued: queue.length, allocations: 6, pending: 0 });
    phase({ scenario: 'gpu-backlog', concurrency: clients, depth: queue.length, added: count, seconds,
      writesPerSecond: rate(count, seconds) });
  }
  mark('backlog-release');
  // In the one-GPU backlog, Plan should see only as many candidates as each release can place.
  await client.end(holdA, 'complete');
  client.operations.at(-1).expectedCandidates = holdA.gpus;
  await client.end(holdB, 'complete');
  client.operations.at(-1).expectedCandidates = holdB.gpus;
  const released = await client.snapshot('dashboard');
  assert.deepEqual(released.tasks.filter(task => task.status === 'RUNNING').toSorted(idOrder).map(task => task.id),
    queue.toSorted(idOrder).slice(0, 6).map(task => task.id), 'oldest six queued tasks should claim the released slots');
  mark('backlog-drain');
  const started = performance.now();
  await parallel(queue.length, clients, async i => {
    assert.equal((await client.end(queue[i], 'cancel')).status, 'CANCELED');
  });
  const seconds = elapsedSeconds(started);
  phase({ scenario: 'gpu-backlog-drain', concurrency: clients, tasks: queue.length, seconds, writesPerSecond: rate(queue.length, seconds) });
  const backlogEnd = await evidence.sample();
  assertDrained(backlogEnd, queue.length + 2, 2 * queue.length + 4);
  await evidence.auditDatabase(backlogEnd);
  return 0;
}

async function reset({ stack, client, evidence }) {
  assert.equal(evidence.offset, client.operations.length, 'refusing to discard unaudited operation receipts');
  const previous = client.generation;
  await stack.resetDatabase();
  const db = await readDatabase(stack);
  assertDrained(db, 0, 0);
  assert.notEqual(db.generation, previous);
  await client.connect(db);
}

export async function runStability(run, seconds, sampleIntervalMs) {
  const { client, evidence, mark, phase, record, report, signal } = run;
  mark('soak-baseline', 'soak');
  const baseline = await evidence.sample();
  assertDrained(baseline, 0, 0);
  const started = performance.now();
  const end = started + seconds * 1000;
  const event = record('soak', { event: 'start', requestedSeconds: seconds });
  report.soak = { startElapsedMs: event.elapsedMs, requestedSeconds: seconds, cycleIntervalMs: 4000, sampleIntervalMs };
  let nextSample = started + sampleIntervalMs;
  let cycles = 0;
  let timers = 0;
  while (performance.now() < end) {
    const target = started + cycles * 4000;
    const wait = Math.min(target, end) - performance.now();
    if (wait > 0) await delay(wait, undefined, { signal });
    if (performance.now() >= end) break;
    mark(`soak-window-${Math.floor((performance.now() - started) / 600_000) + 1}`);
    const timer = cycles % 10 === 0;
    await soakCycle(run, cycles, timer);
    cycles++;
    if (timer) timers++;
    if (performance.now() >= nextSample) {
      await soakCheckpoint(run, cycles, timers);
      nextSample = performance.now() + sampleIntervalMs;
    }
  }
  assert(cycles > 0, 'soak did not execute any lifecycle cycles');
  const duration = elapsedSeconds(started);
  mark('soak-final');
  const db = await soakCheckpoint(run, cycles, timers);
  assert.equal(db.timed, timers);
  await evidence.auditDatabase(db);
  phase({ scenario: 'soak', cycles, timedExpirations: timers, seconds: duration, tasks: db.tasks, operations: db.operations });
  Object.assign(report.soak, { elapsedSeconds: duration, cycles, timedExpirations: timers, tasks: db.tasks, operations: db.operations });
  record('soak', { event: 'finish', cycles, timers, seconds: duration });
  return timers;
}

async function soakCheckpoint({ client, evidence }, cycles, timers) {
  const full = await client.snapshot('full');
  const dash = await client.snapshot('dashboard');
  assert.equal(compareViews(full, dash).length, cycles * 3);
  assertUnchanged(await client.snapshot('unchanged', dash), dash);
  const db = await evidence.sample();
  assertDrained(db, 3 * cycles, 6 * cycles - timers, 6 * cycles);
  sameVersion(full, db);
  return db;
}

async function soakCycle({ client, record, signal }, i, timer) {
  const a = await client.submit(`train-${i}`, 4);
  const b = await client.submit(`infer-${i}`, 2);
  const q = await client.submit(`evaluate-${i}`, 1, timer ? 2 : undefined);
  assert.equal(a.node, 'node-a');
  assert.equal(b.node, 'node-b');
  assert.equal(q.status, 'QUEUED');
  assert.equal(q.waitReason, 'CAPACITY');
  const held = await client.snapshot('dashboard');
  assert.equal(held.tasks.length, 3);
  assert.equal(held.tasks.find(task => task.id === q.id)?.status, 'QUEUED');

  const finishedA = await client.end(a, 'complete');
  let view = await client.snapshot('unchanged', held);
  assert.notEqual(view.unchanged, true);
  const lookup = snapshot => snapshot.tasks.find(task => task.id === q.id) ?? snapshot.history.tasks.find(task => task.id === q.id);
  let current = lookup(view);
  assert(current, 'backfilled task is missing');
  assert.equal(current.node, 'node-a');
  assert.equal(current.startedAt, finishedA.finishedAt);
  if (timer) {
    assert.equal(Date.parse(current.deadlineAt) - Date.parse(current.startedAt), 2000);
    const expiresBy = performance.now() + 9000;
    while (current.status !== 'COMPLETED') {
      assert.equal(current.status, 'RUNNING');
      assert(performance.now() < expiresBy, `timer ${q.id} did not expire`);
      const wait = Math.max(50, Math.min(200, Date.parse(current.deadlineAt) - Date.parse(view.serverTime)));
      await delay(wait, undefined, { signal });
      const next = await client.snapshot('unchanged', view);
      if (next.unchanged) view = { ...view, serverTime: next.serverTime };
      else {
        view = next;
        current = lookup(view);
        assert(current, 'timed task disappeared after refresh');
      }
    }
    assert.equal(current.finishedAt, current.deadlineAt);
  } else {
    assert.equal(current.status, 'RUNNING');
    await client.end(q, i % 2 ? 'complete' : 'cancel');
  }
  await client.end(b, i % 2 ? 'cancel' : 'complete');
  const final = await client.snapshot('dashboard');
  assert.equal(final.tasks.length, 0);
  assert.equal(final.revision, String(6 * (i + 1)));
  record('cycles', { cycle: i + 1, timer, revision: final.revision, tasks: [a.id, b.id, q.id] });
}
