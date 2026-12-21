import { randomUUID } from 'node:crypto';
import { closeSync, mkdirSync, openSync, writeFileSync, writeSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { parseArgs } from 'node:util';
import { Client } from './client.mjs';
import { Evidence, readDatabase } from './evidence.mjs';
import { Stack } from './stack.mjs';
import { runPerformance, runStability, summarize } from './workloads.mjs';

const [mode, ...args] = process.argv.slice(2);
if (mode !== 'performance' && mode !== 'stability') throw new Error('expected performance or stability mode');
const script = mode === 'performance' ? 'test-performance.sh' : 'test-stability.sh';
const durationOption = mode === 'stability' ? { seconds: { type: 'string' } } : {};
const { values } = parseArgs({ args, options: {
  help: { type: 'boolean', short: 'h' }, quick: { type: 'boolean' }, output: { type: 'string' }, ...durationOption,
} });
if (values.help) {
  const duration = mode === 'stability' ? ' [--quick | --seconds N]' : ' [--quick]';
  console.log(`Usage: scripts/${script}${duration} [--output NEW_DIR]

Requires Node.js 24+ and Docker Compose 2.24.4+.
${mode === 'stability' ? 'Soak for 3600 seconds by default; --quick runs an 8-second workload.' : 'Benchmark repeated concurrent writes, history reads and backlog; --quick uses small data sets.'}
Artifacts default to test-results/${mode}-<uuid> under the repository.
Optional QA_SUBNET is a free, aligned IPv4 /27 split into project-specific private and edge /28s.`);
  process.exit(0);
}
if (Number(process.versions.node.split('.')[0]) < 24) throw new Error('Node.js 24 or newer is required');
if (values.quick && values.seconds !== undefined) throw new Error('--quick and --seconds are mutually exclusive');
if (values.seconds !== undefined && (!/^[1-9][0-9]*$/.test(values.seconds) || Number(values.seconds) > 86400)) {
  throw new Error('--seconds must be an integer between 1 and 86400');
}
if (values.output === '') throw new Error('--output requires a nonempty directory path');
const seconds = Number(values.seconds ?? (values.quick ? 8 : 3600));
const id = randomUUID();
const project = `mini-${mode}-${id}`;
const output = resolve(values.output ?? `test-results/${mode}-${id}`);
mkdirSync(dirname(output), { recursive: true });
mkdirSync(output); // Never override or mix evidence from another run.

const controller = new AbortController();
let interrupt;
for (const signal of ['SIGINT', 'SIGTERM']) {
  process.on(signal, () => {
    if (interrupt) return;
    interrupt = signal;
    controller.abort(new Error(`interrupted by ${signal}`));
  });
}
const started = performance.now();
const descriptors = new Map();
const report = {
  schemaVersion: 1, id, project, mode, quick: Boolean(values.quick),
  startedAt: new Date().toISOString(), runtime: { node: process.version, platform: process.platform, arch: process.arch },
  qaSubnet: process.env.QA_SUBNET || null, phases: [], failures: [],
};
let currentPhase = 'startup';
let dataset = 'startup';
const record = (type, data) => {
  const row = { at: new Date().toISOString(), elapsedMs: performance.now() - started, phase: currentPhase, dataset, ...data };
  if (!descriptors.has(type)) descriptors.set(type, openSync(resolve(output, `${type}.jsonl`), 'wx'));
  writeSync(descriptors.get(type), `${JSON.stringify(row)}\n`);
  return row;
};
const mark = (name, nextDataset = dataset) => { currentPhase = name; dataset = nextDataset; };
const phase = data => report.phases.push(record('phases', data));
const failure = (stage, error) => {
  const detail = { stage, message: error.message, stack: error.stack };
  report.failures.push(detail);
  record('failures', detail);
};
let stack;
let attemptedStartup = false;
let expectedExpirations;
console.error(`${mode}: starting ${project}; artifacts: ${output}`);
try {
  stack = new Stack(project, output, controller.signal, report.qaSubnet);
  attemptedStartup = true;
  report.containers = await stack.start();
  const client = new Client(stack.origin, controller.signal, record);
  const database = await readDatabase(stack);
  await client.connect(database);
  const evidence = new Evidence(stack, client, record);
  const run = { stack, client, evidence, signal: controller.signal, mark, phase, record, report };
  expectedExpirations = mode === 'performance' ? await runPerformance(run, values.quick) : await runStability(run, seconds, values.quick ? 2000 : 20_000);
  mark('reconciliation');
  await stack.logs();
  report.consistency = await evidence.auditLogs(resolve(output, 'compose.log'), expectedExpirations);
  summarize(run);
} catch (error) {
  controller.abort(error);
  failure(currentPhase, error);
} finally {
  if (attemptedStartup) {
    const failed = report.failures.length > 0;
    mark('cleanup');
    if (failed && stack.db) {
      try {
        report.finalDatabaseOnFailure = await readDatabase(stack, true);
      } catch (error) {
        failure('failure SQL capture', error);
      }
    }
    if (failed && expectedExpirations === undefined) {
      try {
        await stack.logs();
      } catch (error) {
        failure('failure log capture', error);
      }
    }
    try {
      await stack.down();
      report.cleanup = 'complete';
    } catch (error) {
      report.cleanup = 'failed';
      failure('cleanup', error);
    }
  }
  if (interrupt) report.interruptedBy = interrupt;
  report.status = report.failures.length || interrupt ? 'FAIL' : 'PASS';
  report.finishedAt = new Date().toISOString();
  report.elapsedSeconds = (performance.now() - started) / 1000;
  for (const fd of descriptors.values()) closeSync(fd);
  const summary = resolve(output, 'summary.json');
  writeFileSync(summary, `${JSON.stringify(report, null, 2)}\n`, { flag: 'wx' });
  console.log(JSON.stringify({ status: report.status, summary }));
  if (report.failures.length) console.error(report.failures[0].message);
  process.exitCode = interrupt ? (interrupt === 'SIGINT' ? 130 : 143) : report.status === 'PASS' ? 0 : 1;
}
