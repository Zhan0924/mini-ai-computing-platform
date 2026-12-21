import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import { spawn, spawnSync } from 'node:child_process'
import { once } from 'node:events'
import { setTimeout as delay } from 'node:timers/promises'
import { reset, snapshot, checkpoint, submit, action, slots, task, observe, post, base, api, dc, evidence } from './fixture.mjs'

export async function lifecycle() {
  await reset('LIF-01..06')
  const a = await submit('A', 4)
  assert.equal(a.node, 'node-a')
  await checkpoint(1, 1)
  const b = await submit('B', 2)
  assert.equal(b.node, 'node-b')
  await checkpoint(2, 2)
  const c = await submit('C', 1)
  assert.equal(c.waitReason, 'CAPACITY')
  await checkpoint(3, 3)
  await action(a, 'complete')
  assert.equal(task(await checkpoint(4, 4), c).node, 'node-a')
  await action(a, 'complete')
  await action(a, 'cancel', 409)
  await action(c, 'cancel')
  await action(c, 'cancel')
  await action(c, 'complete', 409)
  await post('', { name: 'bad', gpus: 0 }, 400)
  await action({ id: '9223372036854775807' }, 'complete', 404)
  // The invalid GPU count is rejected before persistence; the unknown target has a durable 404.
  assert.deepEqual(slots(await checkpoint(10, 5)), [[null, null, null, null], [b.id, b.id]])

  await reset('LIF-07..09')
  const full = await submit('A', 4)
  const other = await submit('B', 2)
  const queued = await submit('Q', 1)
  await action(queued, 'complete', 409)
  await action(queued, 'cancel')
  await action(queued, 'cancel')
  await checkpoint(6, 4)
  const u = await submit('U', 2), v = await submit('V', 2)
  await action(full, 'complete')
  const g = await checkpoint(9, 7)
  assert.deepEqual(slots(g), [[u.id, u.id, v.id, v.id], [other.id, other.id]])
  for (const t of [u, v]) assert.equal(task(g, t).startedAt, task(g, full).finishedAt)
}

export async function inputs() {
  const valid = { name: 'type', gpus: 1 }
  await reset('INP-01..04,06,08,11..16')
  for (const gpus of [0, -1, 5, 6, 1.5, '1', true, null, undefined]) await post('', { ...valid, gpus }, 400)
  for (const name of ['', ' \t\n ', '　\u00a0', undefined, '界'.repeat(65), ...['\n','\0','\x7f','\u0085'].map(c => 'a'+c+'b')]) {
    await post('', { ...valid, name }, 400)
  }
  for (const durationSeconds of [0,-1,86401,1.5,'1']) await post('', { ...valid, durationSeconds }, 400)
  for (const body of [null, [], { ...valid, extra: true }, '{} {}', '{', '{"gpus":1,"name":"x","gpus":2}',
    '{"name":"x","gpus":9223372036854775808}', Buffer.from([0xff]), '{"name":"x","gpus":1,"durationSeconds":9223372036854775808}']) {
    await post('', body, 400)
  }
  for (const id of ['0','-1','1.5','xyz','9223372036854775808']) await action({ id }, 'complete', 400)
  for (const key of ['Idempotency-Key', 'X-Cluster-Generation']) {
    for (const value of [null, 'not-uuid']) await post('', valid, 400, { extra: { [key]: value } })
  }
  assert.equal((await fetch(base + api + '/operations/not-uuid')).status, 400)
  await post('', valid, 409, { extra: { 'X-Cluster-Generation': randomUUID() } })
  await post('', valid, 415, { extra: { 'Content-Type': 'text/plain' } })
  await post('', JSON.stringify(valid).padEnd(8193), 413)
  await checkpoint(0, 0)
  for (const n of [8191, 8192]) await post('', JSON.stringify(valid).padEnd(n), 201)
  for (const body of [null, { force: true }]) await post('/1/complete', body, 400)
  await checkpoint(2, 2)
  await reset('INP-05,07')
  for (const name of ['\u{1f9ea}', '界'.repeat(63)+'\u{1f9ea}', `　甲 乙・GPU O'Reilly "开" \\ & <>　`]) {
    const t = await submit(name, 1)
    assert.equal(t.name, name.trim())
    assert.equal(task(await checkpoint(), t).name, t.name)
  }
  await reset('INP-09..10')
  await submit('manual', 1)
  await post('', { ...valid, durationSeconds: null }, 201)
  for (const t of (await checkpoint(2, 2)).tasks) assert.equal(t.deadlineAt, null)
  for (const durationSeconds of [1,86400]) {
    const { task: t } = await post('', { ...valid, durationSeconds }, 201)
    assert.equal(Date.parse(t.deadlineAt)-Date.parse(t.startedAt), durationSeconds*1000)
  }
  await checkpoint(4)
  await reset('INP-17', 'ALTER TABLE tasks ALTER COLUMN id RESTART WITH 9007199254740993')
  const big = await submit('precise', 1)
  assert.equal(big.id, '9007199254740993')
  assert.equal(slots(await checkpoint(1, 1))[1][0], big.id)
  await action(big, 'complete')
  await checkpoint(2, 2)
  await reset('INP-18')
  await post('', valid, 403, { extra: { Origin: 'https://other.invalid', 'Sec-Fetch-Site': 'cross-site' } })
  await checkpoint(0, 0)
  await post('', valid, 201, { extra: { Origin: base, 'Sec-Fetch-Site': 'same-origin' } })
  await checkpoint(1, 1)
}

const configure = (policy, key = randomUUID()) => ['compose','run','--rm','--no-deps','-e',`SCHEDULER_POLICY=${policy}`,'-e',`RELEASE_ID=${key}`,'configure']
function setPolicy(policy, key, fail = false) {
  const result = spawnSync('docker', configure(policy, key), { encoding: 'utf8', timeout: 30000 })
  evidence('configure', { policy, exit: result.status, stderr: result.stderr })
  if (result.error) throw result.error
  if (fail) assert.match(result.stderr, /unknown policy|set RELEASE_ID|idempotency key already used/)
  assert.equal(result.status === 0, !fail, result.stderr)
}

export async function resources() {
  await reset('RES-01')
  setPolicy('skip-first')
  const a = await submit('A', 2), q = await submit('Q', 4)
  assert.equal(q.waitReason, 'FRAGMENTED')
  await action(a, 'complete')
  assert.equal(task(await checkpoint(), q).node, 'node-a')
  await reset('RES-02')
  setPolicy('skip-first')
  const owners = []
  for (let i=0; i<4; i++) owners.push(await submit(`A${i}`, 1))
  for (const i of [0,2,3]) await action(owners[i], 'complete')
  const h = await submit('Holes', 3)
  assert.deepEqual(slots(await checkpoint())[0], [h.id,owners[1].id,h.id,h.id])
  await reset('RES-03')
  const b = await submit('B', 1), train = await submit('A', 3), blocked = await submit('Q', 2)
  assert.equal(blocked.waitReason, 'FRAGMENTED')
  assert.deepEqual(slots(await checkpoint(3, 3)), [[train.id,train.id,train.id,null],[b.id,null]])
  await action(b, 'cancel')
  assert.deepEqual(slots(await checkpoint(4, 4)), [[train.id,train.id,train.id,null],[blocked.id,blocked.id]])
  await reset('RES-04')
  const full = await submit('A', 4)
  await submit('B', 2)
  const wait = await submit('Q', 1)
  await checkpoint(3, 3)
  const [, ...reads] = await Promise.all([action(full, 'complete'), ...Array.from({length: 12}, () => snapshot())])
  for (const view of reads) {
    assert(['3','4'].includes(view.revision))
    assert.equal(task(view, wait).status, view.revision === '3' ? 'QUEUED' : 'RUNNING')
  }
  await checkpoint(4, 4)
}

async function blockedQueue(policy) {
  if (policy !== 'skip-best') setPolicy(policy)
  await submit('Hold', 3)
  const head = await submit('Head', 4), small = await submit('Small', 2)
  if (policy === 'strict-best') assert.equal(small.waitReason, 'HEAD_BLOCKED')
  else assert.equal(small.node, 'node-b')
  await checkpoint()
  return { head, small }
}

export async function policies() {
  for (const policy of ['skip-best','skip-first']) {
    await reset('POL-01')
    if (policy === 'skip-first') setPolicy(policy)
    await submit('Two', 2)
    assert.equal((await submit('Four', 4)).status, policy === 'skip-best' ? 'RUNNING' : 'QUEUED')
    await checkpoint()
  }
  await reset('POL-02')
  await blockedQueue('skip-best')
  await reset('POL-02..03')
  const { head, small } = await blockedQueue('strict-best')
  await action(head, 'cancel')
  assert.equal(task(await checkpoint(), small).node, 'node-b')
  await reset('POL-04')
  const held = await blockedQueue('strict-best')
  const lock = spawn('docker', ['compose','exec','-T','db','psql','-XqAt','-U','postgres','platform'])
  const ready = once(lock.stdout, 'data', { signal: AbortSignal.timeout(10000) })
  lock.stdin.write('BEGIN; SELECT id FROM cluster FOR NO KEY UPDATE;\n')
  let done
  try {
    await ready
    const cfg = spawn('docker', configure('skip-best'), { timeout: 30000 })
    done = once(cfg, 'exit')
    const until = Date.now()+10000
    while (!observe().ops.some(o => o[1] === 'PENDING')) {
      assert(Date.now() < until, 'configure did not become PENDING')
      await delay(50)
    }
    assert.equal(task(await snapshot(), held.small).waitReason, 'HEAD_BLOCKED')
  } finally { lock.stdin.end('COMMIT;\n') }
  assert.equal((await done)[0], 0)
  const moved = await checkpoint(5, 5)
  assert.equal(task(moved, held.small).node, 'node-b')
  setPolicy('strict-best')
  assert.deepEqual((await checkpoint(6, 6)).tasks, moved.tasks)
  await reset('POL-05..06')
  setPolicy('skip-most-free', undefined, true)
  setPolicy('strict-best', 'not-uuid', true)
  setPolicy('', '')
  await checkpoint(0, 0)
  const key = randomUUID()
  setPolicy('strict-best', key)
  setPolicy('strict-best', key)
  setPolicy('skip-first', key, true)
  setPolicy('skip-first')
  await checkpoint(2, 2)
  await reset('POL-07')
  setPolicy('skip-first')
  await submit('A', 2)
  setPolicy('skip-best')
  const tie = await submit('Tie', 1)
  assert.equal(slots(await checkpoint(4, 4))[0][2], tie.id)
  const replay = () => dc('exec','-T','api','platform','replay')
  const before = observe(), text = replay()
  assert.equal(text, replay())
  const runs = text.split('\n').map(s => JSON.parse(s))
  evidence('replay', runs)
  function compare(workload, idx, key, expected) {
    const actual = ['skip-best','skip-first','strict-best'].map(policy => runs.find(r => r.workload === workload && r.policy === policy).tasks[idx][key])
    assert.deepEqual(actual, expected)
  }
  compare('B1',1,'waitSeconds',[0,9,0])
  compare('B2',2,'startedAt',[2,2,10])
  compare('B3',2,'startedAt',[22,100,4])
  compare('B4',2,'waitSeconds',[8,0,8])
  assert.deepEqual(observe(), before)
}
