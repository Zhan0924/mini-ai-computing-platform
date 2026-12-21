import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import { setTimeout as delay } from 'node:timers/promises'
import { post, reset, observe, snapshot, checkpoint, base, peer, api, dc, task, action, submit, evidence } from './fixture.mjs'

const rounds = Number(process.env.QA_ROUNDS ?? 20)
assert(Number.isSafeInteger(rounds) && rounds > 0 && rounds <= 100, 'QA_ROUNDS: 1..100')

async function parallel(id, run) {
  for (let i = 1; i <= rounds; i++) {
    await reset(`${id}-${i}`)
    const hosts = i % 2 ? [base, peer] : [peer, base]
    const result = await run(hosts)
    evidence('rounds', { id, round: i, hosts, result })
  }
  console.log(`${id} ${rounds} rounds`)
}

async function pendingReplay() {
  const target = { id: '9223372036854775807' }, key = randomUUID()
  dc('stop', 'worker')
  let receipt
  try {
    for (const host of [base,peer]) {
      const r = await action(target, 'complete', 202, { key, pending: true, host })
      if (receipt) assert.equal(receipt.id, r.id)
      receipt = r
      assert.equal(r.state, 'PENDING')
    }
    assert.equal(observe().ops.length, 1)
    assert((await snapshot()).oldestPendingAt)
  } finally { dc('start', 'worker') }
  const until = Date.now()+10000
  for (;;) {
    const r = await fetch(base + api + '/operations/' + receipt.id, { signal: AbortSignal.timeout(5000) })
    const o = await r.json()
    if (o.state === 'REJECTED') {
      assert.equal(o.result.statusCode, 404)
      break
    }
    assert(Date.now() < until, 'receipt still pending')
    await delay(100)
  }
  await action(target, 'complete', 404, { key })
  await checkpoint(1, 0)
}

export async function idempotency() {
  await parallel('IDM-01', async hosts => {
    const key = randomUUID()
    const tasks = await Promise.all(Array.from({ length: 20 }, (_, i) => submit('same', 1, { key, host: hosts[i%2] })))
    for (const t of tasks) assert.deepEqual(t, tasks[0])
    assert.equal((await checkpoint(1, 1)).tasks.length, 1)
    return tasks[0].id
  })
  await reset('IDM-02')
  let key = randomUUID()
  const a = await submit('A', 1, { key })
  for (const r of [await post('', { name: 'A', gpus: 2 }, 409, { key }), await action(a, 'complete', 409, { key })]) {
    assert.equal(r.code, 'KEY_REUSED')
  }
  assert.deepEqual(await submit('A', 1, { key }), a)
  await checkpoint(1, 1)
  await reset('IDM-03')
  key = randomUUID()
  const padded = await post('', { name: '　 Same  ', gpus: 1, durationSeconds: null }, 201, { key })
  assert.deepEqual(await submit('Same', 1, { key }), padded.task)
  assert.notEqual((await submit('Same', 1)).id, padded.task.id)
  await checkpoint(2, 2)
  await reset('IDM-04')
  await pendingReplay()
  await reset('IDM-05')
  key = randomUUID()
  const old = await submit('A', 1, { key })
  await action(old, 'complete')
  assert.deepEqual(await submit('A', 1, { key }), old)
  assert.equal(task(await checkpoint(2, 2), old).status, 'COMPLETED')
  await reset('IDM-06')
  key = randomUUID()
  const full = await submit('A', 4)
  await submit('B', 2)
  const q = await submit('Q', 1)
  const rejected = await action(q, 'complete', 409, { key })
  await action(full, 'complete')
  assert.deepEqual(await action(q, 'complete', 409, { key }), rejected)
  assert.equal(task(await checkpoint(5, 4), q).status, 'RUNNING')
  await action(q, 'complete')
  await checkpoint(6, 5)
}

// Release both API clients in one tick. Every sampled response is checked for slot exclusivity.
async function race(calls) {
  const samples = []
  const pending = Promise.all(calls.map(fn => fn()))
  let done = false
  const sample = async () => {
    while (!done) {
      samples.push((await snapshot(samples.length % 2 ? peer : base)).revision)
      await delay(5)
    }
  }
  const [responses] = await Promise.all([pending.finally(() => { done = true }), sample()])
  return { responses, samples }
}

export async function concurrency() {
  await parallel('CON-01', async hosts => {
    await submit('A',4)
    await submit('B',1)
    const r = await race(Array.from({ length:32 }, (_,i) => () => submit(`Race-${i+1}`, 1, { host: hosts[i%2] })))
    const winners = r.responses.filter(t => t.status === 'RUNNING')
    assert.equal(winners.length, 1)
    assert.equal(winners[0].node, 'node-b')
    assert.equal(r.responses.filter(t => t.waitReason === 'CAPACITY').length, 31)
    assert.equal((await checkpoint(34,34)).nodes[1].slots[1].taskId, winners[0].id)
    return { winner: winners[0].name, samples: r.samples }
  })
  await parallel('CON-02', async hosts => {
    const a = await submit('A',4)
    await submit('B',2)
    const q = await submit('Q',1)
    const verbs = ['complete','cancel']
    const r = await race(verbs.map((verb,i) => () => action(a,verb,[200,409],{ host:hosts[i] })))
    assert.equal(r.responses.filter(x => x.code === 'INVALID_TRANSITION').length, 1)
    const g = await checkpoint(5,4)
    assert.equal(task(g,q).node,'node-a')
    const win = task(g,a).status === 'COMPLETED' ? 0 : 1
    await action(a,verbs[win])
    await action(a,verbs[1-win],409)
    assert.deepEqual((await checkpoint(7,4)).tasks, g.tasks)
    return { winner: verbs[win], samples:r.samples }
  })
  await parallel('CON-03', async ([first,second]) => {
    const a = await submit('A',4), b = await submit('B',2)
    const q1 = await submit('Q1',4), q2 = await submit('Q2',2)
    const r = await race([() => action(a,'complete',200,{host:first}), () => action(b,'cancel',200,{host:second})])
    const g = await checkpoint(6,6)
    assert.equal(task(g,q1).node,'node-a')
    assert.equal(task(g,q2).node,'node-b')
    return { revisions:r.responses.map(x => x.revision), samples:r.samples }
  })
  await parallel('CON-04', async ([first,second]) => {
    const a = await submit('A',4)
    await submit('B',2)
    const older = await submit('Older',4)
    const r = await race([() => action(a,'complete',200,{host:first}), () => post('',{name:'Newer',gpus:4},201,{host:second})])
    const g = await checkpoint(5,5)
    assert.equal(task(g,older).node,'node-a')
    assert.equal(task(g,r.responses[1].task).status,'QUEUED')
    return { revisions:r.responses.map(x => x.revision), samples:r.samples }
  })
}
