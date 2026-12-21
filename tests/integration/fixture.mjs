import assert from 'node:assert/strict'
import { execFileSync, spawnSync } from 'node:child_process'
import { randomUUID } from 'node:crypto'
import { appendFileSync, writeFileSync } from 'node:fs'
import { setTimeout as delay } from 'node:timers/promises'

const { COMPOSE_PROJECT_NAME: project, PORT, QA_PEER, QA_OUT: out } = process.env
export const base = `http://127.0.0.1:${PORT}`
export const api = '/api/v1'
export const peer = QA_PEER
const replica = `${project}-api-b`
export const docker = (...args) => execFileSync('docker', args, { encoding: 'utf8', timeout: 45000, maxBuffer: 32 << 20 }).trim()
export const dc = (...args) => docker('compose', ...args)
// No user-supplied URL or production DSN: both endpoints must belong to our throwaway stack.
assert.match(project ?? '', /^miniqa-[0-9a-f-]{36}$/)
assert.equal(dc('port', 'api', '8080'), `127.0.0.1:${PORT}`)
assert.equal(peer, `http://${docker('port', replica, '8080/tcp')}`)
assert.equal(docker('inspect', '-f', '{{index .Config.Labels "com.docker.compose.project"}}', replica), project)
const db = dc('ps', '-q', 'db')
const mounts = JSON.parse(docker('inspect', '-f', '{{json .Mounts}}', db)).filter(m => m.RW)
assert.equal(mounts.length, 1)
assert.equal(mounts[0].Type, 'volume')
assert.equal(mounts[0].Name, `${project}_pgdata`)
assert.equal(mounts[0].Destination, '/var/lib/postgresql/data')
assert.equal(docker('volume', 'inspect', '-f', '{{index .Labels "com.docker.compose.project"}}', mounts[0].Name), project)
const sql = text => docker('exec', db, 'psql', '-XqAt', '-v', 'ON_ERROR_STOP=1', '-U', 'postgres', 'platform', '-c', text)
export const evidence = (file, obj) => appendFileSync(`${out}/${file}.jsonl`, JSON.stringify({ at: new Date().toISOString(), ...obj }) + '\n')
export const snapshot = async (host = base) => {
  const response = await fetch(host + api + '/snapshot', { signal: AbortSignal.timeout(8000) })
  assert.equal(response.status, 200)
  const g = await response.json()
  verify(g)
  return g
}

export function verify(g) {
  const owners = new Map()
  for (const node of g.nodes) for (const { taskId, index } of node.slots) {
    if (taskId === null) continue
    if (!owners.has(taskId)) owners.set(taskId, [])
    owners.get(taskId).push(`${node.name}:${index}`)
  }
  for (const task of g.tasks) {
    const held = owners.get(task.id) ?? []
    assert.equal(held.length, task.status === 'RUNNING' ? task.gpus : 0)
    assert(held.every(slot => slot.startsWith(task.node + ':')))
    owners.delete(task.id)
  }
  assert.equal(owners.size, 0, 'orphan allocation')
}

let generation, label
const received = new Map(), commits = new Map()
export const headers = (key = randomUUID()) => ({
  'Content-Type': 'application/json', 'X-Cluster-Generation': generation, 'Idempotency-Key': key,
})
export async function reset(id, setup = '') {
  label = id
  generation = sql(`BEGIN; SELECT id FROM cluster FOR NO KEY UPDATE;
    TRUNCATE operations, tasks, allocations RESTART IDENTITY;
    UPDATE cluster SET generation=gen_random_uuid(), revision=0, policy='skip-best';
    ${setup}; SELECT generation FROM cluster; COMMIT`).split('\n').at(-1)
  return generation
}

export async function post(path, body, expected, { key = randomUUID(), host = base, extra = {}, pending = false } = {}) {
  const h = { ...headers(key), ...extra }
  for (const field in h) if (h[field] == null) delete h[field]
  const sent = new Date().toISOString()
  const r = await fetch(host + api + '/tasks' + path, {
    method: 'POST', headers: h, signal: AbortSignal.timeout(10000),
    body: typeof body === 'string' || Buffer.isBuffer(body) ? body : JSON.stringify(body),
  })
  const request = r.headers.get('x-request-id')
  assert(request)
  received.set(request, r.status)
  const location = r.headers.get('location')
  let status = r.status, data = status === 403 ? await r.text() : await r.json()
  if (status === 202 && !pending) {
    assert.equal(location, `${api}/operations/${data.id}`)
    const until = Date.now() + 10000
    while (Date.now() < until) {
      const o = await fetch(host + location, { signal: AbortSignal.timeout(5000) })
      assert.equal(o.status, 200)
      const receipt = await o.json()
      if (receipt.result) {
        status = receipt.result.statusCode
        data = receipt.result.body
        break
      }
      await delay(50)
    }
  }
  evidence('http', { label, sent, host, path, request, key: h['Idempotency-Key'], initial: r.status, status, location, data })
  assert([expected].flat().includes(status), `${label} ${path}: ${status} ${JSON.stringify(data)}`)
  return data
}
export const submit = async (name, gpus, options) => (await post('', { name, gpus }, 201, options)).task
export const action = (t, verb, code = 200, options) => post(`/${t.id}/${verb}`, {}, code, options)
export const slots = g => g.nodes.map(n => n.slots.map(s => s.taskId))
export const task = (g, t) => g.tasks.find(x => x.id === t.id)

// One consistent observation; compare IDs as text even above Number.MAX_SAFE_INTEGER.
export function observe() {
  const d = JSON.parse(sql(`BEGIN READ ONLY; SELECT json_build_object('generation', generation, 'revision', revision::text, 'policy', policy,
    'tasks',(SELECT coalesce(json_agg(json_build_array(id::text,status,node,gpus) ORDER BY id DESC),'[]') FROM tasks),
    'slots',(SELECT json_agg(a.task_id::text ORDER BY g.node,g.slot) FROM gpu_slots g LEFT JOIN allocations a USING(cluster_id,node,slot)),
    'ops',(SELECT coalesce(json_agg(json_build_array(id,state,result->>'statusCode',key) ORDER BY seq),'[]') FROM operations)) FROM cluster; COMMIT`))
  evidence('sql', { label, ...d })
  return d
}
export async function checkpoint(expectedOps, revision) {
  const g = await snapshot()
  const d = observe()
  evidence('snapshots', { label, g })
  assert.equal(d.generation, generation)
  assert.equal(g.generation, generation)
  assert.equal(g.revision, d.revision)
  if (revision !== undefined) assert.equal(g.revision, String(revision))
  assert.equal(g.policy, d.policy)
  assert.deepEqual(g.tasks.map(t => [t.id, t.status, t.node, t.gpus]), d.tasks)
  assert.deepEqual(slots(g).flat(), d.slots)
  if (expectedOps !== undefined) assert.equal(d.ops.length, expectedOps, label)
  for (const [id, state, status] of d.ops) {
    assert.notEqual(state, 'PENDING')
    commits.set(id, status)
  }
  return g
}

export function correlate() {
  const other = spawnSync('docker', ['logs', replica], { encoding: 'utf8', maxBuffer: 32 << 20 })
  assert.equal(other.status, 0)
  const text = [dc('logs', '--no-color', 'api', 'worker'), other.stdout, other.stderr].join('\n')
  writeFileSync(`${out}/services.log`, text)
  const counts = new Map()
  for (const line of text.split('\n')) {
    const m = line.match(/api request .*requestId=(\S+) .*status=(\d+)/) ?? line.match(/worker cycle committed .*operation=(\S+) .*result=(\d+)/)
    if (!m) continue
    const [, id, value] = m
    if (!received.has(id) && !commits.has(id)) continue
    assert.equal(value, String(received.get(id) ?? commits.get(id)))
    if (value === '403') assert.match(line, /action=cross_origin_denied .*operationId=""/)
    counts.set(id, (counts.get(id) ?? 0) + 1)
  }
  for (const id of [...received.keys(), ...commits.keys()]) assert.equal(counts.get(id), 1, `missing/duplicate log ${id}`)
  console.log(`Matched ${received.size} access logs and ${commits.size} unique commits`)
}
