import assert from 'node:assert/strict'
import { createRequire } from 'node:module'
import { action, api, base, checkpoint, dc, evidence, headers, post, reset, submit, task } from './fixture.mjs'

const { chromium, expect } = createRequire(new URL('../../e2e/package.json', import.meta.url))('@playwright/test')
const out = process.env.QA_OUT
const button = page => page.getByRole('button', { name: '提交任务' })
const state = (page, id, value) => expect(page.getByTestId(`task-status-${id}`)).toHaveAttribute('data-status', value, { timeout: 12000 })
async function fill(page, name, cards = 1) {
  await page.getByLabel('任务名称').fill(name)
  await page.getByLabel('GPU 数量').fill(String(cards))
  await button(page).click()
}

export async function browserCases() {
  const browser = await chromium.launch({ executablePath: process.env.QA_BROWSER })
  async function scenario(id, test, viewport = { width: 1280, height: 800 }) {
    await reset(id)
    const context = await browser.newContext({ viewport })
    const page = await context.newPage()
    const writes = []
    page.on('request', req => {
      if (req.method() === 'POST') writes.push(req.headers()['idempotency-key'])
    })
    page.on('response', r => evidence('browser', { id, path: new URL(r.url()).pathname, status: r.status(), request: r.headers()['x-request-id'] }))
    try {
      await page.goto(base)
      await expect(button(page)).toBeEnabled()
      await test(page, writes)
      console.log(id, 'PASS')
    } finally {
      await page.screenshot({ path: `${out}/${id}.png`, fullPage: true })
      await context.close()
    }
  }
  try {
    // WEB-01 is exercised by e2e/lifecycle.spec.ts before this suite.
    await scenario('WEB-02', async (p, writes) => {
      await fill(p, 'BadWeb', 5)
      await expect(p.getByLabel('GPU 数量')).toHaveAttribute('aria-invalid', 'true')
      await fill(p, '　')
      await expect(p.getByLabel('任务名称')).toHaveAttribute('aria-invalid', 'true')
      assert.equal(writes.length, 0)
      await post('', { name: 'BadWeb', gpus: 5 }, 400)
      await fill(p, 'GoodWeb', 4)
      await state(p, 1, 'RUNNING')
      await checkpoint(1,1)
    })
    await scenario('WEB-03', async p => {
      const literal = "<strong data-qa='literal'>红 & 蓝</strong>"
      await fill(p, literal)
      await state(p, 1, 'RUNNING')
      await p.reload()
      await expect(p.getByTestId('task-1')).toContainText(literal)
      await expect(p.locator('[data-qa=literal]')).toHaveCount(0)
      assert.equal((await checkpoint(1,1)).tasks[0].name, literal)
    })
    await scenario('WEB-04', async (p, writes) => {
      dc('stop', 'worker')
      try {
        await fill(p, 'Hold')
        const pending = p.locator('[data-operation-id]')
        await expect(pending).toBeVisible()
        const id = await pending.getAttribute('data-operation-id')
        await p.reload()
        await expect(pending).toHaveAttribute('data-operation-id', id)
        await expect(p.getByTestId('operation-backlog')).toContainText('最老待处理操作')
      } finally { dc('start', 'worker') }
      await state(p, 1, 'RUNNING')
      assert.equal(writes.length, 1)
      await checkpoint(1,1)
    })
    for (const deferred of [false, true]) {
      await scenario(deferred ? 'WEB-05-202' : 'WEB-05', async (p, writes) => {
        let intercepted
        await p.route('**/api/v1/tasks', route => { intercepted = route }, { times: 1 })
        if (deferred) dc('stop', 'worker')
        let response
        try {
          await fill(p, 'Lost')
          await expect.poll(() => Boolean(intercepted)).toBe(true)
          response = await intercepted.fetch()
          if (deferred) assert.equal(response.status(), 202)
        } finally {
          if (deferred) dc('start', 'worker')
        }
        if (response.status() === 202) {
          const { id } = await response.json()
          const path = `${api}/operations/${id}`
          assert.equal(response.headers().location, path)
          await expect.poll(async () => {
            const receipt = await p.request.get(base + path)
            assert.equal(receipt.status(), 200)
            return (await receipt.json()).result?.statusCode
          }, { timeout: 10000 }).toBe(201)
        } else assert.equal(response.status(), 201)
        await checkpoint(1,1)
        await intercepted.abort('connectionreset')
        await expect(p.getByText('操作结果未知', { exact: true })).toBeVisible()
        await p.reload()
        await state(p, 1, 'RUNNING')
        await expect.poll(() => writes.length).toBe(2)
        assert.equal(writes[0], writes[1])
        await checkpoint(1,1)
      })
    }
    await scenario('WEB-06', async p => {
      const old = await p.request.get(base + api + '/snapshot?view=dashboard')
      assert.equal((await old.json()).revision, '0')
      await fill(p, 'New')
      await state(p, 1, 'RUNNING')
      // The next poll starts only after the stale response has been processed.
      // Hold it so it cannot silently repair a regression before the assertion.
      let delivered = false, next
      await p.route('**/api/v1/snapshot*', route => {
        if (delivered) {
          next = route
          return
        }
        delivered = true
        return route.fulfill({ response: old })
      }, { times: 2 })
      await expect.poll(() => Boolean(next), { timeout: 8000 }).toBe(true)
      try {
        assert.equal(new URL(next.request().url()).searchParams.get('since'), '1')
        await expect(p.getByTestId('task-list')).toHaveAttribute('data-revision', '1')
        await state(p, 1, 'RUNNING')
      } finally { await next.continue() }
      await checkpoint(1,1)
    })
    await scenario('WEB-07', async (p, writes) => {
      const previous = headers()['X-Cluster-Generation']
      dc('stop', 'worker')
      try {
        await fill(p, 'Old')
        await expect(p.locator('[data-operation-id]')).toBeVisible()
        await p.context().setOffline(true)
        await reset('WEB-07-new')
      } finally { dc('start', 'worker') }
      const fresh = await submit('Fresh', 1)
      await p.context().setOffline(false)
      await p.reload()
      await expect(p.getByText(/旧操作不会重放/)).toBeVisible()
      assert.equal(writes.length, 1)
      await action(fresh, 'cancel', 409, { extra: { 'X-Cluster-Generation': previous } })
      assert.equal(task(await checkpoint(1,1), fresh).status, 'RUNNING')
    })
    for (const [width,height] of [[1280,800],[390,844]]) {
      await scenario(`WEB-08-${width}`, async p => {
        const a = await submit('A', 1)
        await state(p, a.id, 'RUNNING')
        const cancel = p.getByTestId(`task-${a.id}`).getByRole('button', { name: '取消' })
        await cancel.click({ trial: true })
        await p.context().setOffline(true)
        await expect(cancel).toBeDisabled({ timeout: 12000 })
        await action(a, 'cancel')
        await state(p, a.id, 'RUNNING')
        await p.context().setOffline(false)
        await state(p, a.id, 'CANCELED')
        await checkpoint(2,2)
      }, { width, height })
    }
    await scenario('CLK-05', async (p, writes) => {
      const since = new Date().toISOString()
      await post('', { name: 'Clock', gpus: 1, durationSeconds: 60 }, 201)
      await state(p, 1, 'RUNNING')
      for (const delta of [3600000,-3600000]) {
        await p.clock.setFixedTime(new Date(Date.now()+delta))
        await p.reload()
        await state(p, 1, 'RUNNING')
        const g = await checkpoint(1,1)
        const seconds = (Date.parse(g.tasks[0].deadlineAt)-Date.parse(g.serverTime))/1000
        const note = await p.locator('.deadline-note').innerText()
        assert.match(note, /剩余/)
        const parts = note.match(/\d+/g).map(Number)
        assert(Math.abs(parts.reduce((sum,n) => 60*sum+n, 0) - seconds) < 4, note)
      }
      await expect(p.getByTestId('task-status-1')).toHaveAttribute('data-status', 'COMPLETED', { timeout: 70000 })
      const finished = (await checkpoint(1, 2)).tasks[0]
      assert.equal(finished.finishedAt, finished.deadlineAt)
      assert.equal(writes.length, 0)
      const logs = dc('logs', '--no-color', '--since', since, 'worker')
      assert.equal(logs.match(/worker cycle committed .*revision=2 .*expired=1\b/g)?.length, 1)
    })
    await reset('RES-05', `INSERT INTO nodes VALUES('local','node-c');
      INSERT INTO gpu_slots SELECT 'local','node-a',generate_series(4,7);
      INSERT INTO gpu_slots VALUES('local','node-b',2),('local','node-c',0)`)
    const p = await browser.newPage()
    await p.goto(base)
    await expect(p.getByLabel('GPU 数量')).toHaveAttribute('max', '8')
    assert.equal((await submit('Big',8)).node,'node-a')
    await post('', { name:'Bad', gpus:9 }, 400)
    assert.equal((await submit('One',1)).node,'node-c')
    await checkpoint(2,2)
    await reset('restored', `DELETE FROM gpu_slots WHERE node='node-c' OR (node='node-a' AND slot>=4) OR (node='node-b' AND slot>=2); DELETE FROM nodes WHERE name='node-c'`)
  } finally { await browser.close() }
}
