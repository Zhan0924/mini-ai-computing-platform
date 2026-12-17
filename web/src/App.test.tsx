import '@testing-library/jest-dom/vitest'
import { act, cleanup, fireEvent, render, screen, within } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { App } from './App'
import { API, POLL_MS, TASKS } from './api'
import type { Snapshot, Task } from './api'
import { STORAGE_KEY } from './dashboard'

const generation = 'aaaaaaaa-aaaa-4aaa-aaaa-aaaaaaaaaaaa'
const replacement = 'bbbbbbbb-bbbb-4bbb-bbbb-bbbbbbbbbbbb'
const receiptId = 'cccccccc-cccc-4ccc-accc-cccccccccccc'
const receiptPath = `${API}/operations/${receiptId}`
const snapshotPath = `${API}/snapshot`
const time = '2026-01-01T12:00:00Z'
const taskId = '9223372036854775807'
const empty: Snapshot = {
  generation, revision: '9007199254740992', serverTime: time, policy: 'skip-best', oldestPendingAt: null, tasks: [],
  nodes: [
    { name: 'node-a', slots: Array.from({ length: 4 }, (_, index) => ({ index, taskId: null })) },
    { name: 'node-b', slots: Array.from({ length: 2 }, (_, index) => ({ index, taskId: null })) },
  ],
}
const running: Task = {
  id: taskId, name: '训练一号', status: 'RUNNING', gpus: 1, node: 'node-a', durationSeconds: null,
  createdAt: time, startedAt: time, deadlineAt: null, finishedAt: null, waitReason: null,
}
const completed: Task = { ...running, status: 'COMPLETED', finishedAt: time }
const updatedRevision = '9007199254740993'
const json = (body: unknown, status = 200, headers?: HeadersInit) => new Response(JSON.stringify(body), { status, headers })
const submitButton = () => screen.getByRole('button', { name: '提交任务' })
const statusBadge = () => screen.getByTestId(`task-status-${taskId}`)
const inbox = () => within(screen.getByTestId('operation-inbox'))
const fetchMock = vi.fn<(path: string, options?: RequestInit) => Promise<Response>>()

async function settle() {
  await act(async () => {})
}

async function advance(ms = POLL_MS) {
  await act(async () => { await vi.advanceTimersByTimeAsync(ms) })
}

function fill(name: string, gpus: string, duration = '') {
  fireEvent.change(screen.getByLabelText('任务名称'), { target: { value: name } })
  fireEvent.change(screen.getByLabelText('GPU 数量'), { target: { value: gpus } })
  fireEvent.change(screen.getByLabelText('运行时长（秒）'), { target: { value: duration } })
}

function pending() {
  return json({ id: receiptId, state: 'PENDING', result: null }, 202, { Location: receiptPath })
}

const posts = () => fetchMock.mock.calls.filter(([, options]) => options?.method === 'POST')

beforeEach(() => {
  vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval', 'performance'] })
  fetchMock.mockReset()
  vi.stubGlobal('fetch', fetchMock)
  window.sessionStorage.clear()
})

afterEach(() => {
  cleanup()
  vi.useRealTimers()
  vi.unstubAllGlobals()
})

describe('operation recovery', () => {
  it('persists a 202 while preventing duplicate clicks, then reloads from the receipt instead of POSTing again', async () => {
    const response = Promise.withResolvers<Response>()
    let applied = false
    fetchMock.mockImplementation(async (path) => {
      if (path === snapshotPath) return json(applied ? { ...empty, revision: updatedRevision, tasks: [running] } : empty)
      if (path === TASKS) return response.promise
      if (path === receiptPath) return json({ id: receiptId, state: 'APPLIED', result: { statusCode: 201, body: { task: running, revision: updatedRevision } } })
      throw new Error(path)
    })
    const view = render(<App />)
    await settle()
    fill('　训练一号 ', '1', '30')
    fireEvent.click(submitButton())
    fireEvent.click(submitButton())
    expect(posts()).toHaveLength(1)
    const request = posts()[0]![1]!
    const key = new Headers(request.headers).get('Idempotency-Key')
    expect(window.sessionStorage.getItem(STORAGE_KEY)).toContain(key)
    expect(JSON.parse(String(request.body))).toEqual({ name: '训练一号', gpus: 1, durationSeconds: 30 })
    await act(async () => response.resolve(pending()))
    expect(submitButton()).toBeDisabled()
    expect(inbox().getByText('已受理，等待调度服务处理')).toBeVisible()
    expect(screen.queryByTestId(`task-${taskId}`)).not.toBeInTheDocument()
    expect(window.sessionStorage.getItem(STORAGE_KEY)).toContain(receiptPath)

    view.unmount()
    applied = true
    render(<App />)
    await settle()
    expect(posts()).toHaveLength(1)
    expect(fetchMock.mock.calls.filter(([path]) => path === receiptPath)).toHaveLength(1)
    expect(statusBadge()).toHaveTextContent('运行中')
    expect(inbox().queryByText('已受理，等待调度服务处理')).not.toBeInTheDocument()
    expect(window.sessionStorage.getItem(STORAGE_KEY)).toBeNull()
  })

  it.each(['lost response', '503'] as const)('replays the original normalized request after reload when the outcome is unknown (%s)', async (failure) => {
    let storedResult = false
    fetchMock.mockImplementation(async (path) => {
      if (path === snapshotPath) return json(storedResult ? { ...empty, revision: updatedRevision, tasks: [running] } : empty)
      if (posts().length === 1) {
        if (failure === '503') return json({ code: 'STORE_UNAVAILABLE' }, 503)
        throw new TypeError('response lost')
      }
      storedResult = true
      return json({ task: running, revision: updatedRevision }, 201)
    })
    const view = render(<App />)
    await settle()
    fill(' 训练一号 ', '1')
    fireEvent.click(submitButton())
    await settle()
    expect(inbox().getByRole('button', { name: '用原请求查证' })).toBeDisabled()
    expect(screen.getByText(/正在显示上次快照/)).toBeVisible()
    view.unmount()

    render(<App />)
    await settle()
    expect(posts()).toHaveLength(2)
    const [first, second] = posts().map(([path, options]) => [path, options?.headers, options?.body])
    expect(second).toEqual(first)
    expect(statusBadge()).toHaveAttribute('data-status', 'RUNNING')
    expect(window.sessionStorage.getItem(STORAGE_KEY)).toBeNull()
  })

  it.each([false, true])('does not restore old-generation operations after reset (receipt: %s)', async (hasReceipt) => {
    let replaced = false
    fetchMock.mockImplementation(async (path) => {
      if (path === snapshotPath) return json(replaced ? { ...empty, generation: replacement, revision: '0' } : empty)
      if (hasReceipt) return pending()
      throw new TypeError('response lost')
    })
    const view = render(<App />)
    await settle()
    fill('旧任务', '2')
    fireEvent.click(submitButton())
    await settle()
    view.unmount()

    replaced = true
    render(<App />)
    await settle()
    await advance()
    expect(posts()).toHaveLength(1)
    expect(fetchMock.mock.calls.some(([path]) => path === receiptPath)).toBe(false)
    expect(screen.getByText(/旧操作不会重放/)).toBeVisible()
    expect(screen.getByTestId('task-list')).toHaveAttribute('data-generation', replacement)
    expect(window.sessionStorage.getItem(STORAGE_KEY)).toBeNull()
  })

  it('keeps a pending cancel separate from task state and waits for the final conflict', async () => {
    let resolved = false
    fetchMock.mockImplementation(async (path, options) => {
      if (options?.method === 'POST') return pending()
      if (path === snapshotPath) return json({ ...empty, tasks: [resolved ? completed : running], revision: resolved ? updatedRevision : empty.revision })
      resolved = true
      return json({ id: receiptId, state: 'REJECTED', result: { statusCode: 409, body: { code: 'INVALID_TRANSITION', task: completed, revision: updatedRevision, requestId: 'request-123' } } })
    })
    render(<App />)
    await settle()
    const row = within(screen.getByTestId(`task-${taskId}`))
    fireEvent.click(row.getByRole('button', { name: '取消' }))
    await settle()
    expect(posts()[0]?.[0]).toBe(`${TASKS}/${taskId}/cancel`)
    expect(inbox().getByText('已受理，尚未取消；以最终处理结果为准。')).toBeVisible()
    expect(row.getByRole('button', { name: '完成' })).toBeDisabled()
    expect(row.getByRole('button', { name: '取消' })).toBeDisabled()
    expect(statusBadge()).toHaveTextContent('运行中')
    await advance()
    expect(statusBadge()).toHaveTextContent('已完成')
    expect(row.queryByRole('button', { name: '取消' })).not.toBeInTheDocument()
    expect(screen.getByRole('alert')).toHaveTextContent('任务已完成，无法执行该操作。 请求编号：request-123')
    expect(window.sessionStorage.getItem(STORAGE_KEY)).toBeNull()
  })
})

describe('snapshot-driven rendering', () => {
  it('keeps snapshot requests single-flight and suppresses an earlier in-flight read after a successful write', async () => {
    const delayed = Promise.withResolvers<Response>()
    const fresh = Promise.withResolvers<Response>()
    let snapshots = 0
    fetchMock.mockImplementation(async (path) => {
      if (path !== snapshotPath) return json({ task: completed, revision: updatedRevision })
      snapshots++
      if (snapshots === 1) return json({ ...empty, tasks: [running] })
      return snapshots === 2 ? delayed.promise : fresh.promise
    })
    render(<App />)
    await settle()
    await advance(POLL_MS * 2)
    expect(snapshots).toBe(2)
    fireEvent.click(screen.getByRole('button', { name: '完成' }))
    await settle()
    expect(snapshots).toBe(2)
    await act(async () => delayed.resolve(json({ ...empty, revision: updatedRevision, tasks: [{ ...running, name: '晚到的旧请求' }] })))
    expect(snapshots).toBe(3)
    expect(screen.queryByText('晚到的旧请求')).not.toBeInTheDocument()
    await act(async () => fresh.resolve(json({ ...empty, revision: updatedRevision, tasks: [completed] })))
    expect(screen.getByTestId('task-list')).toHaveAttribute('data-revision', updatedRevision)
    expect(statusBadge()).toHaveAttribute('data-status', 'COMPLETED')
  })

  it('marks retained data stale and refreshes time and backlog even when the revision is unchanged', async () => {
    let stage = 0
    fetchMock.mockImplementation(async () => {
      stage++
      if (stage === 2) throw new TypeError('offline')
      return json({ ...empty, tasks: [running], ...(stage > 2 ? { serverTime: '2026-01-01T12:00:20Z', oldestPendingAt: time } : {}) })
    })
    render(<App />)
    await settle()
    await advance()
    expect(statusBadge()).toHaveTextContent('运行中')
    expect(screen.getByText(/正在显示上次快照/)).toBeVisible()
    expect(screen.getByRole('button', { name: '取消' })).toBeDisabled()
    await advance()
    expect(screen.getByTestId('operation-backlog')).toHaveTextContent('最老待处理操作 20 秒')
    expect(screen.getByRole('button', { name: '取消' })).toBeEnabled()
  })

  it('uses physical slots for capacity and counts redacted ownership as occupied', async () => {
    fetchMock.mockResolvedValue(json({ ...empty, nodes: [{ name: 'node-x', slots: Array.from({ length: 8 }, (_, index) => ({ index, taskId: null, occupied: index === 5 })) }] }))
    render(<App />)
    await settle()
    expect(screen.getByLabelText('GPU 数量')).toHaveAttribute('max', '8')
    expect(screen.getByTestId('slot-node-x-5')).toHaveTextContent('已占用（其他租户）')
    expect(screen.getByTestId('slot-node-x-5')).toHaveAttribute('data-task-id', '')
    expect(screen.getByTestId('slot-node-x-5')).toHaveAttribute('data-occupied', 'true')
    expect(screen.getByTestId('node-node-x')).toHaveTextContent('1 / 8 已占用')
    fill('　', '9', '1.5')
    fireEvent.click(submitButton())
    expect(screen.getByText('任务名称须为 1 至 64 个字符。')).toBeVisible()
    expect(screen.getByText('请输入 1 至 8 的整数。')).toBeVisible()
    expect(screen.getByText('运行时长须为 1 至 86400 的整数秒，或留空。')).toBeVisible()
    expect(posts()).toHaveLength(0)
  })

  it('uses the snapshot clock for deadlines and does not complete tasks locally', async () => {
    const queued: Task = { ...running, id: '31', name: '排队任务', status: 'QUEUED', node: null, startedAt: null, waitReason: 'FRAGMENTED' }
    const unknown: Task = { ...queued, id: '30', status: 'FUTURE' }
    const timed: Task = { ...running, durationSeconds: 2, deadlineAt: '2026-01-01T12:00:02Z' }
    const pendingSnapshot = Promise.withResolvers<Response>()
    fetchMock.mockResolvedValueOnce(json({ ...empty, tasks: [timed, queued, unknown] })).mockReturnValue(pendingSnapshot.promise)
    render(<App />)
    await settle()
    expect(screen.getByText('剩余 2 秒')).toBeVisible()
    expect(within(screen.getByTestId('task-31')).getByText('单节点空闲 GPU 不足')).toBeVisible()
    expect(within(screen.getByTestId('task-31')).getByRole('button', { name: '取消' })).toBeEnabled()
    expect(within(screen.getByTestId('task-31')).queryByRole('button', { name: '完成' })).not.toBeInTheDocument()
    expect(within(screen.getByTestId('task-30')).queryByRole('button')).not.toBeInTheDocument()
    await advance(3_000)
    expect(screen.getByText('已到截止时间，等待结算')).toBeVisible()
    expect(statusBadge()).toHaveTextContent('运行中')
  })
})
