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
const snapshotPath = `${API}/snapshot?view=dashboard`
const isSnapshot = (path: string) => path === snapshotPath || path.startsWith(`${snapshotPath}&`)
const historyPath = (before: string) => `${API}/history?before=${before}&generation=${generation}`
const time = '2026-01-01T12:00:00Z'
const taskId = '9223372036854775807'
const empty: Snapshot = {
  generation, revision: '9007199254740992', serverTime: time, policy: 'skip-best', oldestPendingAt: null, tasks: [],
  history: { tasks: [], nextBefore: null },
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
const terminal = (id: string, name: string): Task => ({ ...completed, id, name })
const updatedRevision = '9007199254740993'
const json = (body: unknown, status = 200, headers?: HeadersInit) => new Response(JSON.stringify(body), { status, headers })
const submitButton = () => screen.getByRole('button', { name: '提交任务' })
const statusBadge = () => screen.getByTestId(`task-status-${taskId}`)
const inbox = () => within(screen.getByTestId('operation-inbox'))
const history = () => within(screen.getByTestId('task-history'))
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
      if (isSnapshot(path)) return json(applied ? { ...empty, revision: updatedRevision, tasks: [running] } : empty)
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
      if (isSnapshot(path)) return json(storedResult ? { ...empty, revision: updatedRevision, tasks: [running] } : empty)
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
      if (isSnapshot(path)) return json(replaced ? { ...empty, generation: replacement, revision: '0' } : empty)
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
      if (isSnapshot(path)) return json(resolved
        ? { ...empty, history: { tasks: [completed], nextBefore: null }, revision: updatedRevision }
        : { ...empty, tasks: [running] })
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
    expect(within(history().getByTestId(`task-${taskId}`)).queryByRole('button')).not.toBeInTheDocument()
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
      if (!isSnapshot(path)) return json({ task: completed, revision: updatedRevision })
      snapshots++
      if (snapshots === 1) return json({ ...empty, tasks: [running] })
      if (snapshots === 2) return delayed.promise
      if (snapshots === 3) return json({ unchanged: true, generation, revision: empty.revision, serverTime: time, oldestPendingAt: null })
      return fresh.promise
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
    expect(fetchMock.mock.lastCall?.[0]).toBe(`${snapshotPath}&generation=${generation}&since=${empty.revision}`)
    expect(screen.queryByText('晚到的旧请求')).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: '取消' })).toBeDisabled()
    expect(statusBadge()).toHaveAttribute('data-status', 'RUNNING')
    await advance()
    await act(async () => fresh.resolve(json({ ...empty, revision: updatedRevision, history: { tasks: [completed], nextBefore: null } })))
    expect(screen.getByTestId('task-list')).toHaveAttribute('data-revision', updatedRevision)
    expect(statusBadge()).toHaveAttribute('data-status', 'COMPLETED')
  })

  it('recovers from offline with an array-free delta, updating the task clock and backlog without replacing rows', async () => {
    const timed = { ...running, durationSeconds: 30, deadlineAt: '2026-01-01T12:00:30Z' }
    const before = terminal('8', '已有历史')
    fetchMock.mockResolvedValueOnce(json({ ...empty, tasks: [timed], history: { tasks: [before], nextBefore: null } }))
      .mockRejectedValueOnce(new TypeError('offline'))
      .mockResolvedValueOnce(json({ unchanged: true, generation, revision: empty.revision, serverTime: '2026-01-01T12:00:20Z', oldestPendingAt: time }))
      .mockResolvedValueOnce(json({ unchanged: true, generation, revision: empty.revision, serverTime: '2026-01-01T12:00:26Z', oldestPendingAt: null }))
    render(<App />)
    await settle()
    expect(fetchMock.mock.calls[0]?.[0]).toBe(snapshotPath)
    await advance()
    expect(fetchMock.mock.lastCall?.[0]).toBe(`${snapshotPath}&generation=${generation}&since=${empty.revision}`)
    expect(statusBadge()).toHaveTextContent('运行中')
    expect(screen.getByText(/正在显示上次快照/)).toBeVisible()
    expect(screen.getByRole('button', { name: '取消' })).toBeDisabled()
    await advance()
    expect(screen.getByTestId('operation-backlog')).toHaveTextContent('最老待处理操作 20 秒')
    expect(screen.getByText('剩余 10 秒')).toBeVisible()
    expect(history().getByText('已有历史')).toBeVisible()
    expect(screen.getByRole('button', { name: '取消' })).toBeEnabled()
    await advance()
    expect(screen.getByTestId('operation-backlog')).toHaveTextContent('无服务端待处理操作')
    expect(screen.getByText('剩余 4 秒')).toBeVisible()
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

describe('cursor-paged history', () => {
  it('uses exact large cursors, preserves older pages on poll, and fetches only the selected older page', async () => {
    const first = terminal('9007199254740995', '原最新一页')
    const second = terminal('9007199254740994', '较早一页')
    const third = terminal('9007199254740993', '最早一页')
    const latest = terminal('9007199254740996', '刷新后的最新一页')
    let refreshed = false
    fetchMock.mockImplementation(async (path) => {
      if (isSnapshot(path)) return json({
        ...empty, tasks: [running], revision: refreshed ? updatedRevision : empty.revision,
        history: { tasks: refreshed ? [latest] : [first], nextBefore: refreshed ? latest.id : first.id },
      })
      if (path === historyPath(first.id)) return json({ generation, revision: empty.revision, tasks: [second], nextBefore: second.id })
      if (path === historyPath(second.id)) return json({ generation, revision: updatedRevision, tasks: [third], nextBefore: null })
      throw new Error(path)
    })
    render(<App />)
    await settle()
    expect(history().getByText(first.name)).toBeVisible()
    expect(history().queryByText(second.name)).not.toBeInTheDocument()
    expect(history().getByRole('button', { name: '上一页' })).toHaveAttribute('aria-disabled', 'true')

    fireEvent.click(history().getByRole('button', { name: '下一页' }))
    await settle()
    expect(history().getByText(second.name)).toBeVisible()
    expect(history().queryByText(first.name)).not.toBeInTheDocument()
    expect(statusBadge()).toHaveTextContent('运行中')

    refreshed = true
    await advance()
    expect(history().getByText(second.name)).toBeVisible()
    expect(history().queryByText(latest.name)).not.toBeInTheDocument()
    fireEvent.click(history().getByRole('button', { name: '下一页' }))
    await settle()
    expect(history().getByText(third.name)).toBeVisible()
    expect(history().getByRole('button', { name: '下一页' })).toHaveAttribute('aria-disabled', 'true')

    fireEvent.click(history().getByRole('button', { name: '上一页' }))
    await settle()
    expect(history().getByText(second.name)).toBeVisible()
    fireEvent.click(history().getByRole('button', { name: '回到最新' }))
    expect(history().getByText(latest.name)).toBeVisible()
    expect(history().queryByText(second.name)).not.toBeInTheDocument()
    expect(fetchMock.mock.calls.map(([path]) => path).filter((path) => !isSnapshot(path)))
      .toEqual([historyPath(first.id), historyPath(second.id), historyPath(first.id)])
  })

  it('retains the latest page on a history error and lets the user retry or cancel an in-flight retry', async () => {
    const first = terminal('12', '最新任务')
    const older = terminal('11', '迟到的旧页')
    const late = Promise.withResolvers<Response>()
    fetchMock.mockResolvedValueOnce(json({ ...empty, history: { tasks: [first], nextBefore: first.id } }))
      .mockResolvedValueOnce(json({ code: 'STORE_UNAVAILABLE' }, 503))
      .mockReturnValueOnce(late.promise)
    render(<App />)
    await settle()
    fireEvent.click(history().getByRole('button', { name: '下一页' }))
    await settle()
    expect(history().getByRole('alert')).toHaveTextContent('已保留当前页')
    expect(history().getByText(first.name)).toBeVisible()

    fireEvent.click(history().getByRole('button', { name: '下一页' }))
    expect(history().getByText('正在加载历史任务…')).toBeVisible()
    const signal = fetchMock.mock.lastCall?.[1]?.signal
    fireEvent.click(history().getByRole('button', { name: '回到最新' }))
    expect(signal?.aborted).toBe(true)
    await act(async () => late.resolve(json({ generation, revision: empty.revision, tasks: [older], nextBefore: null })))
    expect(history().queryByText(older.name)).not.toBeInTheDocument()
    expect(history().getByText(first.name)).toBeVisible()
  })

  it('drops older pages and an in-flight page when a new generation reuses task IDs', async () => {
    const first = terminal('12', '旧代最新任务')
    const older = terminal('11', '旧代历史任务')
    const reused = terminal('11', '新代同编号任务')
    const late = Promise.withResolvers<Response>()
    fetchMock.mockResolvedValueOnce(json({ ...empty, history: { tasks: [first], nextBefore: first.id } }))
      .mockResolvedValueOnce(json({ generation, revision: empty.revision, tasks: [older], nextBefore: older.id }))
      .mockReturnValueOnce(late.promise)
      .mockResolvedValueOnce(json({ ...empty, generation: replacement, revision: '0', history: { tasks: [reused], nextBefore: null } }))
    render(<App />)
    await settle()
    fireEvent.click(history().getByRole('button', { name: '下一页' }))
    await settle()
    expect(history().getByText(older.name)).toBeVisible()

    fireEvent.click(history().getByRole('button', { name: '下一页' }))
    const signal = fetchMock.mock.lastCall?.[1]?.signal
    await advance()
    expect(signal?.aborted).toBe(true)
    expect(history().getByText(reused.name)).toBeVisible()
    expect(history().getByText(/第 1 页/)).toBeVisible()
    await act(async () => late.resolve(json({ generation, revision: empty.revision, tasks: [terminal('10', '迟到的旧代任务')], nextBefore: null })))
    expect(screen.queryByText(/旧代/)).not.toBeInTheDocument()
    expect(screen.getByTestId('task-11')).toHaveTextContent(reused.name)
    expect(screen.getByTestId('task-list')).toHaveAttribute('data-generation', replacement)
  })

  it('resynchronizes on a history generation conflict without re-enabling writes from the invalidated generation', async () => {
    const first = terminal('12', '旧代最新任务')
    const initial = { ...empty, tasks: [running], history: { tasks: [first], nextBefore: first.id } }
    fetchMock.mockResolvedValueOnce(json(initial))
      .mockResolvedValueOnce(json({ code: 'GENERATION_MISMATCH' }, 409))
      .mockResolvedValueOnce(json({ unchanged: true, generation, revision: empty.revision, serverTime: time, oldestPendingAt: null }))
      .mockResolvedValueOnce(json({ ...empty, generation: replacement, revision: '0' }))
    render(<App />)
    await settle()
    fireEvent.click(history().getByRole('button', { name: '下一页' }))
    await settle()
    expect(fetchMock.mock.lastCall?.[0]).toBe(`${snapshotPath}&generation=${generation}&since=${empty.revision}`)
    expect(history().queryByText(first.name)).not.toBeInTheDocument()
    expect(history().getByText('集群数据已变更，等待重新同步')).toBeVisible()
    expect(screen.getByRole('button', { name: '取消' })).toBeDisabled()
    await advance()
    expect(history().getByText('还没有已结束的任务')).toBeVisible()
    expect(submitButton()).toBeEnabled()
    expect(screen.getByTestId('task-list')).toHaveAttribute('data-generation', replacement)
  })

  it('does not render the same task in active and history while a completion is newer than the snapshot', async () => {
    const activeTask = { ...running, id: '9007199254740993' }
    const first = terminal('9007199254740994', '较新的已完成任务')
    const initial = { ...empty, tasks: [activeTask], history: { tasks: [first], nextBefore: first.id } }
    fetchMock.mockResolvedValueOnce(json(initial))
      .mockResolvedValueOnce(json({ generation, revision: updatedRevision, tasks: [{ ...completed, id: activeTask.id }], nextBefore: null }))
      .mockResolvedValueOnce(json({ ...initial, revision: updatedRevision, tasks: [] }))
    render(<App />)
    await settle()
    fireEvent.click(history().getByRole('button', { name: '下一页' }))
    await settle()
    expect(history().queryByTestId(`task-${activeTask.id}`)).not.toBeInTheDocument()
    expect(screen.getByTestId(`task-status-${activeTask.id}`)).toHaveAttribute('data-status', 'RUNNING')
    await advance()
    expect(history().getByTestId(`task-status-${activeTask.id}`)).toHaveAttribute('data-status', 'COMPLETED')
    expect(screen.getByTestId(`task-${activeTask.id}`)).toBeVisible()
  })
})
