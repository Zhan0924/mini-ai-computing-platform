import { API, POLL_MS, TASKS, resultError, statusNames } from './api'
import type { HistoryResponse, Receipt, ResultBody, Snapshot, SnapshotResponse, TaskInput } from './api'

export const STORAGE_KEY = `mini-ai-console:v1:${API}`

type Command = { kind: 'submit'; path: typeof TASKS; body: TaskInput } | {
  kind: 'complete' | 'cancel'
  target: string
  path: `${typeof TASKS}/${string}/${'complete' | 'cancel'}`
  body: Record<string, never>
}

interface Intent {
  key: string
  generation: string
  command: Command
  location?: string
}

export interface Activity {
  intent: Intent
  phase: 'recovering' | 'sending' | 'pending' | 'uncertain'
  message?: string
}

interface Feedback {
  kind: 'success' | 'warning' | 'error'
  text: string
}

export type HistoryDirection = 'newest' | 'previous' | 'next'

export interface HistoryView {
  // Keep only the displayed older page and the cursor trail. Page one always comes from the latest snapshot.
  cursors: string[]
  page: HistoryResponse | null
  status: 'idle' | 'loading' | 'error' | 'invalidated'
}

const newestHistory: HistoryView = { cursors: [], page: null, status: 'idle' }

interface View {
  snapshot: Snapshot | null
  history: HistoryView
  receivedAt: number
  sync: 'connecting' | 'online' | 'stale'
  writesReady: boolean
  activities: Activity[]
  feedback: Feedback | null
  storageWarning: string | null
  submissionsFinished: number
}

interface Polling {
  controller: AbortController
  reading: boolean
  readAgain: boolean
  fence: number
  floor: bigint
  checking: Set<string>
  blockedGeneration: string | null
}

export class Dashboard {
  private view: View = {
    snapshot: null, history: newestHistory, receivedAt: 0, sync: 'connecting', writesReady: false, activities: [],
    feedback: null, storageWarning: null, submissionsFinished: 0,
  }
  private listeners = new Set<() => void>()
  private polling: Polling | null = null
  private historyRequest: AbortController | null = null
  private storageReadable = true

  subscribe = (listener: () => void) => {
    this.listeners.add(listener)
    return () => this.listeners.delete(listener)
  }

  getView = () => this.view

  private update(patch: Partial<View>) {
    this.view = { ...this.view, ...patch }
    this.listeners.forEach((listener) => listener())
  }

  start = () => {
    const polling: Polling = {
      controller: new AbortController(), reading: false, readAgain: false, fence: 0,
      floor: BigInt(this.view.snapshot?.revision ?? '0'), checking: new Set(), blockedGeneration: null,
    }
    this.polling = polling
    this.storageReadable = true
    try {
      const raw = window.sessionStorage.getItem(STORAGE_KEY)
      const saved = raw ? JSON.parse(raw) as { scope: string; intents: Intent[] } : null
      const activities: Activity[] = saved?.scope === API
        ? saved.intents.map((intent) => ({ intent, phase: 'recovering' })) : []
      this.update({ sync: 'connecting', writesReady: false, activities, storageWarning: null })
    } catch {
      this.storageReadable = false
      this.update({ storageWarning: '无法读取当前标签页的会话存储，已暂停写入以保护待恢复操作。' })
    }
    void this.refresh(polling)
    const timer = window.setInterval(() => {
      void this.refresh(polling)
      for (const activity of this.view.activities) {
        if (activity.intent.location && activity.phase !== 'recovering') void this.checkReceipt(polling, activity.intent)
      }
    }, POLL_MS)
    return () => {
      polling.controller.abort()
      window.clearInterval(timer)
      if (this.polling === polling) {
        this.polling = null
        this.cancelHistoryRequest()
      }
    }
  }

  dismiss = () => this.update({ feedback: null })

  browseHistory = (direction: HistoryDirection) => {
    const polling = this.polling
    const { snapshot, history } = this.view
    if (!polling || !snapshot || history.status === 'invalidated') return

    if (direction === 'newest') {
      if (history !== newestHistory) {
        this.cancelHistoryRequest()
        this.update({ history: newestHistory })
      }
      return
    }
    if (history.status === 'loading') return
    if (direction === 'previous') {
      if (history.cursors.length === 1) this.update({ history: newestHistory })
      if (history.cursors.length > 1) void this.loadHistory(polling, snapshot.generation, history.cursors.slice(0, -1))
    } else {
      const next = (history.page ?? snapshot.history).nextBefore
      if (next !== null) void this.loadHistory(polling, snapshot.generation, [...history.cursors, next])
    }
  }

  submit = (body: TaskInput) => this.begin({ kind: 'submit', path: TASKS, body })

  act = (target: string, kind: 'complete' | 'cancel') => {
    const task = this.view.snapshot?.tasks.find(({ id }) => id === target)
    if (!task || (task.status !== 'RUNNING' && (task.status !== 'QUEUED' || kind !== 'cancel'))) return
    this.begin({ kind, target, path: `${TASKS}/${target}/${kind}`, body: {} })
  }

  retry = (key: string) => {
    const polling = this.polling
    const activity = this.view.activities.find(({ intent }) => intent.key === key)
    if (!polling || !this.view.writesReady || activity?.phase !== 'uncertain' || activity.intent.location) return
    void this.send(polling, activity.intent)
  }

  private begin(command: Command) {
    const polling = this.polling
    const { writesReady, snapshot, activities } = this.view
    if (!polling || !writesReady || !snapshot || activities.some(({ intent: { command: current } }) => (
      current.kind === 'submit' ? command.kind === 'submit' : command.kind !== 'submit' && current.target === command.target
    ))) return
    const intent: Intent = { key: crypto.randomUUID(), generation: snapshot.generation, command }
    const next: Activity[] = [...activities, { intent, phase: 'sending' }]
    if (!this.save(next)) return
    this.update({ activities: next, feedback: null })
    void this.send(polling, intent)
  }

  private save(activities: Activity[]) {
    if (!this.storageReadable) return false
    try {
      if (activities.length) {
        window.sessionStorage.setItem(STORAGE_KEY, JSON.stringify({ scope: API, intents: activities.map(({ intent }) => intent) }))
      } else {
        window.sessionStorage.removeItem(STORAGE_KEY)
      }
      if (this.view.storageWarning) this.update({ storageWarning: null })
      return true
    } catch {
      this.update({ storageWarning: '无法写入会话存储。未记录的新操作不会发送；已有操作请勿重复提交。' })
      return false
    }
  }

  private live(polling: Polling, intent: Intent) {
    return this.polling === polling && polling.blockedGeneration === null
      && this.view.snapshot?.generation === intent.generation
      && this.view.activities.some(({ intent: current }) => current.key === intent.key)
  }

  private async refresh(polling: Polling) {
    if (polling.reading) return
    polling.reading = true
    const fence = polling.fence
    const previous = this.view.snapshot
    const query = new URLSearchParams({ view: 'dashboard' })
    if (previous) {
      query.set('generation', previous.generation)
      query.set('since', previous.revision)
    }
    try {
      const response = await fetch(`${API}/snapshot?${query}`, { signal: requestSignal(polling), cache: 'no-store' })
      if (!response.ok) throw new Error(`snapshot ${response.status}`)
      const result: SnapshotResponse = await response.json()
      if (this.polling !== polling || fence !== polling.fence) return

      const changed = previous !== null && result.generation !== previous.generation
      const revision = BigInt(result.revision)
      if (polling.blockedGeneration === result.generation || (!changed && revision < polling.floor)) return
      let snapshot: Snapshot
      if ('unchanged' in result) {
        if (!previous || changed || result.revision !== previous.revision) throw new Error('snapshot delta has no matching base')
        snapshot = { ...previous, serverTime: result.serverTime, oldestPendingAt: result.oldestPendingAt }
      } else {
        snapshot = result
      }
      polling.floor = revision
      polling.blockedGeneration = null
      if (changed) this.cancelHistoryRequest()

      const activities = this.view.activities.filter(({ intent }) => intent.generation === snapshot.generation)
      const discarded = activities.length !== this.view.activities.length
      if (discarded) this.save(activities)
      this.update({
        snapshot, receivedAt: performance.now(), sync: 'online', writesReady: this.storageReadable, activities,
        ...(changed ? { history: newestHistory } : {}),
        ...(changed || discarded ? { feedback: { kind: 'warning', text: '检测到集群数据已重建。旧操作不会重放，请重新确认。' } } : {}),
      })
      for (const activity of activities) {
        if (activity.phase !== 'recovering') continue
        if (activity.intent.location) void this.checkReceipt(polling, activity.intent)
        else void this.send(polling, activity.intent)
      }
    } catch {
      if (this.polling === polling && fence === polling.fence) this.stale()
    } finally {
      polling.reading = false
      if (polling.readAgain && this.polling === polling) {
        polling.readAgain = false
        void this.refresh(polling)
      }
    }
  }

  private cancelHistoryRequest() {
    this.historyRequest?.abort()
    this.historyRequest = null
  }

  private blockGeneration(polling: Polling, generation: string): Partial<View> {
    polling.blockedGeneration = generation
    this.cancelHistoryRequest()
    return { history: { ...newestHistory, status: 'invalidated' }, sync: 'stale', writesReady: false }
  }

  private async loadHistory(polling: Polling, generation: string, cursors: string[]) {
    const controller = new AbortController()
    this.historyRequest = controller
    const visible = this.view.history
    this.update({ history: { ...visible, status: 'loading' } })
    const isCurrent = () => this.polling === polling && this.historyRequest === controller
    const query = new URLSearchParams({ before: cursors[cursors.length - 1]!, generation })
    try {
      const response = await fetch(`${API}/history?${query}`, { signal: requestSignal(polling, controller.signal), cache: 'no-store' })
      if (!isCurrent()) return
      if (response.status === 409) {
        this.update(this.blockGeneration(polling, generation))
        this.invalidateSnapshot(polling)
        return
      }
      if (!response.ok) throw new Error(`history ${response.status}`)
      const page: HistoryResponse = await response.json()
      if (!isCurrent()) return
      if (page.generation !== generation) throw new Error('history generation does not match request')
      this.update({ history: { cursors, page, status: 'idle' } })
    } catch {
      if (isCurrent()) this.update({ history: { ...visible, status: 'error' } })
    } finally {
      if (isCurrent()) this.historyRequest = null
    }
  }

  private stale() {
    this.update({ sync: 'stale', writesReady: false })
  }

  private invalidateSnapshot(polling: Polling) {
    polling.fence++
    if (polling.reading) polling.readAgain = true
    else void this.refresh(polling)
  }

  private activity(intent: Intent, phase: Activity['phase'], message?: string) {
    const next = this.view.activities.map((activity) => activity.intent.key === intent.key ? { intent, phase, message } : activity)
    this.update({ activities: next })
    return next
  }

  private async send(polling: Polling, intent: Intent) {
    if (!this.live(polling, intent)) return
    this.activity(intent, 'sending')
    try {
      const response = await fetch(intent.command.path, {
        method: 'POST', signal: requestSignal(polling),
        headers: {
          'Content-Type': 'application/json', 'Idempotency-Key': intent.key, 'X-Cluster-Generation': intent.generation,
        },
        body: JSON.stringify(intent.command.body),
      })
      if (response.status >= 500) throw new Error(`command ${response.status}`)
      const body: ResultBody | Receipt = await response.json()
      if (!this.live(polling, intent)) return
      if (response.status === 202) {
        const receipt = body as Receipt
        const path = `${API}/operations/${encodeURIComponent(receipt.id)}`
        // Keep receipt recovery on the same API even if a proxy rewrites Location.
        const location = response.headers.get('Location')
        this.save(this.activity({ ...intent, location: location === path ? location : path }, 'pending'))
        this.invalidateSnapshot(polling)
      } else {
        this.complete(polling, intent, response.status, body as ResultBody)
      }
    } catch {
      if (!this.live(polling, intent)) return
      this.activity(intent, 'uncertain', '操作结果未知，可能已受理。请使用原请求查证，不要重新提交。')
      this.stale()
    }
  }

  private async checkReceipt(polling: Polling, intent: Intent) {
    if (!intent.location || !this.live(polling, intent) || polling.checking.has(intent.key)) return
    polling.checking.add(intent.key)
    this.activity(intent, 'pending')
    try {
      const response = await fetch(intent.location, { signal: requestSignal(polling), cache: 'no-store' })
      if (!this.live(polling, intent)) return
      if (response.status === 404) {
        this.activity(intent, 'pending', '未查到此回执，正在核对集群数据。')
        this.invalidateSnapshot(polling)
        return
      }
      if (!response.ok) throw new Error(`receipt ${response.status}`)
      const receipt: Receipt = await response.json()
      if (!this.live(polling, intent)) return
      if (receipt.result) this.complete(polling, intent, receipt.result.statusCode, receipt.result.body)
    } catch {
      if (!this.live(polling, intent)) return
      this.activity(intent, 'pending', '暂时无法读取回执，将继续查询。')
      this.stale()
    } finally {
      polling.checking.delete(intent.key)
    }
  }

  private complete(polling: Polling, intent: Intent, status: number, body: ResultBody) {
    const ok = status >= 200 && status < 300
    const mismatch = body.code === 'GENERATION_MISMATCH'
    const blocked = mismatch ? this.blockGeneration(polling, intent.generation) : null
    if (body.revision) {
      const revision = BigInt(body.revision)
      if (revision > polling.floor) polling.floor = revision
    }
    const activities = this.view.activities.filter(({ intent: current }) => current.key !== intent.key)
    this.save(activities)
    const task = body.task
    const name = task ? `任务 #${task.id}「${task.name}」` : '操作'
    const text = ok ? `${name}${task ? statusNames[task.status] ?? '已更新' : '已处理'}。` : resultError(status, body)
    this.update({
      activities, feedback: { kind: ok ? 'success' : mismatch ? 'warning' : 'error', text },
      submissionsFinished: this.view.submissionsFinished + Number(ok && intent.command.kind === 'submit'),
      writesReady: this.view.writesReady && BigInt(this.view.snapshot!.revision) >= polling.floor,
      ...blocked,
    })
    this.invalidateSnapshot(polling)
  }
}

function requestSignal(polling: Polling, signal?: AbortSignal) {
  const signals = [polling.controller.signal, AbortSignal.timeout(8_000)]
  if (signal) signals.push(signal)
  return AbortSignal.any(signals)
}
