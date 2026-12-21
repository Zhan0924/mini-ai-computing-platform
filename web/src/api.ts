export const API = '/api/v1'
export const TASKS = `${API}/tasks`
export const POLL_MS = 2_000

export interface Task {
  id: string
  name: string
  gpus: number
  durationSeconds: number | null
  status: string
  node: string | null
  createdAt: string
  startedAt: string | null
  deadlineAt: string | null
  finishedAt: string | null
  waitReason: string | null
}

export interface Slot {
  index: number
  taskId: string | null
  occupied?: boolean
}

export interface Node {
  name: string
  slots: Slot[]
}

interface SnapshotMetadata {
  generation: string
  revision: string
  serverTime: string
  oldestPendingAt: string | null
}

export interface HistoryPage {
  tasks: Task[]
  nextBefore: string | null
}

export interface HistoryResponse extends HistoryPage {
  generation: string
  revision: string
}

export interface Snapshot extends SnapshotMetadata {
  policy: string
  nodes: Node[]
  tasks: Task[]
  history: HistoryPage
}

export type SnapshotResponse = Snapshot | (SnapshotMetadata & { unchanged: true })

export interface TaskInput {
  name: string
  gpus: number
  durationSeconds: number | null
}

export interface ResultBody {
  task?: Task
  revision?: string
  code?: string
  requestId?: string
}

export type Receipt = { id: string; state: 'PENDING'; result: null } | {
  id: string
  state: 'APPLIED' | 'REJECTED'
  result: { statusCode: number; body: ResultBody }
}

export const statusNames: Readonly<Record<string, string>> = {
  QUEUED: '排队中', RUNNING: '运行中', COMPLETED: '已完成', CANCELED: '已取消',
}

export function resultError(status: number, { code, task, requestId }: ResultBody) {
  let message: string
  switch (code) {
    case 'TASK_NOT_FOUND': message = '未找到该任务。'; break
    case 'INVALID_TRANSITION':
      message = task ? `任务${statusNames[task.status] ?? '处于未知状态'}，无法执行该操作。` : '当前任务状态不允许该操作。'
      break
    case 'KEY_REUSED': message = '该操作编号已用于不同的请求，请重新确认操作。'; break
    case 'GENERATION_MISMATCH': message = '集群数据已重建，请同步后重新确认操作。'; break
    default:
      message = status === 400 ? '任务参数不符合服务端要求，请检查后重新提交。'
        : status === 404 ? '请求的资源不存在。'
        : status === 409 ? '操作与当前状态冲突，请查看最新任务状态。'
        : `服务端拒绝了操作（HTTP ${status}）。`
  }
  return requestId ? `${message} 请求编号：${requestId}` : message
}

export function slotIsUsed(slot: Slot) {
  return slot.taskId !== null || slot.occupied === true
}

export function maxGpuRequest(nodes: Node[]) {
  let max = 0
  for (const node of nodes) max = Math.max(max, node.slots.length)
  return max
}
