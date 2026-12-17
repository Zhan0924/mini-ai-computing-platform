import { useEffect, useState } from 'react'
import { slotIsUsed, statusNames } from './api'
import type { Node, Snapshot, Task } from './api'
import type { Activity } from './dashboard'

export const timeFormat = new Intl.DateTimeFormat('zh-CN', { hour: '2-digit', minute: '2-digit', second: '2-digit', hourCycle: 'h23' })
const dateFormat = new Intl.DateTimeFormat('zh-CN', {
  year: 'numeric', month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', second: '2-digit', hourCycle: 'h23',
})
const reasons: Readonly<Record<string, string>> = {
  CAPACITY: '空闲 GPU 总量不足', FRAGMENTED: '单节点空闲 GPU 不足', HEAD_BLOCKED: '前序任务阻塞',
  NO_ELIGIBLE_NODE: '暂无符合条件的节点',
}

function useServerClock(serverTime: string, receivedAt: number, active: boolean) {
  const [now, setNow] = useState(() => performance.now())
  useEffect(() => {
    if (!active) return
    const timer = window.setInterval(() => setNow(performance.now()), 1_000)
    return () => window.clearInterval(timer)
  }, [active])
  return Date.parse(serverTime) + Math.max(0, now - receivedAt)
}

function age(seconds: number) {
  if (seconds < 60) return `${seconds} 秒`
  if (seconds < 3600) return `${Math.floor(seconds / 60)} 分 ${seconds % 60} 秒`
  return `${Math.floor(seconds / 3600)} 小时 ${Math.floor(seconds / 60) % 60} 分`
}

export function Resources({ nodes }: { nodes?: Node[] }) {
  return (
    <section className="panel resources" aria-labelledby="resources-heading" data-testid="resource-list">
      <header className="panel-head resources-head">
        <div><p className="eyebrow">分配状态</p><h2 id="resources-heading">GPU 节点</h2></div>
        <span className="resource-legend"><i className="legend-free" />空闲<i className="legend-used" />已占用</span>
      </header>
      <div className="nodes">
        {!nodes?.length && <p className="empty">{nodes ? '集群目前没有可展示的节点。' : '正在等待节点快照。'}</p>}
        {nodes?.map(({ name, slots }) => {
          const used = slots.reduce((count, slot) => count + Number(slotIsUsed(slot)), 0)
          return (
            <section className="node-card" key={name} data-testid={`node-${name}`}>
              <div className="node-head"><h3><span className="node-icon" aria-hidden="true">▤</span>{name}</h3><span className="node-count"><strong>{used}</strong> / {slots.length} 已占用</span></div>
              <div className="node-meter" aria-hidden="true"><span style={{ width: `${slots.length ? (used / slots.length) * 100 : 0}%` }} /></div>
              {slots.length ? <ul className="slots" aria-label={`${name} GPU 槽位`}>
                {slots.map((slot) => {
                  const occupied = slotIsUsed(slot)
                  return <li key={slot.index} className={`slot ${occupied ? 'used' : 'free'}`} data-testid={`slot-${name}-${slot.index}`} data-task-id={slot.taskId ?? ''} data-occupied={occupied}>
                    <span className="slot-label"><i aria-hidden="true" />GPU {slot.index}</span>
                    <strong>{slot.taskId !== null ? `任务 #${slot.taskId}` : occupied ? '已占用（其他租户）' : '空闲'}</strong>
                  </li>
                })}
              </ul> : <p className="node-empty">暂无 GPU 槽位</p>}
            </section>
          )
        })}
      </div>
    </section>
  )
}

export function Operations({ activities, snapshot, receivedAt, canRetry, onRetry }: {
  activities: Activity[]
  snapshot: Snapshot | null
  receivedAt: number
  canRetry: boolean
  onRetry: (key: string) => void
}) {
  const oldest = snapshot?.oldestPendingAt
  const now = useServerClock(snapshot?.serverTime ?? '', receivedAt, !!oldest)
  return (
    <section className="panel operations" data-testid="operation-inbox" aria-labelledby="operations-heading">
      <header className="operations-head">
        <div className="operation-heading"><span className="receipt-icon" aria-hidden="true">▤</span><div><h2 id="operations-heading">操作回执</h2><p>已受理的操作尚未裁决，不等同于任务排队。</p></div></div>
        <div className="backlog" data-testid="operation-backlog">{oldest ? <>最老待处理操作 <strong>{age(Math.max(0, Math.floor((now - Date.parse(oldest)) / 1000)))}</strong></> : snapshot ? '无服务端待处理操作' : '等待集群同步'}</div>
      </header>
      {!!activities.length && <ul className="operation-list">
        {activities.map(({ intent, phase, message }) => {
          const { command } = intent
          const title = command.kind === 'submit' ? `提交「${command.body.name}」 · ${command.body.gpus} 张 GPU`
            : `${command.kind === 'complete' ? '完成' : '取消'}任务 #${command.target}`
          const status = phase === 'pending' ? '已受理，等待调度服务处理' : phase === 'recovering' ? '正在恢复，等待集群同步'
            : phase === 'uncertain' ? '操作结果未知' : '正在发送操作'
          return <li key={intent.key} data-testid={`operation-${intent.key}`} data-operation-id={intent.location?.split('/').at(-1)}>
            <div><strong className="operation-title">{title}</strong><span className="operation-phase" role="status">{status}</span>
              {phase === 'pending' && command.kind === 'cancel' && <p>已受理，尚未取消；以最终处理结果为准。</p>}
              {message && <p>{message}</p>}
            </div>
            {phase === 'uncertain' && <button className="secondary-button" type="button" disabled={!canRetry} onClick={() => onRetry(intent.key)}>用原请求查证</button>}
          </li>
        })}
      </ul>}
    </section>
  )
}

function TaskTime({ value }: { value: string | null }) {
  return value ? <time className="stamp" dateTime={value} title={value}>{dateFormat.format(new Date(value))}</time> : <span className="muted">—</span>
}

function Deadline({ task, receivedAt, serverTime }: { task: Task; receivedAt: number; serverTime: string }) {
  const active = task.status === 'RUNNING' && task.deadlineAt !== null
  const now = useServerClock(serverTime, receivedAt, active)
  const remaining = active ? Math.max(0, Math.ceil((Date.parse(task.deadlineAt!) - now) / 1000)) : 0
  return <><TaskTime value={task.deadlineAt} />{active && <span className="deadline-note">{remaining ? `剩余 ${age(remaining)}` : '已到截止时间，等待结算'}</span>}</>
}

export function TaskTable({ snapshot, receivedAt, activities, canWrite, onAction }: {
  snapshot: Snapshot | null
  receivedAt: number
  activities: Activity[]
  canWrite: boolean
  onAction: (target: string, kind: 'complete' | 'cancel') => void
}) {
  const busy = new Set<string>()
  for (const { intent: { command } } of activities) if (command.kind !== 'submit') busy.add(command.target)
  return (
    <section className="panel tasks" data-testid="task-list" data-generation={snapshot?.generation} data-revision={snapshot?.revision} aria-labelledby="tasks-heading">
      <header className="panel-head table-head"><div><p className="eyebrow">任务与历史</p><h2 id="tasks-heading">任务列表</h2></div>
        {snapshot && <span className="revision" title={`快照版本 ${snapshot.revision}`}>{snapshot.tasks.length} 个任务 · v{snapshot.revision}</span>}
      </header>
      {snapshot?.tasks.length ? <div className="table-scroll"><table role="table">
        <thead role="rowgroup"><tr role="row">
          {['ID', '任务名称', '状态', 'GPU', '节点', '等待原因', '开始时间', '截止时间', '结束时间', '操作'].map((label) => <th role="columnheader" scope="col" key={label}>{label}</th>)}
        </tr></thead>
        <tbody role="rowgroup">
          {snapshot.tasks.map((task) => {
            const disabled = !canWrite || busy.has(task.id)
            const running = task.status === 'RUNNING'
            const actionable = running || task.status === 'QUEUED'
            return <tr role="row" key={task.id} data-testid={`task-${task.id}`}>
              <td role="cell" data-label="ID" className="task-id">#{task.id}</td>
              <td role="cell" data-label="任务名称" className="task-name">{task.name}</td>
              <td role="cell" data-label="状态"><span className={`task-status ${task.status.toLowerCase()}`} data-testid={`task-status-${task.id}`} data-status={task.status}>
                <i aria-hidden="true" />{statusNames[task.status] ?? `未知状态（${task.status}）`}
              </span></td>
              <td role="cell" data-label="GPU">{task.gpus}</td>
              <td role="cell" data-label="节点"><span className="node-name">{task.node ?? '—'}</span></td>
              <td role="cell" data-label="等待原因" data-wait-reason={task.waitReason ?? undefined}><span title={task.waitReason ?? undefined}>{task.waitReason ? reasons[task.waitReason] ?? task.waitReason : '—'}</span></td>
              <td role="cell" data-label="开始时间"><TaskTime value={task.startedAt} /></td>
              <td role="cell" data-label="截止时间"><Deadline task={task} serverTime={snapshot.serverTime} receivedAt={receivedAt} /></td>
              <td role="cell" data-label="结束时间"><TaskTime value={task.finishedAt} /></td>
              <td role="cell" data-label="操作"><div className="row-actions">
                {running && <button type="button" className="secondary-button finish" disabled={disabled} onClick={() => onAction(task.id, 'complete')}>完成</button>}
                {actionable && <button type="button" className="secondary-button cancel" disabled={disabled} onClick={() => onAction(task.id, 'cancel')}>取消</button>}
                {!actionable && <span className="muted">—</span>}
              </div></td>
            </tr>
          })}
        </tbody>
      </table></div> : <div className="empty tasks-empty"><span className="empty-icon" aria-hidden="true">▤</span><strong>{snapshot ? '还没有任务' : '等待任务快照'}</strong><p>{snapshot ? '新建任务后，可在此查看排队、分配与结束状态。' : '连接后会显示集群中的任务。'}</p></div>}
    </section>
  )
}
