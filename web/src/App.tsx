import { useEffect, useState, useSyncExternalStore } from 'react'
import { maxGpuRequest, slotIsUsed } from './api'
import type { Snapshot } from './api'
import { Dashboard } from './dashboard'
import { TaskForm } from './TaskForm'
import { Operations, Resources, TaskTable, timeFormat } from './views'

const strategies: Readonly<Record<string, string>> = {
  'skip-best': '可跳过 · 最佳适配',
  'skip-first': '可跳过 · 首个适配',
  'strict-best': '严格 FIFO · 最佳适配',
}

function Overview({ snapshot }: { snapshot: Snapshot | null }) {
  let total = 0, used = 0, queued = 0, running = 0
  if (snapshot) {
    for (const { slots } of snapshot.nodes) {
      total += slots.length
      for (const slot of slots) if (slotIsUsed(slot)) used++
    }
    for (const { status } of snapshot.tasks) {
      if (status === 'QUEUED') queued++
      if (status === 'RUNNING') running++
    }
  }
  const metrics = [
    { label: 'GPU 总量', value: total, subtitle: snapshot ? `${snapshot.nodes.length} 台计算节点` : '物理槽位', tone: 'neutral' },
    { label: '已分配 GPU', value: used, subtitle: snapshot ? `${total - used} 张空闲` : '集群占卡', tone: 'violet' },
    { label: '运行任务', value: running, subtitle: '已获得所需 GPU', tone: 'green' },
    { label: '排队任务', value: queued, subtitle: '等待资源或调度顺序', tone: 'amber' },
  ]
  return (
    <section className="overview" aria-label="集群概况">
      {metrics.map(({ label, value, subtitle, tone }) => (
        <div key={label} className={`metric ${tone}`}>
          <div className="metric-label">{label}<span className="metric-mark" aria-hidden="true" /></div>
          <strong>{snapshot ? value : '—'}</strong>
          <span className="metric-note">{subtitle}</span>
        </div>
      ))}
    </section>
  )
}

export function App() {
  const [dashboard] = useState(() => new Dashboard())
  const { snapshot, history, receivedAt, sync, activities, feedback, storageWarning, writesReady, submissionsFinished } = useSyncExternalStore(
    dashboard.subscribe, dashboard.getView,
  )
  useEffect(dashboard.start, [dashboard])
  const capacity = snapshot ? maxGpuRequest(snapshot.nodes) : 0
  const submitBusy = activities.some(({ intent }) => intent.command.kind === 'submit')
  return (
    <>
      <header className="topbar">
        <div className="topbar-inner">
          <div className="brand">
            <svg className="brand-mark" viewBox="0 0 40 40" aria-hidden="true">
              <path d="M20 9l11 6v10l-11 6-11-6V15l11-6zm0 12l11-6m-11 6L9 15m11 6v10" fill="none" stroke="currentColor" strokeWidth="1.7" strokeLinejoin="round" />
              <circle cx="20" cy="21" r="2.3" fill="currentColor" />
            </svg>
            <div><strong>迷你智算平台</strong><span>GPU SCHEDULING CONSOLE</span></div>
          </div>
          <div className="topbar-status">
            <div className="policy" title={snapshot?.policy}><span>生效策略</span><strong>{snapshot ? strategies[snapshot.policy] ?? snapshot.policy : '—'}</strong></div>
            <div className="sync"><span className={`connection ${sync}`} role="status"><i />{sync === 'online' ? '已连接' : sync === 'connecting' ? '正在连接' : '同步中断'}</span>
              <span>{snapshot ? <>最近同步 <time dateTime={snapshot.serverTime}>{timeFormat.format(new Date(snapshot.serverTime))}</time></> : '尚未同步'}</span>
            </div>
          </div>
        </div>
      </header>
      <main className="shell">
        <div className="intro">
          <div><p className="eyebrow"><span /> 集群工作台</p><h1>GPU 调度控制台</h1><p className="intro-copy">提交任务、查看单节点 GPU 分配，并跟踪排队与运行状态。</p></div>
          <span className="mode">模拟占卡 <span>·</span> 不执行实际计算</span>
        </div>
        {sync === 'stale' && <p className="banner warning" role="status">{snapshot ? '暂时无法与服务同步。正在显示上次快照，操作已暂停。' : '暂时无法读取集群快照，正在尝试重新连接。'}</p>}
        {storageWarning && <p className="banner error" role="alert">{storageWarning}</p>}
        {feedback && <div className={`banner ${feedback.kind}`} role={feedback.kind === 'error' ? 'alert' : 'status'}>
          <span>{feedback.text}</span><button className="close" type="button" aria-label="关闭通知" onClick={dashboard.dismiss}>×</button>
        </div>}
        <Overview snapshot={snapshot} />
        <div className="primary-grid">
          <TaskForm key={submissionsFinished} capacity={capacity} busy={submitBusy} ready={writesReady} onSubmit={dashboard.submit} />
          <Resources nodes={snapshot?.nodes} />
        </div>
        <Operations activities={activities} snapshot={snapshot} receivedAt={receivedAt} canRetry={writesReady} onRetry={dashboard.retry} />
        <TaskTable snapshot={snapshot} history={history} receivedAt={receivedAt} activities={activities}
          canWrite={writesReady} onAction={dashboard.act} onBrowse={dashboard.browseHistory} />
        <footer className="footer"><span>迷你智算平台 · 单集群整卡调度</span><span>连接正常时，每 2 秒同步一次</span></footer>
      </main>
    </>
  )
}
