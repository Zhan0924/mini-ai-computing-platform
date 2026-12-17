import { useState } from 'react'
import type { FormEvent } from 'react'
import type { TaskInput } from './api'
import { validateDraft } from './inputs'
import type { Draft, InputErrors } from './inputs'

const emptyDraft: Draft = { name: '', gpus: '1', duration: '' }

export function TaskForm({ capacity, busy, ready, onSubmit }: {
  capacity: number
  busy: boolean
  ready: boolean
  onSubmit: (body: TaskInput) => void
}) {
  const [draft, setDraft] = useState(emptyDraft)
  const [errors, setErrors] = useState<InputErrors>({})
  function change(key: keyof Draft, value: string) {
    setDraft({ ...draft, [key]: value })
    if (errors[key]) setErrors({ ...errors, [key]: undefined })
  }
  function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    if (busy || !ready || capacity < 1) return
    const form = event.currentTarget
    const duration = form.querySelector<HTMLInputElement>('#task-duration')
    const result = validateDraft(duration?.validity.badInput ? { ...draft, duration: 'invalid' } : draft, capacity)
    setErrors(result.errors)
    if (result.input) onSubmit(result.input)
    else if (result.errors.name) form.querySelector<HTMLInputElement>('#task-name')?.focus()
    else if (result.errors.gpus) form.querySelector<HTMLInputElement>('#task-gpus')?.focus()
    else duration?.focus()
  }
  return (
    <section className="panel task-form" aria-labelledby="submit-heading">
      <header className="panel-head">
        <p className="eyebrow">任务提交</p><h2 id="submit-heading">新建任务</h2>
        <p>同一任务的所有 GPU 由一台节点提供。</p>
      </header>
      <form noValidate onSubmit={submit}>
        <fieldset disabled={busy}>
          <div className="field">
            <label htmlFor="task-name">任务名称</label>
            <input id="task-name" name="name" type="text" placeholder="例如：训练任务 A" value={draft.name} onChange={(e) => change('name', e.target.value)} required aria-invalid={!!errors.name} aria-describedby="name-hint" />
            <small id="name-hint" className={errors.name ? 'field-error' : undefined}>{errors.name ?? '1–64 个字符，可使用中文。'}</small>
          </div>
          <div className="field-pair">
            <div className="field">
              <label htmlFor="task-gpus">GPU 数量</label>
              <input id="task-gpus" name="gpus" type="number" inputMode="numeric" value={draft.gpus} onChange={(e) => change('gpus', e.target.value)} min={1} max={capacity || undefined} step={1} required aria-invalid={!!errors.gpus} aria-describedby="gpu-hint" />
              <small id="gpu-hint" className={errors.gpus ? 'field-error' : undefined}>{errors.gpus ?? (capacity ? `单节点上限 ${capacity} 张` : '尚无可用拓扑信息')}</small>
            </div>
            <div className="field">
              <label htmlFor="task-duration">运行时长（秒）</label>
              <input id="task-duration" name="durationSeconds" type="number" inputMode="numeric" placeholder="可选" value={draft.duration} onChange={(e) => change('duration', e.target.value)} min={1} max={86400} step={1} aria-invalid={!!errors.duration} aria-describedby="duration-hint" />
              <small id="duration-hint" className={errors.duration ? 'field-error' : undefined}>{errors.duration ?? '留空则手动结束'}</small>
            </div>
          </div>
        </fieldset>
        <button type="submit" className="primary-button" disabled={!ready || busy || capacity < 1}>
          <span aria-hidden="true">＋</span> 提交任务
        </button>
        <p className="form-note">{busy ? '提交意图处理中，请留意操作回执。' : '指定时长时，从实际获得 GPU 开始计时。'}</p>
      </form>
    </section>
  )
}
