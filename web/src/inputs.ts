import type { TaskInput } from './api'

export interface Draft {
  name: string
  gpus: string
  duration: string
}

export type InputErrors = Partial<Record<keyof Draft, string>>

const trim = (value: string) => value.replace(/^\p{White_Space}+|\p{White_Space}+$/gu, '')
const whole = (value: string) => /^[0-9]+$/.test(value) ? Number(value) : NaN

export function validateDraft(draft: Draft, maxGpus: number): { errors: InputErrors; input?: TaskInput } {
  const name = trim(draft.name)
  const size = [...name].length
  const gpus = whole(draft.gpus)
  const durationSeconds = draft.duration === '' ? null : whole(draft.duration)
  const errors: InputErrors = {}
  if (!size || size > 64) errors.name = '任务名称须为 1 至 64 个字符。'
  else if (/\p{Cc}/u.test(name)) errors.name = '任务名称不能包含控制字符。'
  if (!Number.isSafeInteger(gpus) || gpus < 1 || gpus > maxGpus) errors.gpus = `请输入 1 至 ${maxGpus} 的整数。`
  if (durationSeconds !== null && (!Number.isSafeInteger(durationSeconds) || durationSeconds < 1 || durationSeconds > 86400)) {
    errors.duration = '运行时长须为 1 至 86400 的整数秒，或留空。'
  }
  return Object.keys(errors).length ? { errors } : { errors, input: { name, gpus, durationSeconds } }
}
