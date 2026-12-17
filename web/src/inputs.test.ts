import { describe, expect, it } from 'vitest'
import { validateDraft } from './inputs'

const draft = { name: '　训练任务　', gpus: '4', duration: '30' }

describe('task input', () => {
  it.each(['0', '-1', '1.5', '9', '1e0', 'Infinity', ''])('rejects invalid requests for %s GPUs', (gpus) => {
    expect(validateDraft({ ...draft, gpus }, 8)).toMatchObject({ errors: { gpus: '请输入 1 至 8 的整数。' } })
  })

  it.each(['0', '-1', '0.5', '86401', '1e1'])('rejects invalid duration %s', (duration) => {
    expect(validateDraft({ ...draft, duration }, 8).errors.duration).toBeTruthy()
  })

  it('trims the name and counts characters rather than UTF-16 units', () => {
    const name = '🧪'.repeat(64)
    expect(validateDraft({ name: `  ${name}　`, gpus: '8', duration: '' }, 8).input).toEqual({ name, gpus: 8, durationSeconds: null })
    expect(validateDraft({ ...draft, name: `${name}🧪` }, 8).errors.name).toBeTruthy()
    expect(validateDraft({ ...draft, name: `A\u0000B` }, 8).errors.name).toBeTruthy()
    expect(validateDraft({ ...draft, name: '　 ' }, 8).errors.name).toBeTruthy()
  })
})
