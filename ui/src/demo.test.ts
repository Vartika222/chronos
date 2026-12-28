import { expect, test } from 'vitest'
import type { Attempt, Execution, ExecutionSummary, Workflow } from './api'
import { demo } from './demo'

test('the recording answers every request the console makes, and refuses changes to them', () => {
  const all = demo('/v1/executions?') as ExecutionSummary[]
  expect(all.length).toBeGreaterThan(5)
  expect(Date.now() - Date.parse(all[0].created_at)).toBeLessThan(86_400_000) // recent, whenever it was recorded
  for (const s of all) {
    const e = demo(`/v1/executions/${s.id}`) as Execution
    expect(e.id).toBe(s.id)
    expect((demo(`/v1/workflows/${encodeURIComponent(e.workflow)}/versions/${e.version}`) as Workflow).steps.length).toBeGreaterThan(0)
    expect(Array.isArray(demo(`/v1/executions/${s.id}/attempts`) as Attempt[])).toBe(true)
    expect(Array.isArray(demo(`/v1/executions/${s.id}/history`))).toBe(true)
  }
  const failed = demo('/v1/executions?status=FAILED&limit=1') as ExecutionSummary[]
  expect(failed.map((s) => s.status)).toEqual(['FAILED'])
  expect(Object.values(demo('/v1/executions/counts') as Record<string, number>).reduce((a, b) => a + b)).toBe(all.length)
  expect(() => demo(`/v1/executions/${failed[0].id}/retry`, { method: 'POST' })).toThrow('recording')
  expect(() => demo('/v1/executions/nope')).toThrow('Not in this demo')
})

test('a live run brings its workers without listing any twice', () => {
  demo('/v1/workflows/order/executions', { method: 'POST' })
  const ids = (demo('/v1/workers') as { id: string }[]).map((w) => w.id)
  expect(ids).toContain('w1')
  expect(new Set(ids).size).toBe(ids.length)
})
