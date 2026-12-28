import { expect, test } from 'vitest'
import type { Attempt, HistoryEvent } from './api'
import { pause, stateAt, tape } from './replay'
import { conditionText } from './components/DagView'
import { describe as label } from './components/TapeDeck'

const t = (s: number) => new Date(Date.UTC(2026, 10, 30, 12, 0, s)).toISOString()
const ev = (seq: number, s: number, type: string, data: Record<string, unknown> | null = null): HistoryEvent => ({ seq, type, data, at: t(s) })

// validate runs on w1, which dies (lease expires 30 s later); w2 retries it and the workflow completes.
const history = [
  ev(1, 0, 'WORKFLOW_STARTED', { workflow: 'order', version: 1 }),
  ev(2, 0, 'STEP_SCHEDULED', { step_id: 'validate', queue: 'orders' }),
  ev(3, 31, 'LEASE_EXPIRED', { step_id: 'validate', attempt: 1, worker_id: 'w1', error: 'lease expired' }),
  ev(4, 33, 'STEP_COMPLETED', { step_id: 'validate', attempt: 2, worker_id: 'w2' }),
  ev(5, 33, 'WORKFLOW_COMPLETED'),
]
const attempts: Attempt[] = [
  { step_id: 'validate', attempt: 1, worker_id: 'w1', started_at: t(1), ended_at: t(31), result: 'LEASE_EXPIRED' },
  { step_id: 'validate', attempt: 2, worker_id: 'w2', started_at: t(32), ended_at: t(33), result: 'COMPLETED' },
]

test('the tape interleaves worker claims with history in time order', () => {
  const f = tape(history, attempts)
  expect(f.map((x) => x.type)).toEqual(['WORKFLOW_STARTED', 'STEP_SCHEDULED', 'ATTEMPT_STARTED', 'LEASE_EXPIRED', 'ATTEMPT_STARTED', 'STEP_COMPLETED', 'WORKFLOW_COMPLETED'])
  expect(label(f[3])).toBe('lease expired · validate · attempt 1 · w1')
  expect(label(f[2])).toBe('claimed · validate · attempt 1 · w1')
})

test('stateAt replays step and workflow status frame by frame', () => {
  const f = tape(history, attempts)
  expect(stateAt(f, 0)).toEqual({ workflow: 'PENDING', steps: {} })
  expect(stateAt(f, 2).steps.validate).toBe('QUEUED')
  expect(stateAt(f, 3).steps.validate).toBe('RUNNING')
  expect(stateAt(f, 4).steps.validate).toBe('RETRYING')
  expect(stateAt(f, 7)).toEqual({ workflow: 'COMPLETED', steps: { validate: 'COMPLETED' } })
})

test('cancelling a workflow cancels its unfinished steps', () => {
  const f = tape([...history.slice(0, 2), ev(3, 5, 'WORKFLOW_CANCELLED', { reason: 'cancelled' })], [])
  expect(stateAt(f, 3)).toEqual({ workflow: 'CANCELLED', steps: { validate: 'CANCELLED' } })
})

test('playback lingers on long real gaps, within bounds', () => {
  const f = tape(history, attempts)
  expect(pause(f, 1)).toBe(260) // same instant
  expect(pause(f, 3)).toBe(1010) // the 30 s lease gap: 260 + 30000/40
  expect(pause(f, 0)).toBe(400)
})

// charge fails; the run compensates (undoes) validate, whose undo step completes, and ends FAILED.
const compensating = [
  ev(1, 0, 'WORKFLOW_STARTED', { workflow: 'order', version: 1 }),
  ev(2, 0, 'STEP_SCHEDULED', { step_id: 'validate', queue: 'orders' }),
  ev(3, 1, 'STEP_COMPLETED', { step_id: 'validate', attempt: 1, worker_id: 'w1' }),
  ev(4, 1, 'STEP_SCHEDULED', { step_id: 'charge', queue: 'orders' }),
  ev(5, 2, 'STEP_FAILED', { step_id: 'charge', attempt: 1, worker_id: 'w1', error: 'card declined' }),
  ev(6, 2, 'WORKFLOW_COMPENSATING', { reason: 'step charge failed', then: 'FAILED' }),
  ev(7, 2, 'COMPENSATION_SCHEDULED', { step_id: 'validate:compensate', activity: 'unvalidate' }),
  ev(8, 3, 'STEP_COMPLETED', { step_id: 'validate:compensate', attempt: 1, worker_id: 'w2' }),
  ev(9, 3, 'WORKFLOW_FAILED', { reason: 'step charge failed' }),
]

test('a compensating run undoes its steps and then ends with the status it named', () => {
  const f = tape(compensating, [])
  expect(stateAt(f, 6).workflow).toBe('COMPENSATING')
  expect(label(f[5])).toBe('workflow compensating · then failed')
  expect(f[5].error).toBe('step charge failed') // reason shows where an error would
  expect(stateAt(f, 7).steps['validate:compensate']).toBe('QUEUED')
  expect(stateAt(f, 9)).toEqual({ workflow: 'FAILED', steps: { validate: 'COMPLETED', charge: 'FAILED', 'validate:compensate': 'COMPLETED' } })
})

test('a compensation scheduled under the plain step id still lands on its undo step', () => {
  const f = tape([ev(1, 0, 'WORKFLOW_COMPENSATING', { then: 'TIMED_OUT' }), ev(2, 0, 'COMPENSATION_SCHEDULED', { step_id: 'ship' })], [])
  expect(stateAt(f, 2).steps).toEqual({ 'ship:compensate': 'QUEUED' })
})

test('a branch that is not taken shows as skipped, and its condition reads as a sentence', () => {
  const f = tape([ev(1, 0, 'WORKFLOW_STARTED'), ev(2, 0, 'STEP_SKIPPED', { step_id: 'review' }), ev(3, 0, 'WORKFLOW_FAILED')], [])
  expect(stateAt(f, 3).steps.review).toBe('SKIPPED')
  expect(conditionText({ step: 'price', path: 'total', op: '>', value: 100 })).toBe('if price.total > 100')
  expect(conditionText({ path: 'vip', value: true })).toBe('if input.vip == true')
})
