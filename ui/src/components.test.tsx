import { cleanup, render, screen, within } from '@testing-library/react'
import { afterEach, expect, test } from 'vitest'
import type { Attempt } from './api'
import { AttemptTimeline } from './components/AttemptTimeline'
import { layout } from './components/DagView'
import { stepStatus } from './status'

afterEach(cleanup)

const t = (s: number) => new Date(Date.UTC(2026, 10, 30, 12, 0, s)).toISOString()
const steps = [{ id: 'validate', queue: 'orders' }, { id: 'charge', queue: 'orders', depends_on: ['validate'] }]
const attempts: Attempt[] = [
  { step_id: 'validate', attempt: 1, worker_id: 'w1', started_at: t(0), ended_at: t(1), result: 'COMPLETED' },
  { step_id: 'charge', attempt: 1, worker_id: 'w1', started_at: t(1), ended_at: t(32), result: 'LEASE_EXPIRED', error: 'lease expired' },
  { step_id: 'charge', attempt: 2, worker_id: 'w2', started_at: t(33), ended_at: t(34), result: 'FAILED', error: 'card declined' },
  { step_id: 'charge', attempt: 3, worker_id: 'w2', started_at: t(40), ended_at: null },
]

test('timeline shows every attempt with worker, result and error, retries included', () => {
  render(<AttemptTimeline steps={steps} attempts={attempts} from={t(0)} to={Date.parse(t(44))} />)
  const rows = within(screen.getByRole('table')).getAllByRole('row').slice(1)
  expect(rows).toHaveLength(4)
  expect(rows[1].textContent).toContain('w1')
  expect(rows[1].textContent).toContain('Lease expired')
  expect(rows[2].textContent).toContain('card declined')
  expect(rows[3].textContent).toContain('Running')
  // The chart draws one bar per attempt, labelled for screen readers.
  expect(screen.getByLabelText(/charge attempt 1 on w1: Lease expired, 31 s/)).toBeTruthy()
  expect(screen.getAllByRole('img')).toHaveLength(4)
})

test('timeline explains an execution no worker has picked up yet', () => {
  render(<AttemptTimeline steps={steps} attempts={[]} from={t(0)} to={Date.parse(t(1))} />)
  expect(screen.getByText(/no worker has claimed a step/)).toBeTruthy()
})

test('step status is refined by its attempts while scheduled', () => {
  const sched = { step_id: 'charge', status: 'SCHEDULED', attempt: 0, output: null }
  expect(stepStatus(undefined, [])).toBe('PENDING')
  expect(stepStatus(sched, [])).toBe('QUEUED')
  expect(stepStatus(sched, attempts.slice(1, 3))).toBe('RETRYING')
  expect(stepStatus(sched, attempts.slice(1))).toBe('RUNNING')
  expect(stepStatus({ ...sched, status: 'COMPLETED' }, attempts)).toBe('COMPLETED')
})

test('DAG layout puts each step one column after its deepest dependency', () => {
  const pos = layout([
    { id: 'a', queue: 'q' }, { id: 'b', queue: 'q', depends_on: ['a'] }, { id: 'c', queue: 'q', depends_on: ['a'] },
    { id: 'd', queue: 'q', depends_on: ['b', 'c'] }, { id: 'e', queue: 'q', depends_on: ['a', 'd'] },
  ])
  expect([pos.a.x, pos.b.x, pos.d.x, pos.e.x]).toEqual([0, 236, 472, 708])
  expect(pos.b.x).toBe(pos.c.x)
  expect(pos.b.y).toBe(-pos.c.y) // siblings centred around the row
})
