import { cleanup, render, screen, within } from '@testing-library/react'
import { afterEach, expect, test } from 'vitest'
import { cancellable, isTerminal, type Attempt } from './api'
import { AttemptTimeline } from './components/AttemptTimeline'
import { layout } from './components/DagView'
import { HistoryLog } from './components/HistoryLog'
import { EXEC_FILTERS, statusInfo, stepStatus } from './status'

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

test('undo steps get their own timeline rows after the workflow steps, newest first', () => {
  const undo: Attempt[] = [
    ...attempts.slice(0, 2),
    { step_id: 'charge:compensate', attempt: 1, worker_id: 'w2', started_at: t(35), ended_at: t(36), result: 'COMPLETED' },
    { step_id: 'validate:compensate', attempt: 1, worker_id: 'w2', started_at: t(36), ended_at: t(37), result: 'FAILED', error: 'gave up' },
  ]
  render(<AttemptTimeline steps={steps} attempts={undo} from={t(0)} to={Date.parse(t(40))} />)
  const labels = [...document.querySelectorAll('.gantt-label')].map((e) => e.textContent)
  expect(labels).toEqual(['validate', 'charge', 'charge:compensate', 'validate:compensate'])
})

test('compensating is live and cannot be cancelled; compensation failed is final and critical', () => {
  expect(isTerminal('COMPENSATING')).toBe(false)
  expect(cancellable('COMPENSATING')).toBe(false)
  expect(cancellable('RUNNING')).toBe(true)
  expect(isTerminal('COMPENSATION_FAILED')).toBe(true)
  expect(statusInfo('COMPENSATION_FAILED')).toMatchObject({ label: 'Compensation failed', tone: 'critical' })
  expect(EXEC_FILTERS).toHaveLength(7)
})

test('history shows a compensation’s reason, its end status and the undo activity', () => {
  render(
    <HistoryLog
      events={[
        { seq: 6, type: 'WORKFLOW_COMPENSATING', data: { reason: 'step charge failed', then: 'TIMED_OUT' }, at: t(2) },
        { seq: 7, type: 'COMPENSATION_SCHEDULED', data: { step_id: 'charge:compensate', activity: 'refund' }, at: t(2) },
        { seq: 9, type: 'WORKFLOW_COMPENSATION_FAILED', data: { reason: 'undo of charge gave up' }, at: t(4) },
      ]}
    />,
  )
  const items = screen.getAllByRole('listitem')
  expect(items[0].textContent).toContain('then timed out')
  expect(items[0].textContent).toContain('step charge failed')
  expect(items[0].dataset.undo).toBe('true')
  expect(items[1].textContent).toContain('refund')
  expect(items[2].dataset.bad).toBe('true')
  expect(items[2].textContent).toContain('undo of charge gave up')
})
