import { expect, test } from 'vitest'
import { deck, headline, lede, story } from './pages/FrontPage'
import { listHref, parse } from './route'

test('the headline leads with failures, then activity, then the quiet cases', () => {
  expect(headline({ COMPLETED: 40, FAILED: 1 }, 3)).toBe('1 execution failed in the last day')
  expect(headline({ COMPLETED: 40, TIMED_OUT: 2 }, 0)).toBe('2 executions failed in the last day')
  expect(headline({ COMPLETED: 40, RUNNING: 3 }, 3)).toBe('3 running, nothing failed')
  expect(headline({}, 0)).toBe('A quiet day: nothing ran')
  expect(headline({ COMPLETED: 1 }, 0)).toBe('1 execution completed, none failed')
})

test('the lede states the day in a sentence', () => {
  expect(lede({ COMPLETED: 9, FAILED: 1, CANCELLED: 1, RUNNING: 1 }, 1, 2)).toBe(
    'In the last 24 hours Chronos started 12 executions: 9 completed, 1 failed and 1 was cancelled. 1 is running now, on 2 live workers.',
  )
})

test('routes: front page at #/, list with filters at #/executions', () => {
  expect(parse('#/')).toEqual({ page: 'front' })
  expect(parse('')).toEqual({ page: 'front' })
  expect(parse(listHref('FAILED', 'order'))).toEqual({ page: 'list', status: 'FAILED', workflow: 'order' })
  expect(parse('#/executions/18fd42e5-a02f-4d9d-9e44-f5fa0b8fd2f4')).toEqual({ page: 'execution', id: '18fd42e5-a02f-4d9d-9e44-f5fa0b8fd2f4' })
})

test('the story reports the latest failure, the newest run and who is on duty', () => {
  const now = Date.parse('2026-11-30T12:00:00Z')
  const x = (status: 'FAILED' | 'RUNNING', error?: string) => ({
    id: '18fd42e5-a02f-4d9d-9e44-f5fa0b8fd2f4', workflow: 'order', version: 2, status, error,
    created_at: '2026-11-30T11:59:50Z', updated_at: '2026-11-30T11:59:55Z',
  })
  const w = (id: string) => ({ id, queues: ['orders'], last_heartbeat: '2026-11-30T11:59:59Z', status: 'ACTIVE' })
  expect(story({ all: { COMPLETED: 40, FAILED: 1, RUNNING: 3 }, failed: [x('FAILED', 'card declined')], running: [x('RUNNING')], runningNow: 3, live: [w('w1'), w('w2')], silent: 1, now }).slice(0, 4)).toEqual([
    'In all, this server has recorded 44 executions, 40 of them completed.',
    'The most recent failure was order v2 (18fd42e5), 5.0 s ago: “card declined”.',
    '3 executions are still in progress. The newest, order 18fd42e5, started 10 s ago.',
    'w1 and w2 reported in during the last minute; 1 other worker has gone silent and is not counted.',
  ])
  expect(story({ all: {}, failed: [], running: [], runningNow: 0, live: [], silent: 0, now }).slice(0, 2)).toEqual([
    'No execution has failed on this server. Retries, where there were any, succeeded.',
    'No worker has reported in during the last minute. Queued steps will wait until one polls.',
  ])
  expect(deck({ COMPLETED: 9, FAILED: 1 }, 1)).toBe('9 completed and 1 failed since this time yesterday, with 1 worker on duty.')
})
