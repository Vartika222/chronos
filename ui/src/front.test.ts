import { expect, test } from 'vitest'
import { deck, headline, lede } from './pages/FrontPage'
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

test('the deck line summarises the day', () => {
  expect(deck({ COMPLETED: 9, FAILED: 1 }, 1)).toBe('9 completed and 1 failed since this time yesterday, with 1 worker on duty.')
})
