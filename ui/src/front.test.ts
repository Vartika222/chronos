import { expect, test } from 'vitest'
import { gestures, headline, lede } from './pages/FrontPage'
import { listHref, parse } from './route'

test('the headline leads with failures, then activity, then the quiet cases', () => {
  expect(headline({ COMPLETED: 40, FAILED: 1 }, 3)).toBe('1 execution failed in the last day')
  expect(headline({ COMPLETED: 40, TIMED_OUT: 2 }, 0)).toBe('2 executions failed in the last day')
  expect(headline({ COMPLETED: 40, RUNNING: 3 }, 3)).toBe('3 running, nothing failed')
  expect(headline({}, 0)).toBe('A quiet day: nothing ran')
  expect(headline({ COMPLETED: 1 }, 0)).toBe('1 execution completed, none failed')
  // worse than failed: someone must check by hand
  expect(headline({ FAILED: 3, COMPENSATION_FAILED: 1 }, 0)).toBe('1 execution could not be fully undone')
})

test('the lede states the day in a sentence', () => {
  expect(lede({ COMPLETED: 9, FAILED: 1, CANCELLED: 1, RUNNING: 1 }, 1, 2)).toBe(
    'In the last 24 hours Chronos started 12 executions: 9 completed, 1 failed and 1 was cancelled. 1 is running now, on 2 live workers.',
  )
})

test('routes: front page at #/, list with filters at #/executions', () => {
  expect(parse('#/')).toEqual({ page: 'front' })
  expect(parse('')).toEqual({ page: 'front' })
  expect(parse(listHref('FAILED', 'order'))).toEqual({ page: 'list', status: 'FAILED', workflow: 'order', before: '' })
  expect(parse('#/executions/18fd42e5-a02f-4d9d-9e44-f5fa0b8fd2f4')).toEqual({ page: 'execution', id: '18fd42e5-a02f-4d9d-9e44-f5fa0b8fd2f4' })
})

test('the lede counts runs that could not be undone', () => {
  expect(lede({ COMPLETED: 5, FAILED: 1, COMPENSATION_FAILED: 2 }, 0, 1)).toBe(
    'In the last 24 hours Chronos started 8 executions: 5 completed, 1 failed, 2 could not be fully undone and 0 were cancelled. 0 are running now, on 1 live worker.',
  )
})

test('a flick and its momentum are one gesture; the next flick or a pause starts another', () => {
  const isNew = gestures()
  const flick = (t0: number) => Array.from({ length: 60 }, (_, i) => isNew(t0 + i * 16, 160 * 0.93 ** i)).filter(Boolean).length
  expect(flick(0)).toBe(1)
  expect(flick(960)).toBe(1) // flicked again while the first was still coasting
  const stalled = Array.from({ length: 60 }, (_, i) => isNew(3000 + i * 16 + (i > 20 ? 250 : 0) + (i > 40 ? 250 : 0), 160 * 0.93 ** i))
  expect(stalled.filter(Boolean).length).toBe(1) // the page stalled twice mid-flick
  const merged = Array.from({ length: 12 }, (_, i) => isNew(5000 + i * 80, [0, 1, 2, 3, 4].reduce((d, k) => d + 160 * 0.93 ** (i * 5 + k), 0)))
  expect(merged.filter(Boolean).length).toBe(1) // five events merged into each
  const clumped = Array.from({ length: 60 }, (_, i) => isNew(6500 + Math.floor((i * 16) / 200) * 200, 160 * 0.93 ** i))
  expect(clumped.filter(Boolean).length).toBe(1) // a dozen events delivered at once, every 200 ms
  expect(isNew(8000, 4)).toBe(true) // after a pause, even a gentle one
})
