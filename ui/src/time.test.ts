import { expect, test } from 'vitest'
import { duration } from './time'

test('durations carry into the next unit instead of reading 60', () => {
  expect([999, 9_940, 9_990, 59_600, 179_700, 3_599_900].map(duration)).toEqual(['999 ms', '9.9 s', '10 s', '1 m 0 s', '3 m 0 s', '1 h 0 m'])
})
