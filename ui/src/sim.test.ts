import { expect, test } from 'vitest'
import { createSim, LEASE_MS } from './sim'
import { stateAt, tape } from './replay'

const T0 = Date.parse('2026-12-28T10:00:00Z')

/** Starts a run and plays it in 100 ms ticks; act is called each tick until it returns true. */
function play(act: (sim: ReturnType<typeof createSim>, id: string) => boolean | void = () => true, tick = 100) {
  const sim = createSim(() => 0.5)
  sim.advanceTo(T0)
  const id = sim.start()
  let acted = false
  for (let t = T0; t < T0 + 180_000; t += tick) {
    sim.advanceTo(t)
    acted ||= !!act(sim, id)
  }
  const r = sim.get(id)!
  expect(r.history.map((e) => e.seq)).toEqual(r.history.map((_, i) => i + 1)) // gapless
  expect(r.attempts.every((a) => a.ended_at)).toBe(true)
  expect(stateAt(tape(r.history, r.attempts), Infinity).workflow).toBe(r.execution.status) // the deck can replay it
  return { sim, id, ...r }
}
const running = (step: string) => (sim: ReturnType<typeof createSim>, id: string) =>
  sim.get(id)!.attempts.some((a) => a.step_id === step && !a.ended_at)

test('a run left alone completes, and a late tab catches up to the same result', () => {
  expect(play().execution.status).toBe('COMPLETED')
  expect(play(undefined, 60_000).history).toEqual(play().history) // however rarely it is asked
})

test('a killed worker: the lease runs out, another worker finishes, and the card is charged once', () => {
  // Kill whoever runs charge: with every worker idle, reserve and charge go to different ones, so kill until charge is lost.
  const r = play((sim, id) => {
    if (!running('charge')(sim, id) || running('reserve')(sim, id)) return false
    sim.act(id, 'kill-worker')
    return true
  })
  expect(r.execution.status).toBe('COMPLETED')
  const [first, second, ...rest] = r.attempts.filter((a) => a.step_id === 'charge')
  expect(rest).toEqual([])
  expect(first.result).toBe('LEASE_EXPIRED')
  expect(second.worker_id).not.toBe(first.worker_id)
  expect(Date.parse(second.started_at) - Date.parse(first.started_at)).toBeGreaterThanOrEqual(LEASE_MS)
  expect(r.execution.steps.find((s) => s.step_id === 'charge')!.output).toMatchObject({ payment_calls: 2, times_charged: 1, idempotency_key: `${r.id}:charge` })
})

test('failed shipping retries, then undoes charge and reserve newest first; the run can be retried once', () => {
  const r = play((sim, id) => { sim.act(id, 'fail-shipping'); return true })
  expect(r.execution).toMatchObject({ status: 'FAILED', error: 'step ship failed after 3 attempt(s): the carrier refused the parcel' })
  expect(r.history.filter((e) => e.type === 'COMPENSATION_SCHEDULED').map((e) => e.data!.step_id)).toEqual(['charge', 'reserve'])
  const retry = r.sim.act(r.id, 'retry')
  expect(r.sim.act(r.id, 'retry')).toEqual(retry)
})

test('cancel ends the run at once, undoes nothing, and nothing is written after it', () => {
  const r = play((sim, id) => running('charge')(sim, id) && !!sim.act(id, 'cancel'))
  expect(r.execution.status).toBe('CANCELLED')
  expect(r.history.at(-1)!.type).toBe('WORKFLOW_CANCELLED')
  expect(() => r.sim.act(r.id, 'kill-worker')).toThrow('already ended')
})

test('with every worker dead a run waits for one to come back', () => {
  let kills = 0
  const r = play((sim, id) => { sim.act(id, 'kill-worker'); return ++kills === 40 })
  expect(['COMPLETED', 'FAILED', 'COMPENSATION_FAILED']).toContain(r.execution.status)
})

test('if/else: a large refund waits for its approval, a small one skips it', () => {
  const run = (total: number, approve: boolean) => {
    const sim = createSim(() => 0.5)
    sim.advanceTo(T0)
    const id = sim.start('refund', { total })
    sim.advanceTo(T0 + 30_000)
    if (approve) {
      expect(sim.get(id)!.execution.status).toBe('RUNNING')
      sim.act(id, 'signals')
      sim.advanceTo(T0 + 60_000)
    }
    const r = sim.get(id)!
    expect(stateAt(tape(r.history, r.attempts), Infinity).workflow).toBe('COMPLETED')
    return Object.fromEntries(r.execution.steps.map((s) => [s.step_id, s.status]))
  }
  expect(run(500, true)).toEqual({ price: 'COMPLETED', approve: 'COMPLETED', record: 'COMPLETED', auto: 'SKIPPED', pay: 'COMPLETED' })
  expect(run(20, false)).toEqual({ price: 'COMPLETED', approve: 'SKIPPED', record: 'SKIPPED', auto: 'COMPLETED', pay: 'COMPLETED' })
})

test('a schedule starts one run per minute, one for all the minutes a tab slept through, and none once deleted', () => {
  const sim = createSim(() => 0.5)
  sim.advanceTo(T0 + 1000)
  sim.putSchedule('s', { workflow: 'refund', cron: '* * * * *', input: { total: 20 } })
  sim.advanceTo(T0 + 59_000)
  expect(sim.list()).toHaveLength(0)
  sim.advanceTo(T0 + 60_000)
  expect(sim.list()).toHaveLength(1)
  sim.advanceTo(T0 + 10 * 60_000 + 1000)
  expect(sim.list()).toHaveLength(2)
  expect(sim.schedules()[0]).toMatchObject({ last_run_id: sim.list()[0].id, next_at: new Date(T0 + 11 * 60_000).toISOString() })
  sim.deleteSchedule('s')
  sim.advanceTo(T0 + 20 * 60_000)
  expect(sim.list()).toHaveLength(2)
})
