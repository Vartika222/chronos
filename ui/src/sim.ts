// The demo's live runs: Chronos's rules for two workflows, played in the visitor's browser because the site has no server.
// It follows internal/engine (coordinator.go, conditions.go, steps.go, compensation.go, schedules.go); only the lease is shorter, so nobody waits 30 s.
import { ApiError, isTerminal, retryable, type Attempt, type Condition, type Execution, type ExecStatus, type HistoryEvent, type Schedule, type StepState, type Worker, type Workflow } from './api'
import { undoOf } from './status'

export const LEASE_MS = 6000
const MAX_ATTEMPTS = 3
const RESTART_MS = 20_000 // a killed worker comes back
const QUEUE = 'orders'

type SimStep = Workflow['steps'][number] & { compensate?: string; signal?: string; ms: number }
const ORDER: SimStep[] = [
  { id: 'validate', queue: QUEUE, ms: 2000 },
  { id: 'reserve', queue: QUEUE, depends_on: ['validate'], compensate: 'release', ms: 3000 },
  { id: 'charge', queue: QUEUE, depends_on: ['validate'], compensate: 'refund', ms: 4000 },
  { id: 'ship', queue: QUEUE, depends_on: ['reserve', 'charge'], ms: 3500 },
  { id: 'notify', queue: QUEUE, depends_on: ['ship'], ms: 2000 },
]
const OVER = { step: 'price', path: 'order.total', value: 100 }
const REFUND: SimStep[] = [
  { id: 'price', queue: QUEUE, ms: 2000 },
  { id: 'approve', type: 'signal-wait', signal: 'ok', queue: '', depends_on: ['price'], when: { ...OVER, op: '>' }, ms: 0 },
  { id: 'record', queue: QUEUE, depends_on: ['approve'], ms: 2000 },
  { id: 'auto', queue: QUEUE, depends_on: ['price'], when: { ...OVER, op: '<=' }, ms: 2000 },
  { id: 'pay', queue: QUEUE, depends_on: ['record', 'auto'], ms: 2500 },
]
interface Def { name: string; version: number; steps: SimStep[] }
const WORKFLOWS: Record<string, Def> = { order: { name: 'order', version: 2, steps: ORDER }, refund: { name: 'refund', version: 1, steps: REFUND } }

const MINUTE = 60_000, DAY = 24 * 60 * MINUTE
/** The crons the demo can have: how often, and how long after midnight UTC. */
const CRONS: Record<string, { every: number; offset: number }> = {
  '* * * * *': { every: MINUTE, offset: 0 },
  '0 9 * * *': { every: DAY, offset: 9 * 60 * MINUTE },
}
const nextTime = (cron: string, t: number) => (Math.floor((t - CRONS[cron].offset) / CRONS[cron].every) + 1) * CRONS[cron].every + CRONS[cron].offset

export type Input = Record<string, number>

interface Run {
  def: Def
  execution: Execution
  attempts: Attempt[]
  history: HistoryEvent[]
  shipFails: boolean
  killNext: boolean // no step was running when the visitor pressed kill: the next worker to claim one dies
}

export function createSim(random: () => number = Math.random) {
  const runs = new Map<string, Run>()
  const workers = ['w1', 'w2', 'w3'].map((id) => ({ id, diedAt: 0 }))
  const dead = new WeakSet<Attempt>() // open attempts whose worker died: they never report
  const charges = new Map<string, { charge_id: string; calls: number }>() // the payment provider, by idempotency key
  let timers: { at: number; fn: () => void }[] = []
  let clock = 0
  let until = 0 // the time being caught up to
  const schedules = new Map<string, Schedule & { input: Input }>()

  const later = (ms: number, fn: () => void) => timers.push({ at: clock + ms, fn })
  const iso = () => new Date(clock).toISOString()
  const stateOf = (r: Run, id: string) => r.execution.steps.find((s) => s.step_id === id)!
  const openAttempts = (r: Run) => r.attempts.filter((a) => !a.ended_at)

  /** Plays everything due up to now, in order, so a tab that was in the background catches up. */
  function advanceTo(now: number) {
    until = now
    for (;;) {
      const next = timers.reduce<(typeof timers)[number] | null>((a, b) => (b.at <= now && (!a || b.at < a.at) ? b : a), null)
      if (!next) break
      timers = timers.filter((t) => t !== next)
      clock = next.at
      next.fn()
    }
    clock = Math.max(clock, now)
  }

  function event(r: Run, type: string, data: HistoryEvent['data'] = null) {
    r.history.push({ seq: r.history.length + 1, type, data, at: iso() })
    r.execution.updated_at = iso()
  }

  function start(workflow = 'order', input: Input = { order: runs.size + 1 }, retryOf?: string, schedule?: string) {
    const def = WORKFLOWS[workflow]
    if (!def) throw new ApiError(404, 'Not in this demo')
    const id = crypto.randomUUID()
    const execution: Execution = {
      id, namespace: 'default', workflow: def.name, version: def.version, status: 'RUNNING',
      input, output: null, created_at: iso(), updated_at: iso(), cost_usd: 0,
      steps: def.steps.map((s) => ({ step_id: s.id, status: 'PENDING', attempt: 0, output: null })),
      usage: { input_tokens: 0, output_tokens: 0, cost_usd: 0 }, costs: [],
      ...(retryOf && { retry_of: retryOf }),
    }
    const r: Run = { def, execution, attempts: [], history: [], shipFails: false, killNext: false }
    runs.set(id, r)
    event(r, 'WORKFLOW_STARTED', { workflow: def.name, version: def.version, ...(schedule && { schedule }) })
    advance(r)
    return r
  }

  /** Starts or skips every step whose dependencies have settled, or completes the run. */
  function advance(r: Run) {
    if (r.execution.status !== 'RUNNING') return
    const status = (id: string) => stateOf(r, id).status
    const settled = (id: string) => ['COMPLETED', 'SKIPPED'].includes(status(id))
    for (let skipped = true; skipped; ) { // a skip can settle the steps after it, so go round again
      skipped = false
      for (const s of r.def.steps) {
        const deps = s.depends_on ?? []
        if (status(s.id) !== 'PENDING' || !deps.every(settled)) continue
        if ((deps.length && !deps.some((d) => status(d) === 'COMPLETED')) || (s.when && !holds(r, s.when))) {
          stateOf(r, s.id).status = 'SKIPPED'
          event(r, 'STEP_SKIPPED', { step_id: s.id })
          skipped = true
        } else if (s.signal) {
          stateOf(r, s.id).status = 'WAITING'
          event(r, 'STEP_WAITING', { step_id: s.id, signal: s.signal })
        } else {
          stateOf(r, s.id).status = 'SCHEDULED'
          event(r, 'STEP_SCHEDULED', { step_id: s.id, queue: s.queue })
          later(150 + random() * 300, () => claim(r, s, s.id))
        }
      }
    }
    if (r.def.steps.every((s) => settled(s.id))) {
      r.execution.output = Object.fromEntries(r.execution.steps.filter((s) => s.status === 'COMPLETED').map((s) => [s.step_id, s.output]))
      finish(r, 'COMPLETED')
    }
  }

  /** The demo's conditions compare one number of a step's output. */
  function holds(r: Run, c: Condition): boolean {
    if (c.step && stateOf(r, c.step).status !== 'COMPLETED') return false
    const v = c.path!.split('.').reduce<unknown>((o, k) => (o as Record<string, unknown> | undefined)?.[k], stateOf(r, c.step!).output) as number
    return c.op === '>' ? v > (c.value as number) : v <= (c.value as number)
  }

  function putSchedule(name: string, s: { workflow: string; cron: string; input: Input }) {
    if (!CRONS[s.cron] || !WORKFLOWS[s.workflow]) throw new ApiError(400, 'Not in this demo')
    const it = { name, ...s, next_at: new Date(nextTime(s.cron, clock)).toISOString() } as Schedule & { input: Input }
    schedules.set(name, it)
    const arm = () => later(Date.parse(it.next_at) - clock, () => {
      if (schedules.get(name) !== it) return // replaced or deleted
      it.last_run_id = start(it.workflow, it.input, undefined, name).execution.id
      it.next_at = new Date(nextTime(it.cron, until)).toISOString() // missed times collapse into this one run
      arm()
    })
    arm()
    return structuredClone(it)
  }

  function finish(r: Run, status: ExecStatus, reason?: string) {
    r.execution.status = status
    if (reason) r.execution.error = reason
    event(r, `WORKFLOW_${status}`, reason ? { reason } : null)
  }

  function claim(r: Run, s: SimStep, id: string) {
    const state = stateOf(r, id)
    if (state.status !== 'SCHEDULED') return // cancelled meanwhile
    const load = (w: string) => [...runs.values()].flatMap(openAttempts).filter((a) => a.worker_id === w).length
    const free = workers.filter((w) => !w.diedAt).sort((a, b) => load(a.id) - load(b.id))
    if (!free.length) return void later(500, () => claim(r, s, id)) // every worker is dead: the step waits
    const a: Attempt = { step_id: id, attempt: ++state.attempt, worker_id: free[0].id, started_at: iso(), ended_at: null }
    r.attempts.push(a)
    const key = `${r.execution.id}:${id}`
    if (id === 'charge') { // the provider answers a repeated key with the first charge
      const c = charges.get(key) ?? { charge_id: `ch_${charges.size + 1001}`, calls: 0 }
      charges.set(key, { ...c, calls: c.calls + 1 })
    }
    if (r.killNext) {
      r.killNext = false
      later(500, () => { if (!a.ended_at) kill(a.worker_id) })
    }
    later(s.ms * (0.85 + random() * 0.3), () => report(r, s, a, state, key))
  }

  function end(a: Attempt, result: Attempt['result'], error?: string) {
    a.ended_at = iso()
    a.result = result
    if (error) a.error = error
  }

  function report(r: Run, s: SimStep, a: Attempt, state: StepState, key: string) {
    if (a.ended_at || dead.has(a)) return
    if (a.step_id === 'ship' && r.shipFails) return failAttempt(r, s, a, state, 'FAILED', 'the carrier refused the parcel')
    end(a, 'COMPLETED')
    state.status = 'COMPLETED'
    delete state.error
    const c = charges.get(key)
    const total = (r.execution.input as Input).total
    state.output = { worker: a.worker_id, idempotency_key: key, ...(a.step_id === 'price' && { order: { total } }), ...(c && { charge_id: c.charge_id, payment_calls: c.calls, times_charged: 1 }) }
    event(r, 'STEP_COMPLETED', { step_id: a.step_id, attempt: a.attempt, worker_id: a.worker_id })
    if (r.execution.status === 'COMPENSATING') undoNext(r)
    else advance(r)
  }

  function failAttempt(r: Run, s: SimStep, a: Attempt, state: StepState, result: 'FAILED' | 'LEASE_EXPIRED', error: string) {
    end(a, result, error)
    state.error = error
    const data = { step_id: a.step_id, attempt: a.attempt, worker_id: a.worker_id, error }
    const type = result === 'FAILED' ? 'ATTEMPT_FAILED' : result
    if (a.attempt < MAX_ATTEMPTS) {
      const delay = 1000 * 2 ** (a.attempt - 1)
      event(r, type, { ...data, retry_in_ms: delay })
      return void later(delay, () => claim(r, s, a.step_id))
    }
    event(r, type, data)
    state.status = 'FAILED'
    event(r, 'STEP_FAILED', { step_id: a.step_id, attempts: a.attempt })
    if (r.execution.status === 'COMPENSATING') {
      r.execution.error = `undo of ${s.id} gave up: ${error}`
      return undoNext(r)
    }
    const reason = `step ${a.step_id} failed after ${a.attempt} attempt(s): ${error}`
    stop(r)
    if (!undoable(r)) return finish(r, 'FAILED', reason)
    r.execution.error = reason
    r.execution.status = 'COMPENSATING'
    event(r, 'WORKFLOW_COMPENSATING', { then: 'FAILED', reason })
    undoNext(r)
  }

  /** The newest started step that has an undo and has not had it yet. */
  const undoable = (r: Run) =>
    r.def.steps.findLast((s) => s.compensate && r.attempts.some((a) => a.step_id === s.id) && !r.execution.steps.some((st) => st.step_id === undoOf(s.id)))

  /** Undoes the next step; when none is left, ends the run. */
  function undoNext(r: Run) {
    const s = undoable(r)
    if (!s) {
      const gaveUp = r.execution.steps.some((st) => st.step_id.endsWith(':compensate') && st.status === 'FAILED')
      return finish(r, gaveUp ? 'COMPENSATION_FAILED' : 'FAILED', r.execution.error)
    }
    const id = undoOf(s.id)
    r.execution.steps.push({ step_id: id, status: 'SCHEDULED', attempt: 0, output: null })
    event(r, 'COMPENSATION_SCHEDULED', { step_id: s.id, activity: s.compensate })
    later(150 + random() * 300, () => claim(r, s, id))
  }

  function stop(r: Run) {
    for (const a of openAttempts(r)) end(a, 'CANCELLED')
    for (const s of r.execution.steps) if (['PENDING', 'SCHEDULED', 'WAITING'].includes(s.status)) s.status = 'CANCELLED'
  }

  /** The worker stops at once and tells no one: its steps stay claimed until their leases run out. */
  function kill(id: string) {
    const w = workers.find((x) => x.id === id)!
    w.diedAt = clock
    later(RESTART_MS, () => (w.diedAt = 0))
    for (const r of runs.values())
      for (const a of openAttempts(r)) {
        if (a.worker_id !== id || dead.has(a)) continue
        dead.add(a)
        const s = r.def.steps.find((x) => x.id === a.step_id || undoOf(x.id) === a.step_id)!
        later(LEASE_MS, () => { if (!a.ended_at) failAttempt(r, s, a, stateOf(r, a.step_id), 'LEASE_EXPIRED', 'lease expired') })
      }
  }

  function act(r: Run, action: string): unknown {
    const x = r.execution
    if (action === 'retry') {
      if (!retryable(x.status)) throw new ApiError(409, 'Only a run that ended without completing can be retried.')
      x.retried_by ??= start(x.workflow, x.input as Input, x.id).execution.id
      return { id: x.retried_by }
    }
    if (isTerminal(x.status)) throw new ApiError(409, 'This run has already ended.')
    if (action === 'kill-worker') {
      const a = openAttempts(r).find((o) => !dead.has(o))
      if (a) kill(a.worker_id)
      else r.killNext = true
      return {}
    }
    if (x.status !== 'RUNNING') throw new ApiError(409, 'This run is already being undone.')
    if (action === 'signals') {
      const s = r.def.steps.find((d) => d.signal && stateOf(r, d.id).status === 'WAITING')
      if (!s) throw new ApiError(409, 'Nothing is waiting for an approval.')
      event(r, 'SIGNAL_RECEIVED', { name: s.signal })
      stateOf(r, s.id).status = 'COMPLETED'
      stateOf(r, s.id).output = { by: 'you' }
      event(r, 'STEP_COMPLETED', { step_id: s.id, by: 'signal' })
      advance(r)
      return {}
    }
    if (action === 'fail-shipping' && r.def.name === 'order') {
      if (stateOf(r, 'ship').status === 'COMPLETED') throw new ApiError(409, 'This order has already shipped.')
      r.shipFails = true
      return {}
    }
    if (action !== 'cancel') throw new ApiError(404, 'Not found')
    stop(r)
    finish(r, 'CANCELLED', 'cancelled')
    return { status: x.status }
  }

  return {
    advanceTo,
    start: (workflow?: string, input?: Input) => start(workflow, input).execution.id,
    schedules: () => structuredClone([...schedules.values()].sort((a, b) => a.name.localeCompare(b.name))),
    putSchedule,
    deleteSchedule: (name: string) => { schedules.delete(name) },
    /** Copies, because callers compare answers to see what changed. */
    get: (id: string) => structuredClone(runs.get(id)),
    list: () => structuredClone([...runs.values()].map((r) => r.execution).reverse()),
    act: (id: string, action: string) => act(runs.get(id)!, action),
    workers: (): Worker[] => (runs.size ? workers.map((w) => ({ id: w.id, queues: [QUEUE], status: 'ACTIVE', last_heartbeat: new Date(w.diedAt || clock).toISOString() })) : []),
    workflow: (path: string): Workflow | undefined => {
      const w = Object.values(WORKFLOWS).find((d) => path === `${d.name}/versions/${d.version}`)
      return w && { name: w.name, steps: w.steps }
    },
  }
}
