// Only in the public demo: start a run in this browser, then break it while it goes.
import { useMutation, useQueryClient } from '@tanstack/react-query'
import { api, type Attempt, type Execution, type HistoryEvent } from '../api'

export const LIVE_VERSION = 2 // the recorded order runs are version 1

export function StartRun({ label = 'Run one yourself', quiet }: { label?: string; quiet?: boolean }) {
  const start = useMutation({
    mutationFn: () => api<{ id: string }>('/v1/executions', { method: 'POST' }),
    onSuccess: (r) => {
      location.hash = `#/executions/${r.id}`
      scrollTo({ top: 0 })
    },
  })
  return (
    <button type="button" className={quiet ? 'btn' : 'btn btn-primary'} disabled={start.isPending} onClick={() => start.mutate()}>
      {label}
    </button>
  )
}

/** What is happening to the run, in a sentence. */
export function story(x: Execution, attempts: Attempt[], history: HistoryEvent[]): string {
  const expired = attempts.filter((a) => a.result === 'LEASE_EXPIRED')
  const lost = expired.at(-1)
  const calls = attempts.filter((a) => a.step_id === 'charge').length
  switch (x.status) {
    case 'COMPLETED':
      if (!lost) return 'Done, with nothing going wrong. Run another and kill a worker this time.'
      return `Done, even though a worker died. ${calls > 1 ? `The payment was requested ${calls} times and charged once.` : `Another worker finished ${lost.step_id}.`}`
    case 'COMPENSATING':
      return 'A step gave up for good, so the steps that already ran are being undone, newest first.'
    case 'FAILED':
      return history.some((e) => e.type === 'COMPENSATION_SCHEDULED') ? 'The order failed, and everything it had done was undone.' : 'The order failed before anything needed undoing.'
    case 'COMPENSATION_FAILED':
      return 'An undo step gave up too. This is the one ending that needs a person.'
    case 'CANCELLED':
      return 'Cancelled. Its workers’ late results are refused.'
  }
  const last = history.at(-1)
  if (last?.type === 'LEASE_EXPIRED') return `The lease on ${last.data?.step_id} ran out, so another worker is taking the step over.`
  if (last?.type === 'ATTEMPT_FAILED') return `Attempt ${last.data?.attempt} at ${last.data?.step_id} failed. It is retried after a pause.`
  return 'An order is being processed by three workers. Break something while it runs.'
}

export function LiveControls({ x, attempts, history }: { x: Execution; attempts: Attempt[]; history: HistoryEvent[] }) {
  const qc = useQueryClient()
  const act = useMutation({
    mutationFn: (action: string) => api(`/v1/executions/${x.id}/${action}`, { method: 'POST' }),
    onSettled: () => qc.invalidateQueries(),
  })
  const going = x.status === 'RUNNING' || x.status === 'COMPENSATING'
  const shipped = x.steps.some((s) => s.step_id === 'ship' && s.status === 'COMPLETED')
  // The kill is only visible as silence until the lease runs out, so say it until the next event is written.
  const waiting = going && act.isSuccess && act.variables === 'kill-worker' && !history.some((e) => e.type === 'LEASE_EXPIRED' && Date.parse(e.at) > act.submittedAt)
  const failing = act.isSuccess && act.variables === 'fail-shipping'
  return (
    <section className="live-run" aria-label="Live run">
      <p role="status">
        {waiting
          ? 'A worker just died without telling anyone. Its step stays claimed until its lease runs out: 6 seconds here, 30 in the real engine.'
          : failing && x.status === 'RUNNING' && history.at(-1)?.type !== 'ATTEMPT_FAILED'
            ? 'The carrier will refuse this parcel. Watch ship retry, then the order being undone.'
            : story(x, attempts, history)}
      </p>
      <div className="actions">
        {going ? (
          <>
            <button type="button" className="btn btn-primary" disabled={act.isPending || waiting} onClick={() => act.mutate('kill-worker')}>Kill a worker</button>
            <button type="button" className="btn" disabled={act.isPending || shipped || failing || x.status !== 'RUNNING'} onClick={() => act.mutate('fail-shipping')}>Make shipping fail</button>
          </>
        ) : (
          <StartRun label="Run another" quiet={x.status !== 'COMPLETED'} /> /* a failed run already offers its retry as the primary */
        )}
        {act.error && <span className="action-error" role="alert">{act.error.message}</span>}
      </div>
      <p className="muted live-run-note">This run plays in your browser, by the same rules as Chronos. The recorded runs and the <a href="https://github.com/Vartika222/chronos/releases/latest">downloads</a> are the real engine.</p>
    </section>
  )
}
