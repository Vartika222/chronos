import { useEffect, useState } from 'react'
import { ApiError, cancellable, isTerminal, useCancel, useExecution } from '../api'
import { AttemptTimeline } from '../components/AttemptTimeline'
import { Banner, ErrorNote, Json, Section, StatusMark } from '../components/common'
import { DagView } from '../components/DagView'
import { HistoryLog } from '../components/HistoryLog'
import { TapeDeck } from '../components/TapeDeck'
import { statusInfo } from '../status'
import { ago, clock, duration, useNow } from '../time'

export function ExecutionDetail({ id }: { id: string }) {
  const { exec, workflow, attempts, history } = useExecution(id)
  const now = useNow()
  const x = exec.data

  if (exec.error instanceof ApiError && exec.error.status === 404)
    return (
      <>
        <Banner title="Not found" />
        <p className="note">
          No execution has id <code>{id}</code>. <a className="link" href="#/executions">Back to executions</a>
        </p>
      </>
    )
  if (!x)
    return (
      <>
        <Banner title="Execution" sub={<span className="mono">{id}</span>} />
        {exec.error ? <ErrorNote error={exec.error} what="this execution" /> : <p className="note">Loading…</p>}
      </>
    )

  const end = isTerminal(x.status) ? Date.parse(x.updated_at) : now
  const then = history.data?.findLast((e) => e.type === 'WORKFLOW_COMPENSATING')?.data?.then as string | undefined
  return (
    <>
      <Banner
        title={x.workflow}
        sub={
          <>
            <span>version {x.version}</span>
            <span className="mono">{x.id}</span>
          </>
        }
      >
        <StatusMark status={x.status} stamp />
        <dl className="facts">
          <div><dt>Started</dt><dd className="mono">{clock(x.created_at)}</dd></div>
          <div><dt>{isTerminal(x.status) ? 'Took' : 'Running for'}</dt><dd className="mono">{duration(end - Date.parse(x.created_at))}</dd></div>
          <div><dt>Updated</dt><dd>{ago(x.updated_at, now)}</dd></div>
        </dl>
        <div className="actions">
          <CancelButton id={x.id} disabled={!cancellable(x.status)} why={x.status === 'COMPENSATING' ? 'An execution cannot be cancelled while it is compensating' : undefined} />
          {/* phase 5: <SignalButton id={x.id} /> opens a name + JSON payload form and sends an Idempotency-Key */}
        </div>
      </Banner>

      {x.status === 'COMPENSATING' && (
        <p className="note">Undoing its started steps, newest first. When that finishes it ends as {statusInfo(then ?? 'FAILED').label.toLowerCase()}.</p>
      )}
      {x.status === 'COMPENSATION_FAILED' && (
        <p className="note note-error">An undo step gave up. The remaining undo steps still ran, so check this execution’s effects by hand.</p>
      )}
      {x.error && <p className={['alert', 'critical'].includes(statusInfo(x.status).tone) ? 'note note-error' : 'note'}>{x.error}</p>}
      {exec.error && <ErrorNote error={exec.error} what="the latest state" />}

      <Section title="Graph" aside={!isTerminal(x.status) && <span className="live">Live</span>}>
        {workflow.data ? (
          <DagView steps={workflow.data.steps} states={x.steps} attempts={attempts.data ?? []} />
        ) : workflow.error ? (
          <ErrorNote error={workflow.error} what="the workflow definition" />
        ) : (
          <div className="dag" />
        )}
      </Section>

      <Section title="Replay" aside={<span className="muted">History and worker claims, frame by frame</span>}>
        <div className="replay">
          <TapeDeck key={x.id} id={x.id} />
        </div>
      </Section>

      <Section title="Attempts" aside={<Legend />}>
        {attempts.error && <ErrorNote error={attempts.error} what="attempts" />}
        {attempts.data && workflow.data && (
          <AttemptTimeline steps={workflow.data.steps} attempts={attempts.data} from={x.created_at} to={end} />
        )}
      </Section>

      <div className="split">
        <Section title="History" aside={history.data && <span className="muted">{history.data.length} events</span>}>
          {history.error && <ErrorNote error={history.error} what="history" />}
          {history.data && <HistoryLog events={history.data} />}
        </Section>
        <Section title="Input & output">
          <h3 className="label">Input</h3>
          <Json value={x.input} />
          <h3 className="label">Output</h3>
          <Json value={x.output} />
        </Section>
      </div>
    </>
  )
}

function Legend() {
  return (
    <ul className="legend" aria-label="Timeline legend">
      {['COMPLETED', 'RUNNING', 'FAILED', 'LEASE_EXPIRED', 'CANCELLED'].map((r) => (
        <li key={r}>
          <i className="bar" data-result={r} aria-hidden="true" />
          {statusInfo(r).label}
        </li>
      ))}
    </ul>
  )
}

/** Two-step cancel: the first press arms it for a few seconds, the second sends it. */
function CancelButton({ id, disabled, why }: { id: string; disabled: boolean; why?: string }) {
  const cancel = useCancel(id)
  const [armed, setArmed] = useState(false)
  useEffect(() => {
    if (!armed) return
    const t = setTimeout(() => setArmed(false), 4000)
    return () => clearTimeout(t)
  }, [armed])
  return (
    <>
      <button
        type="button"
        className={armed ? 'btn btn-danger' : 'btn'}
        disabled={disabled || cancel.isPending}
        title={why}
        onClick={() => {
          if (!armed) return setArmed(true)
          setArmed(false)
          cancel.mutate()
        }}
      >
        {cancel.isPending ? 'Cancelling…' : armed ? 'Confirm cancel' : 'Cancel execution'}
      </button>
      {cancel.error && <span className="action-error" role="alert">{cancel.error.message}</span>}
    </>
  )
}
