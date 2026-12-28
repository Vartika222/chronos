import { useEffect, useState } from 'react'
import { ApiError, cancellable, DEMO, isTerminal, retryable, useCancel, useExecution, useRetry, type StepCost } from '../api'
import { AttemptTimeline } from '../components/AttemptTimeline'
import { Banner, ErrorNote, Json, Section, StatusMark, shortId, usd } from '../components/common'
import { DagView } from '../components/DagView'
import { HistoryLog } from '../components/HistoryLog'
import { LIVE_VERSION, LiveControls } from '../components/LiveRun'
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
            {x.retry_of && (
              <span>
                retry of <a className="link mono" href={`#/executions/${x.retry_of}`}>{shortId(x.retry_of)}</a>
              </span>
            )}
          </>
        }
      >
        <div className="actions">
          {!isTerminal(x.status) && <CancelButton id={x.id} disabled={!cancellable(x.status)} why={x.status === 'COMPENSATING' ? 'An execution cannot be cancelled while it is compensating' : undefined} />}
          {x.retried_by ? (
            <a className="btn" href={`#/executions/${x.retried_by}`}>Open retry {shortId(x.retried_by)}</a>
          ) : (
            retryable(x.status) && <RetryButton id={x.id} />
          )}
        </div>
      </Banner>
      <div className="summary">
        <StatusMark status={x.status} stamp />
        <dl className="facts">
          <div><dt>Started</dt><dd>{clock(x.created_at)}</dd></div>
          <div><dt>{isTerminal(x.status) ? 'Took' : 'Running for'}</dt><dd>{duration(end - Date.parse(x.created_at))}</dd></div>
          <div><dt>Updated</dt><dd>{ago(x.updated_at, now)}</dd></div>
          {!!x.usage?.calls && <div><dt>LLM cost</dt><dd>{usd(x.usage.cost_usd)}</dd></div>}
        </dl>
      </div>

      {DEMO && x.workflow === 'order' && x.version === LIVE_VERSION && (
        <LiveControls key={x.id} x={x} attempts={attempts.data ?? []} history={history.data ?? []} />
      )}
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

      <Section title="Attempts" aside={<Legend />}>
        {attempts.error && <ErrorNote error={attempts.error} what="attempts" />}
        {attempts.data && workflow.data && (
          <AttemptTimeline steps={workflow.data.steps} attempts={attempts.data} from={x.created_at} to={end} />
        )}
      </Section>

      <Section title="Replay" aside={<span className="muted">History and worker claims, frame by frame</span>}>
        <TapeDeck key={x.id} id={x.id} />
      </Section>

      {x.costs?.length > 0 && (
        <Section title="Cost" aside={<span className="muted">Saved LLM calls, every attempt included</span>}>
          <CostTable costs={x.costs} />
        </Section>
      )}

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
      {['COMPLETED', 'RUNNING', 'FAILED', 'LEASE_EXPIRED', 'TIMED_OUT', 'CANCELLED'].map((r) => (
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

function RetryButton({ id }: { id: string }) {
  const retry = useRetry(id)
  return (
    <>
      <button type="button" className="btn btn-primary" disabled={retry.isPending} title="Start a new run of the same version with the same input" onClick={() => retry.mutate()}>
        {retry.isPending ? 'Retrying…' : 'Retry as new run'}
      </button>
      {retry.error && <span className="action-error" role="alert">{retry.error.message}</span>}
    </>
  )
}

function CostTable({ costs }: { costs: StepCost[] }) {
  const sum = (k: 'calls' | 'input_tokens' | 'output_tokens' | 'cost_usd') => costs.reduce((n, c) => n + c[k], 0)
  return (
    <div className="table-wrap">
      <table className="table" aria-label="LLM cost by step">
        <thead>
          <tr>
            <th>Step</th>
            <th>Model</th>
            <th className="num">Calls</th>
            <th className="num">Input tokens</th>
            <th className="num">Output tokens</th>
            <th className="num">Cost</th>
          </tr>
        </thead>
        <tbody>
          {costs.map((c) => (
            <tr key={`${c.step_id}/${c.model}`}>
              <td className="mono">{c.step_id}</td>
              <td className="mono">{c.model || 'unknown'}</td>
              <td className="num mono">{c.calls}</td>
              <td className="num mono">{c.input_tokens.toLocaleString()}</td>
              <td className="num mono">{c.output_tokens.toLocaleString()}</td>
              <td className="num mono">{usd(c.cost_usd)}</td>
            </tr>
          ))}
        </tbody>
        <tfoot>
          <tr>
            <th colSpan={2}>Total</th>
            <td className="num mono">{sum('calls')}</td>
            <td className="num mono">{sum('input_tokens').toLocaleString()}</td>
            <td className="num mono">{sum('output_tokens').toLocaleString()}</td>
            <td className="num mono">{usd(sum('cost_usd'))}</td>
          </tr>
        </tfoot>
      </table>
    </div>
  )
}
