import type { Attempt, WorkflowStep } from '../api'
import { statusInfo, undoOf } from '../status'
import { clock, duration } from '../time'
import { StatusMark } from './common'

const TICKS = [0, 0.25, 0.5, 0.75, 1]

/** Every attempt of every step on one time axis (execution start → now or end), then the same data as a table. */
export function AttemptTimeline({ steps, attempts, from, to }: { steps: WorkflowStep[]; attempts: Attempt[]; from: string; to: number }) {
  if (attempts.length === 0) return <p className="note">No attempts yet: no worker has claimed a step of this execution.</p>
  const t0 = Date.parse(from)
  const span = Math.max(to - t0, ...attempts.map((a) => (a.ended_at ? Date.parse(a.ended_at) - t0 : 1))) // an attempt can be fresher than the run's own state
  const pct = (t: number) => `${(((t - t0) / span) * 100).toFixed(3)}%`
  // Undo (compensation) steps get rows after the workflow's own, newest step first, the order they run in.
  const undos = steps.map((s) => undoOf(s.id)).filter((id) => attempts.some((a) => a.step_id === id)).reverse()
  const byStep = [...steps.map((s) => s.id), ...undos].map((id) => ({ step: id, rows: attempts.filter((a) => a.step_id === id) }))
  const end = (a: Attempt) => (a.ended_at ? Date.parse(a.ended_at) : to)
  const resultOf = (a: Attempt) => a.result ?? 'RUNNING'
  const describe = (a: Attempt) =>
    `${a.step_id} attempt ${a.attempt} on ${a.worker_id}: ${statusInfo(resultOf(a)).label}, ${duration(end(a) - Date.parse(a.started_at))}${a.error ? `, ${a.error}` : ''}`

  return (
    <>
      <div className="gantt">
        <div className="gantt-axis" aria-hidden="true">
          {TICKS.map((f) => (
            <span key={f} style={{ left: `${f * 100}%` }}>+{duration(span * f)}</span>
          ))}
        </div>
        {byStep.map(({ step, rows }) => (
          <div className="gantt-row" key={step}>
            <div className="gantt-label">{step}</div>
            <div className="gantt-track">
              {rows.map((a) => {
                const start = Date.parse(a.started_at)
                return (
                  <div
                    key={a.attempt}
                    className="bar"
                    data-result={resultOf(a)}
                    style={{ left: pct(start), width: `max(3px, calc(${pct(end(a))} - ${pct(start)}))` }}
                    title={describe(a)}
                    aria-label={describe(a)}
                    role="img"
                  >
                    <span>#{a.attempt} {a.worker_id}</span>
                  </div>
                )
              })}
            </div>
          </div>
        ))}
      </div>

      <div className="table-wrap">
        <table className="table attempts">
          <thead>
            <tr>
              <th>Step</th>
              <th className="num">#</th>
              <th>Worker</th>
              <th>Started</th>
              <th className="num">Duration</th>
              <th>Result</th>
              <th>Error</th>
            </tr>
          </thead>
          {byStep.filter((g) => g.rows.length).map(({ step, rows }) => (
            <tbody key={step}>
              {rows.map((a, i) => (
                <tr key={a.attempt} data-result={resultOf(a)}>
                  {i === 0 && <th scope="rowgroup" rowSpan={rows.length} className="step-cell">{step}</th>}
                  <td className="num">{a.attempt}</td>
                  <td className="mono">{a.worker_id}</td>
                  <td className="nums">{clock(a.started_at)}</td>
                  <td className="num">{duration(end(a) - Date.parse(a.started_at))}</td>
                  <td><StatusMark status={resultOf(a)} /></td>
                  <td className="err">{a.error}</td>
                </tr>
              ))}
            </tbody>
          ))}
        </table>
      </div>
    </>
  )
}
