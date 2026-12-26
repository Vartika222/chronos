import type { HistoryEvent } from '../api'
import { statusInfo } from '../status'
import { clock, duration } from '../time'
import { Json } from './common'

const BAD = /FAILED|EXPIRED|TIMED_OUT|CANCELLED/
const UNDO = /COMPENSAT/

/** The raw, gapless event history: one row per event, its data inline and expandable as JSON. */
export function HistoryLog({ events }: { events: HistoryEvent[] }) {
  return (
    <ol className="history">
      {events.map((e) => {
        const { step_id, attempt, worker_id, error, reason, then, activity } = e.data ?? {}
        const why = error || reason
        return (
          <li key={e.seq} data-bad={BAD.test(e.type) || undefined} data-undo={(!BAD.test(e.type) && UNDO.test(e.type)) || undefined}>
            <span className="history-seq mono">{e.seq}</span>
            <details>
              <summary>
                <span className="history-type">{e.type.replaceAll('_', ' ').toLowerCase()}</span>
                {step_id != null && <span className="history-step">{String(step_id)}</span>}
                {attempt != null && <span className="muted"> · attempt {String(attempt)}</span>}
                {worker_id != null && worker_id !== '' && <span className="muted"> · {String(worker_id)}</span>}
                {activity != null && <span className="muted"> · {String(activity)}</span>}
                {then != null && <span className="muted"> · then {statusInfo(String(then)).label.toLowerCase()}</span>}
                <time className="history-at nums" dateTime={e.at} title={clock(e.at)}>+{duration(Date.parse(e.at) - Date.parse(events[0].at))}</time>
              </summary>
              <Json value={e.data} />
            </details>
            {why != null && why !== '' && <div className="history-error">{String(why)}</div>}
          </li>
        )
      })}
    </ol>
  )
}
