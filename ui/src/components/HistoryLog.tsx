import type { HistoryEvent } from '../api'
import { clock } from '../time'
import { Json } from './common'

const BAD = /FAILED|EXPIRED|TIMED_OUT|CANCELLED/

/** The raw, gapless event history: one row per event, its data inline and expandable as JSON. */
export function HistoryLog({ events }: { events: HistoryEvent[] }) {
  return (
    <ol className="history">
      {events.map((e) => {
        const { step_id, attempt, worker_id, error } = e.data ?? {}
        return (
          <li key={e.seq} data-bad={BAD.test(e.type) || undefined}>
            <span className="history-seq mono">{e.seq}</span>
            <details>
              <summary>
                <span className="history-type">{e.type.replaceAll('_', ' ').toLowerCase()}</span>
                {step_id != null && <span className="history-step">{String(step_id)}</span>}
                {attempt != null && <span className="muted"> · attempt {String(attempt)}</span>}
                {worker_id != null && worker_id !== '' && <span className="muted"> · {String(worker_id)}</span>}
                <time className="history-at mono" dateTime={e.at}>{clock(e.at)}</time>
              </summary>
              <Json value={e.data} />
            </details>
            {error != null && error !== '' && <div className="history-error">{String(error)}</div>}
          </li>
        )
      })}
    </ol>
  )
}
