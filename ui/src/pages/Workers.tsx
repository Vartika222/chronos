import { useWorkers } from '../api'
import { Banner, ErrorNote, StatusMark } from '../components/common'
import { ago, clock, useNow } from '../time'

// Idle workers long-poll for up to 30 s and each poll refreshes last_heartbeat, so 60 s of silence means gone.
const SILENT_MS = 60_000

/** Workers, most recently heard from first. */
export function Workers() {
  const { data, error, isPending } = useWorkers()
  const now = useNow()
  const silent = (iso: string) => now - Date.parse(iso) > SILENT_MS
  const live = data?.filter((w) => !silent(w.last_heartbeat)).length
  return (
    <>
      <Banner title="Workers" sub={data ? `${live} of ${data.length} heard from in the last minute` : '…'} />
      {error && <ErrorNote error={error} what="workers" />}
      <div className="table-wrap">
        <table className="table">
          <thead>
            <tr>
              <th>Worker</th>
              <th>Queues</th>
              <th>Last heartbeat</th>
              <th>Status</th>
            </tr>
          </thead>
          <tbody>
            {isPending && (
              <tr><td colSpan={4} className="empty">Loading workers…</td></tr>
            )}
            {data?.length === 0 && (
              <tr>
                <td colSpan={4} className="empty">
                  No worker has polled this server yet.
                  <span className="hint">Start one with <code>go run ./examples/order -worker w1</code></span>
                </td>
              </tr>
            )}
            {data?.toSorted((a, b) => b.last_heartbeat.localeCompare(a.last_heartbeat)).map((w) => (
              <tr key={w.id} data-silent={silent(w.last_heartbeat) || undefined}>
                <td className="mono">{w.id}</td>
                <td>
                  <ul className="tags">{w.queues.map((q) => <li key={q}>{q}</li>)}</ul>
                </td>
                <td>
                  {ago(w.last_heartbeat, now)} <span className="muted mono">{clock(w.last_heartbeat)}</span>
                </td>
                <td>
                  {silent(w.last_heartbeat) ? <StatusMark status="SILENT" /> : <StatusMark status={w.status} />}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </>
  )
}
