import { useSchedules } from '../api'
import { Banner, ErrorNote, shortId } from '../components/common'
import { clock } from '../time'

/** Workflows that start on a clock. They are created with an SDK or the API; this page shows them. */
export function Schedules() {
  const { data, error, isPending } = useSchedules()
  return (
    <>
      <Banner title="Schedules" sub={data ? `${data.length} active · times are local, cron is UTC unless it names a zone` : '…'} />
      {error && <ErrorNote error={error} what="schedules" />}
      <div className="table-wrap">
        <table className="table">
          <thead>
            <tr>
              <th>Schedule</th>
              <th>Workflow</th>
              <th>Cron</th>
              <th>Next run</th>
              <th>Last run</th>
            </tr>
          </thead>
          <tbody>
            {isPending && <tr><td colSpan={5} className="empty">Loading schedules…</td></tr>}
            {data?.length === 0 && (
              <tr>
                <td colSpan={5} className="empty">
                  No schedules yet.
                  <span className="hint">Add one with <code>PUT /v1/schedules/nightly</code></span>
                </td>
              </tr>
            )}
            {data?.map((s) => (
              <tr key={s.name}>
                <td>{s.name}</td>
                <td className="wf">{s.workflow}</td>
                <td className="mono">{s.cron}</td>
                <td className="nums">{clock(s.next_at)}</td>
                <td>{s.last_run_id ? <a className="mono" href={`#/executions/${s.last_run_id}`} title={s.last_run_id}>{shortId(s.last_run_id)}</a> : '—'}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </>
  )
}
