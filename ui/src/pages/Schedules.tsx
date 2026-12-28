import { useMutation, useQueryClient } from '@tanstack/react-query'
import { api, DEMO, useSchedules } from '../api'
import { Banner, ErrorNote, shortId } from '../components/common'
import { clock } from '../time'

const SWEEP = 'refund-every-minute'

/** Only in the public demo: a schedule a visitor can start and stop. */
function EveryMinute({ on }: { on: boolean }) {
  const qc = useQueryClient()
  const set = useMutation({
    mutationFn: () => api(`/v1/schedules/${SWEEP}`, on ? { method: 'DELETE' } : { method: 'PUT', body: JSON.stringify({ workflow: 'refund', cron: '* * * * *', input: { total: 20 } }) }),
    onSettled: () => qc.invalidateQueries(),
  })
  return <button type="button" className={on ? 'btn' : 'btn btn-primary'} disabled={set.isPending} onClick={() => set.mutate()}>{on ? 'Stop the schedule' : 'Start one every minute'}</button>
}

/** Workflows that start on a clock. They are created with an SDK or the API; this page shows them. */
export function Schedules() {
  const { data, error, isPending } = useSchedules()
  return (
    <>
      <Banner title="Schedules" sub={data ? `${data.length} active · times are local, cron is UTC unless it names a zone` : '…'}>
        {DEMO && data && <EveryMinute on={data.some((s) => s.name === SWEEP)} />}
      </Banner>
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
                <td className="mono" style={{ whiteSpace: 'nowrap' }}>{s.cron}</td>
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
