import { useCounts, useExecutions, useWorkers } from '../api'
import { Banner, ErrorNote, Plate, StatusMark, shortId } from '../components/common'
import { PRESS } from '../components/plates'
import { listHref } from '../route'
import { EXEC_FILTERS } from '../status'
import { ago, duration, useNow } from '../time'

const DAY_MS = 24 * 60 * 60 * 1000
const SILENT_MS = 60_000 // same rule as the Workers page

const plural = (n: number, word: string) => `${n.toLocaleString()} ${word}${n === 1 ? '' : 's'}`

/** The banner headline: the most important fact about the last day, in one line. */
export function headline(day: Record<string, number>, runningNow: number): string {
  const failed = (day.FAILED ?? 0) + (day.TIMED_OUT ?? 0)
  const total = Object.values(day).reduce((a, b) => a + b, 0)
  if (failed > 0) return `${plural(failed, 'execution')} failed in the last day`
  if (runningNow > 0) return `${runningNow.toLocaleString()} running, nothing failed`
  if (total === 0) return 'A quiet day: nothing ran'
  return `${plural(day.COMPLETED ?? 0, 'execution')} completed, none failed`
}

/** The lede paragraph: the last day's numbers as a sentence. */
export function lede(day: Record<string, number>, runningNow: number, liveWorkers: number): string {
  const total = Object.values(day).reduce((a, b) => a + b, 0)
  const parts = [`${(day.COMPLETED ?? 0).toLocaleString()} completed`, `${(day.FAILED ?? 0).toLocaleString()} failed`]
  if (day.TIMED_OUT) parts.push(`${day.TIMED_OUT.toLocaleString()} timed out`)
  parts.push(`${(day.CANCELLED ?? 0).toLocaleString()} ${day.CANCELLED === 1 ? 'was' : 'were'} cancelled`)
  const last = parts.pop()
  return (
    `In the last 24 hours Chronos started ${plural(total, 'execution')}: ${parts.join(', ')} and ${last}. ` +
    `${runningNow === 1 ? '1 is' : `${runningNow.toLocaleString()} are`} running now, on ${plural(liveWorkers, 'live worker')}.`
  )
}

export function FrontPage() {
  const now = useNow()
  const minute = Math.floor(now / 60_000) * 60_000 // keeps the query key stable for a minute
  const day = useCounts(new Date(minute - DAY_MS).toISOString())
  const all = useCounts()
  const failed = useExecutions('FAILED', '', 5)
  const running = useExecutions('RUNNING', '', 8)
  const workers = useWorkers()

  const runningNow = all.data?.RUNNING ?? 0
  const live = (workers.data ?? [])
    .filter((w) => now - Date.parse(w.last_heartbeat) <= SILENT_MS)
    .sort((a, b) => b.last_heartbeat.localeCompare(a.last_heartbeat))
  const silent = (workers.data?.length ?? 0) - live.length
  const dateline = new Intl.DateTimeFormat(undefined, { weekday: 'long', day: 'numeric', month: 'long', year: 'numeric', hour: '2-digit', minute: '2-digit', hour12: false }).format(now)
  const rows = [...EXEC_FILTERS, ...(all.data?.TIMED_OUT ? ['TIMED_OUT' as const] : [])]

  return (
    <>
      <Banner lead title={day.data && all.data ? headline(day.data, runningNow) : 'Chronos'} sub={<span>Edition of {dateline} · updated live</span>} />
      {(day.error || all.error) && <ErrorNote error={day.error ?? all.error} what="execution counts" />}
      <div className="lede-row">
        <p className="lede">{day.data && all.data && workers.data ? lede(day.data, runningNow, live.length) : '\u00a0'}</p>
        <Plate {...PRESS} />
      </div>

      <div className="front-grid">
        <section className="front-col front-lead" aria-labelledby="h-failures">
          <h2 id="h-failures">Latest failures</h2>
          {failed.error && <ErrorNote error={failed.error} what="failures" />}
          {failed.data?.length === 0 && <p className="note">No execution has failed.</p>}
          {failed.data?.map((x) => (
            <article key={x.id} className="story">
              <h3>
                <a href={`#/executions/${x.id}`}>{x.workflow} <span className="ver">v{x.version}</span></a>
              </h3>
              {x.error && <p className="story-deck">{x.error}</p>}
              <p className="story-byline">
                <span className="mono">{shortId(x.id)}</span> · failed {ago(x.updated_at, now)}
              </p>
            </article>
          ))}
          {!!failed.data?.length && <a className="link more" href={listHref('FAILED', '')}>All failed executions</a>}
        </section>

        <section className="front-col" aria-labelledby="h-running">
          <h2 id="h-running">Running now</h2>
          {running.error && <ErrorNote error={running.error} what="running executions" />}
          {running.data?.length === 0 && <p className="note">Nothing is running.</p>}
          <ul className="brief">
            {running.data?.map((x) => (
              <li key={x.id}>
                <a href={`#/executions/${x.id}`}>
                  <span className="brief-title">{x.workflow}</span> <span className="mono muted">{shortId(x.id)}</span>
                </a>
                <span className="mono muted">{duration(now - Date.parse(x.created_at))}</span>
              </li>
            ))}
          </ul>
          {runningNow > (running.data?.length ?? 0) && (
            <a className="link more" href={listHref('RUNNING', '')}>All {runningNow.toLocaleString()} running</a>
          )}
        </section>

        <section className="front-col" aria-labelledby="h-workers">
          <h2 id="h-workers">Workers</h2>
          {workers.error && <ErrorNote error={workers.error} what="workers" />}
          {workers.data && live.length === 0 && <p className="note">No worker has been heard from in the last minute.</p>}
          <ul className="brief">
            {live.map((w) => (
              <li key={w.id}>
                <span>
                  <span className="mono">{w.id}</span> <span className="muted">{w.queues.join(', ')}</span>
                </span>
                <span className="muted">{ago(w.last_heartbeat, now)}</span>
              </li>
            ))}
          </ul>
          {silent > 0 && <a className="link more" href="#/workers">{plural(silent, 'silent worker')} not shown</a>}
        </section>
      </div>

      <section className="section" aria-labelledby="h-numbers">
        <div className="section-head"><h2 id="h-numbers">By the numbers</h2></div>
        <table className="table numbers">
          <thead>
            <tr><th>Status</th><th className="num">Last 24 hours</th><th className="num">All time</th></tr>
          </thead>
          <tbody>
            {rows.map((s) => (
              <tr key={s}>
                <td><a className="plain" href={listHref(s, '')}><StatusMark status={s} /></a></td>
                <td className="num mono">{(day.data?.[s] ?? 0).toLocaleString()}</td>
                <td className="num mono">{(all.data?.[s] ?? 0).toLocaleString()}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </section>
    </>
  )
}
