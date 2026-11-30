import type { ExecutionSummary, Worker } from '../api'
import { useCounts, useExecutions, useWorkers } from '../api'
import { ErrorNote, Plate, StatusMark, shortId } from '../components/common'
import { PRESS, STREET } from '../components/plates'
import { listHref } from '../route'
import { EXEC_FILTERS } from '../status'
import { ago, duration, useNow } from '../time'

const DAY_MS = 24 * 60 * 60 * 1000
const SILENT_MS = 60_000 // same rule as the Workers page

const num = (n: number) => n.toLocaleString()
const plural = (n: number, word: string) => `${num(n)} ${word}${n === 1 ? '' : 's'}`
const sum = (c: Record<string, number>) => Object.values(c).reduce((a, b) => a + b, 0)
const failures = (c: Record<string, number>) => (c.FAILED ?? 0) + (c.TIMED_OUT ?? 0)

function list(names: string[], max = 4) {
  if (names.length <= max) return names.length < 2 ? names.join('') : `${names.slice(0, -1).join(', ')} and ${names.at(-1)}`
  return `${names.slice(0, max).join(', ')} and ${plural(names.length - max, 'other')}`
}

/** The lead headline: the most important fact about the last day. */
export function headline(day: Record<string, number>, runningNow: number): string {
  const failed = failures(day)
  if (failed > 0) return `${plural(failed, 'execution')} failed in the last day`
  if (runningNow > 0) return `${num(runningNow)} running, nothing failed`
  if (sum(day) === 0) return 'A quiet day: nothing ran'
  return `${plural(day.COMPLETED ?? 0, 'execution')} completed, none failed`
}

/** The deck under the headline. */
export function deck(day: Record<string, number>, liveWorkers: number): string {
  return `${num(day.COMPLETED ?? 0)} completed and ${num(failures(day))} failed since this time yesterday, with ${plural(liveWorkers, 'worker')} on duty.`
}

/** The lede paragraph: the last day's numbers as a sentence. */
export function lede(day: Record<string, number>, runningNow: number, liveWorkers: number): string {
  const parts = [`${num(day.COMPLETED ?? 0)} completed`, `${num(day.FAILED ?? 0)} failed`]
  if (day.TIMED_OUT) parts.push(`${num(day.TIMED_OUT)} timed out`)
  parts.push(`${num(day.CANCELLED ?? 0)} ${day.CANCELLED === 1 ? 'was' : 'were'} cancelled`)
  const last = parts.pop()
  return (
    `In the last 24 hours Chronos started ${plural(sum(day), 'execution')}: ${parts.join(', ')} and ${last}. ` +
    `${runningNow === 1 ? '1 is' : `${num(runningNow)} are`} running now, on ${plural(liveWorkers, 'live worker')}.`
  )
}

/** The rest of the lead story, one paragraph per beat, all from live data. */
export function story(p: { all: Record<string, number>; failed: ExecutionSummary[]; running: ExecutionSummary[]; runningNow: number; live: Worker[]; silent: number; now: number }): string[] {
  const out: string[] = []
  if (sum(p.all)) out.push(`In all, this server has recorded ${plural(sum(p.all), 'execution')}, ${num(p.all.COMPLETED ?? 0)} of them completed.`)
  const f = p.failed[0]
  out.push(
    f
      ? `The most recent failure was ${f.workflow} v${f.version} (${shortId(f.id)}), ${ago(f.updated_at, p.now)}${f.error ? `: “${f.error}”` : ''}.`
      : 'No execution has failed on this server. Retries, where there were any, succeeded.',
  )
  const n = p.running[0]
  if (n) out.push(`${plural(p.runningNow, 'execution')} ${p.runningNow === 1 ? 'is' : 'are'} still in progress. The newest, ${n.workflow} ${shortId(n.id)}, started ${ago(n.created_at, p.now)}.`)
  out.push(
    p.live.length
      ? `${list(p.live.map((w) => w.id))} reported in during the last minute${p.silent ? `; ${plural(p.silent, 'other worker')} ${p.silent === 1 ? 'has' : 'have'} gone silent and ${p.silent === 1 ? 'is' : 'are'} not counted` : ''}.`
      : `No worker has reported in during the last minute${p.silent ? `, and ${plural(p.silent, 'worker')} ${p.silent === 1 ? 'has' : 'have'} gone silent` : ''}. Queued steps will wait until one polls.`,
  )
  out.push(
    'Every step runs at least once. A worker that dies is found within one 30-second lease and its step runs again elsewhere; a late result from a worker that lost its lease is refused.',
  )
  return out
}

export function FrontPage() {
  const now = useNow()
  const minute = Math.floor(now / 60_000) * 60_000 // keeps the query key stable for a minute
  const day = useCounts(new Date(minute - DAY_MS).toISOString())
  const all = useCounts()
  const failed = useExecutions('FAILED', '', 4)
  const running = useExecutions('RUNNING', '', 8)
  const workers = useWorkers()

  const runningNow = all.data?.RUNNING ?? 0
  const live = (workers.data ?? [])
    .filter((w) => now - Date.parse(w.last_heartbeat) <= SILENT_MS)
    .sort((a, b) => b.last_heartbeat.localeCompare(a.last_heartbeat))
  const silent = (workers.data?.length ?? 0) - live.length
  const ready = day.data && all.data && workers.data && failed.data && running.data
  const date = new Intl.DateTimeFormat(undefined, { weekday: 'long', day: 'numeric', month: 'long', year: 'numeric' }).format(now)
  const time = new Intl.DateTimeFormat(undefined, { hour: '2-digit', minute: '2-digit', hour12: false }).format(now)
  const failed24 = day.data ? failures(day.data) : 0
  const rows = [...EXEC_FILTERS, ...(all.data?.TIMED_OUT ? ['TIMED_OUT' as const] : [])]
  const err = day.error ?? all.error ?? failed.error ?? running.error ?? workers.error

  return (
    <article className="paper">
      <header className="nameplate">
        <div className="ear">
          <strong>Forecast</strong>
          {failed24 ? `Stormy: ${plural(failed24, 'failure')} in 24 hours` : runningNow ? 'Fair and busy, no failures' : 'Calm, nothing failing'}
        </div>
        <div className="nameplate-title">
          <h1>The Chronos Ledger</h1>
          <p>Durable execution, reported as it happens</p>
        </div>
        <div className="ear ear-right">
          <strong>Late edition</strong>
          Free · refreshed every 2 seconds
        </div>
      </header>
      <div className="folio">
        <span>Vol. I · No. {all.data ? num(sum(all.data)) : '…'}</span>
        <span>{date}</span>
        <span>Updated {time}</span>
      </div>

      {err && <ErrorNote error={err} what="the front page" />}

      <section className="lead" aria-labelledby="h-lead">
        <h2 id="h-lead" className="lead-head">{day.data && all.data ? headline(day.data, runningNow) : 'Setting the type…'}</h2>
        {ready && <p className="deck">{deck(day.data!, live.length)}</p>}
        <p className="byline">By the coordinator · filed {time}</p>
        <div className="lead-body">
          <div className="lead-text">
            {ready && (
              <>
                <p className="dropcap">{lede(day.data!, runningNow, live.length)}</p>
                {story({ all: all.data!, failed: failed.data!, running: running.data!, runningNow, live, silent, now }).map((p) => <p key={p.slice(0, 24)}>{p}</p>)}
              </>
            )}
          </div>
          <Plate
            {...PRESS}
            className="lead-plate"
            title="Stamped once. Every attempt at a step carries the same idempotency key, so its side effect lands once, the way a press stamps each sheet once."
            credit={`${PRESS.title}. ${PRESS.credit}`}
          />
          <section className="lead-side" aria-labelledby="h-failures">
            <h2 id="h-failures">Latest failures</h2>
            {failed.data?.length === 0 && <p className="story-deck quiet">No execution has failed. Nothing to report.</p>}
            {failed.data?.map((x) => (
              <article key={x.id} className="story">
                <h3><a href={`#/executions/${x.id}`}>{x.workflow} <span className="ver">v{x.version}</span> failed</a></h3>
                {x.error && <p className="story-deck">{x.error}</p>}
                <p className="story-byline"><span className="mono">{shortId(x.id)}</span> · {ago(x.updated_at, now)}</p>
              </article>
            ))}
            {!!failed.data?.length && <a className="link more" href={listHref('FAILED', '')}>All failed executions</a>}
          </section>
        </div>
      </section>

      <div className="second">
        <section className="second-col" aria-labelledby="h-duty">
          <h2 id="h-duty">On duty</h2>
          <Plate
            {...STREET}
            className="duty-plate"
            title={live.length ? `${plural(live.length, 'worker')} on the street, polling for work.` : 'The street is empty: no worker is polling.'}
            credit={`${STREET.title}. ${STREET.credit}`}
          />
          <ul className="brief">
            {live.map((w) => (
              <li key={w.id}>
                <span><span className="mono">{w.id}</span> <span className="muted">{w.queues.join(', ')}</span></span>
                <span className="muted">{ago(w.last_heartbeat, now)}</span>
              </li>
            ))}
          </ul>
          {silent > 0 && <a className="link more" href="#/workers">{plural(silent, 'silent worker')} not shown</a>}
        </section>


        <section className="second-col" aria-labelledby="h-running">
          <h2 id="h-running">Running now</h2>
          {running.data?.length === 0 && <p className="story-deck quiet">Nothing is running.</p>}
          <ul className="brief">
            {running.data?.map((x) => (
              <li key={x.id}>
                <a href={`#/executions/${x.id}`}><span className="brief-title">{x.workflow}</span> <span className="mono muted">{shortId(x.id)}</span></a>
                <span className="mono muted">{duration(now - Date.parse(x.created_at))}</span>
              </li>
            ))}
          </ul>
          {runningNow > (running.data?.length ?? 0) && <a className="link more" href={listHref('RUNNING', '')}>All {num(runningNow)} running</a>}
        </section>
        <section className="second-col" aria-labelledby="h-ledger">
          <h2 id="h-ledger">The ledger</h2>
          <table className="table numbers">
            <thead>
              <tr><th>Status</th><th className="num">Last 24 hours</th><th className="num">All time</th></tr>
            </thead>
            <tbody>
              {rows.map((s) => (
                <tr key={s}>
                  <td><a className="plain" href={listHref(s, '')}><StatusMark status={s} /></a></td>
                  <td className="num mono">{num(day.data?.[s] ?? 0)}</td>
                  <td className="num mono">{num(all.data?.[s] ?? 0)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </section>
      </div>
      <p className="imprint">Printed by chronos-server. Engravings are 19th-century and in the public domain.</p>
    </article>
  )
}
