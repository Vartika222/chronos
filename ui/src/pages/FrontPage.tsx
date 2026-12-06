import { useState } from 'react'
import { useCounts, useExecutions, useWorkers } from '../api'
import { ErrorNote, StatusMark, shortId } from '../components/common'
import { TapeDeck } from '../components/TapeDeck'
import { listHref } from '../route'
import { EXEC_FILTERS } from '../status'
import { ago, clock, duration, useNow } from '../time'

const DAY_MS = 24 * 60 * 60 * 1000
const SILENT_MS = 60_000 // same rule as the Workers page

const num = (n: number) => n.toLocaleString()
const plural = (n: number, word: string) => `${num(n)} ${word}${n === 1 ? '' : 's'}`
const sum = (c: Record<string, number>) => Object.values(c).reduce((a, b) => a + b, 0)
const failures = (c: Record<string, number>) => (c.FAILED ?? 0) + (c.TIMED_OUT ?? 0)

/** The headline: the most important fact about the last day. */
export function headline(day: Record<string, number>, runningNow: number): string {
  const failed = failures(day)
  if (failed > 0) return `${plural(failed, 'execution')} failed in the last day`
  if (runningNow > 0) return `${num(runningNow)} running, nothing failed`
  if (sum(day) === 0) return 'A quiet day: nothing ran'
  return `${plural(day.COMPLETED ?? 0, 'execution')} completed, none failed`
}

/** A one-line summary of the last day. */
export function deck(day: Record<string, number>, liveWorkers: number): string {
  return `${num(day.COMPLETED ?? 0)} completed and ${num(failures(day))} failed since this time yesterday, with ${plural(liveWorkers, 'worker')} on duty.`
}

/** The last day's numbers as a sentence. */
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

export function FrontPage() {
  const now = useNow()
  const minute = Math.floor(now / 60_000) * 60_000 // keeps the query key stable for a minute
  const day = useCounts(new Date(minute - DAY_MS).toISOString())
  const all = useCounts()
  const failed = useExecutions('FAILED', '', 4)
  const running = useExecutions('RUNNING', '', 6)
  const recent = useExecutions('', '', 6)
  const workers = useWorkers()
  const [picked, setPicked] = useState<string | null>(null)

  const runningNow = all.data?.RUNNING ?? 0
  const live = (workers.data ?? [])
    .filter((w) => now - Date.parse(w.last_heartbeat) <= SILENT_MS)
    .sort((a, b) => b.last_heartbeat.localeCompare(a.last_heartbeat))
  const silent = (workers.data?.length ?? 0) - live.length
  const rows = [...EXEC_FILTERS, ...(all.data?.TIMED_OUT ? ['TIMED_OUT' as const] : [])]
  const err = day.error ?? all.error ?? failed.error ?? running.error ?? workers.error ?? recent.error
  const tapeId = picked ?? recent.data?.[0]?.id

  return (
    <div className="front">
      <section className="hero" aria-labelledby="h-hero">
        <div className="ghost" aria-hidden="true">Chronos</div>
        <div className="hero-text">
          <h1 id="h-hero">{day.data && all.data ? headline(day.data, runningNow) : 'Reading the ledger…'}</h1>
          {day.data && workers.data && <p className="hero-lede">{lede(day.data, runningNow, live.length)}</p>}
          <div className="hero-cta">
            <a className="pill" href="#/executions">Open executions</a>
            <a className="btn" href="#/workers">Workers</a>
          </div>
          <p className="hero-meta">Updated {clock(new Date(now).toISOString())} · refreshed every 2 s</p>
        </div>

        <div className="hero-device">
          {tapeId ? (
            <TapeDeck key={tapeId} id={tapeId} autoplay />
          ) : (
            <p className="note">{recent.data ? 'No executions yet, so there is no tape to play. Start one with go run ./examples/order -start 5.' : 'Loading tapes…'}</p>
          )}
          {!!recent.data?.length && (
            <div className="tapes" role="group" aria-label="Choose an execution to replay">
              {recent.data.map((x) => (
                <button type="button" key={x.id} aria-pressed={x.id === tapeId} onClick={() => setPicked(x.id)} title={`${x.workflow} ${x.id}`}>
                  <StatusMark status={x.status} />
                  <span>{x.workflow}</span>
                  <span className="mono muted">{shortId(x.id)}</span>
                </button>
              ))}
            </div>
          )}
          {tapeId && <a className="link" href={`#/executions/${tapeId}`}>Open this execution</a>}
        </div>
      </section>

      {err && <ErrorNote error={err} what="the front page" />}

      <div className="band">
        <section aria-labelledby="h-running">
          <h2 id="h-running">Running now</h2>
          {running.data?.length === 0 && <p className="quiet">Nothing is running.</p>}
          <ul className="brief">
            {running.data?.map((x) => (
              <li key={x.id}>
                <a href={`#/executions/${x.id}`}>{x.workflow} <span className="mono muted">{shortId(x.id)}</span></a>
                <span className="mono muted">{duration(now - Date.parse(x.created_at))}</span>
              </li>
            ))}
          </ul>
          {runningNow > (running.data?.length ?? 0) && <a className="link" href={listHref('RUNNING', '')}>All {num(runningNow)} running</a>}
        </section>

        <section aria-labelledby="h-failures">
          <h2 id="h-failures">Latest failures</h2>
          {failed.data?.length === 0 && <p className="quiet">No execution has failed.</p>}
          <ul className="brief brief-stories">
            {failed.data?.map((x) => (
              <li key={x.id}>
                <a href={`#/executions/${x.id}`}>{x.workflow} <span className="ver">v{x.version}</span></a>
                {x.error && <p className="brief-error">{x.error}</p>}
                <span className="mono muted">{shortId(x.id)} · {ago(x.updated_at, now)}</span>
              </li>
            ))}
          </ul>
          {!!failed.data?.length && <a className="link" href={listHref('FAILED', '')}>All failed executions</a>}
        </section>

        <section aria-labelledby="h-duty">
          <h2 id="h-duty">On duty</h2>
          {workers.data && live.length === 0 && <p className="quiet">No worker has polled in the last minute. Queued steps wait until one does.</p>}
          <ul className="brief">
            {live.map((w) => (
              <li key={w.id}>
                <span><span className="mono">{w.id}</span> <span className="muted">{w.queues.join(', ')}</span></span>
                <span className="mono muted">{ago(w.last_heartbeat, now)}</span>
              </li>
            ))}
          </ul>
          {silent > 0 && <a className="link" href="#/workers">{plural(silent, 'silent worker')} not shown</a>}
        </section>
      </div>

      <section className="ledger" aria-labelledby="h-ledger">
        <div className="ledger-text">
          <h2 id="h-ledger">The ledger</h2>
          {day.data && workers.data && <p>{deck(day.data, live.length)}</p>}
          <p className="muted">
            Every step runs at least once. A worker that dies is found within one 30-second lease and its step runs again elsewhere; a late
            result from a worker that lost its lease is refused.
          </p>
        </div>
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
  )
}
