import { lazy, Suspense, useEffect, useRef, useState } from 'react'
import { DEMO, useCounts, useExecutions, useWorkers } from '../api'
import { ErrorNote, StatusMark, shortId } from '../components/common'
import { StartRun } from '../components/LiveRun'
import { listHref } from '../route'
import { EXEC_FILTERS } from '../status'
import { ago, duration, useNow } from '../time'

// three.js is large: only the front page loads it, and only after the rest of the page.
const Deck3D = lazy(() => import('../components/Deck3D'))

const DAY_MS = 24 * 60 * 60 * 1000
const SILENT_MS = 60_000 // same rule as the Workers page
const DUTY = 6 // live workers listed before "All workers"

const num = (n: number) => n.toLocaleString()
const plural = (n: number, word: string) => `${num(n)} ${word}${n === 1 ? '' : 's'}`
const sum = (c: Record<string, number>) => Object.values(c).reduce((a, b) => a + b, 0)
const failures = (c: Record<string, number>) => (c.FAILED ?? 0) + (c.TIMED_OUT ?? 0) + (c.COMPENSATION_FAILED ?? 0)

/** The headline: the most important fact about the last day. */
export function headline(day: Record<string, number>, runningNow: number): string {
  const failed = failures(day)
  if (day.COMPENSATION_FAILED) return `${plural(day.COMPENSATION_FAILED, 'execution')} could not be fully undone`
  if (failed > 0) return `${plural(failed, 'execution')} failed in the last day`
  if (runningNow > 0) return `${num(runningNow)} running, nothing failed`
  if (sum(day) === 0) return 'A quiet day: nothing ran'
  return `${plural(day.COMPLETED ?? 0, 'execution')} completed, none failed`
}

/** The last day's numbers as a sentence. */
export function lede(day: Record<string, number>, runningNow: number, liveWorkers: number): string {
  const parts = [`${num(day.COMPLETED ?? 0)} completed`, `${num(day.FAILED ?? 0)} failed`]
  if (day.TIMED_OUT) parts.push(`${num(day.TIMED_OUT)} timed out`)
  if (day.COMPENSATION_FAILED) parts.push(`${num(day.COMPENSATION_FAILED)} could not be fully undone`)
  parts.push(`${num(day.CANCELLED ?? 0)} ${day.CANCELLED === 1 ? 'was' : 'were'} cancelled`)
  const last = parts.pop()
  return (
    `In the last 24 hours Chronos started ${plural(sum(day), 'execution')}: ${parts.join(', ')} and ${last}. ` +
    `${runningNow === 1 ? '1 is' : `${num(runningNow)} are`} running now, on ${plural(liveWorkers, 'live worker')}.`
  )
}

// How Chronos records, told beside the deck while the scroll scrubs its tape.
const CHAPTERS = [
  {
    title: 'Every change is written down',
    body: 'Each state change commits in one transaction with its history event. Nothing in Chronos happens off the record, so the history is the execution.',
  },
  {
    title: 'Workers claim, then hold a lease',
    body: 'A worker long-polls its queue and claims a step with SKIP LOCKED. It holds a 30-second lease and a fencing token, and heartbeats to keep them.',
  },
  {
    title: 'When a worker dies, its lease runs out',
    body: 'The sweeper finds the expired lease, writes LEASE_EXPIRED and schedules the step again for any worker. A late result from the old worker carries a stale token and is refused.',
  },
  {
    title: 'So any run can be replayed',
    body: 'Scrub the tape to any moment and see the graph exactly as the engine saw it. A running execution keeps recording at the end of the tape.',
  },
]

// Below this width, or with reduced motion, the story is plain stacked text and nothing is scroll-driven.
const STILL = '(max-width: 960px), (prefers-reduced-motion: reduce)'

const SPRING = 5.5 // stiffness: a beat plays in about 1 s

/**
 * Tells a new wheel gesture from the momentum a trackpad keeps sending after the fingers lift: momentum only slows,
 * so a new gesture comes after a real pause, or as a rise in speed once the last step has had time to play.
 * Speed is taken over 60 ms or more, because a busy browser merges events or delivers them in clumps.
 */
export function gestures() {
  let last = -Infinity, speed = 0, began = -Infinity, from = 0, sum = 0
  return (t: number, delta: number) => {
    const paused = t - last > 400
    last = t
    if (paused) {
      began = from = t
      speed = sum = 0
      return true
    }
    sum += Math.abs(delta)
    if (t - from < 60) return false
    const s = sum / (t - from) // px per ms
    from = t
    sum = 0
    const fresh = t - began > 800 && s > speed * 1.5 + 0.3
    speed = Math.max(s, speed * 0.75)
    if (fresh) began = t
    return fresh
  }
}
const ease = (x: number) => { const k = Math.min(1, Math.max(0, x)); return k * k * (3 - 2 * k) }

/**
 * Pins the hero and tells the story as you scroll. Scroll only picks the beat; a spring then plays the move to it,
 * so wherever scrolling stops, the page comes to rest on one whole chapter, and one wheel gesture is one beat. On wide screens the deck moves from the
 * right column to the centre, holds there for one beat, then goes on to the left while the chapters follow on
 * the right, the deck turning to face the text (look: -1 left, 0 ahead, +1 right). The tape scrubs throughout.
 */
function useScrollStory() {
  const ref = useRef<HTMLElement>(null)
  const [drive, setDrive] = useState<number | null>(null)
  const look = useRef(-1)
  useEffect(() => {
    const el = ref.current
    if (!el) return
    const mq = typeof matchMedia === 'function' ? matchMedia(STILL) : null
    let raf = 0
    let before = 0, at = -1, v = 0 // the spring: where the story is, in beats (-1: not placed yet), and its speed
    let moved = { x: 0, y: 0 } // the device's current travel, taken off when measuring where it rests
    const update = (t: number) => {
      raf = 0
      const chapters = el.querySelectorAll<HTMLElement>('.chapter')
      const device = el.querySelector<HTMLElement>('.hero-device')
      if (!mq || mq.matches) {
        chapters.forEach((c) => c.removeAttribute('style'))
        device?.removeAttribute('style')
        moved = { x: 0, y: 0 }
        at = -1
        look.current = -1
        setDrive(null)
        return
      }
      const r = el.getBoundingClientRect()
      const scrolled = Math.min(1, Math.max(0, -r.top / Math.max(1, r.height - innerHeight)))
      const last = chapters.length - 1
      const pin = el.querySelector<HTMLElement>('.scrolly-pin')!
      const travel = getComputedStyle(pin).getPropertyValue('--travel').trim() === '1' // set by CSS where both sides have room
      // Story beats: hero, (wide screens) the deck alone at the centre, then each chapter.
      const beats = travel ? last + 1 : last
      const target = Math.round(scrolled * beats)
      if (at < 0) at = target
      const dt = before ? Math.min(0.1, (t - before) / 1000) : 0.016
      // Critically damped spring, solved exactly: no overshoot, and the same speed at any frame rate.
      const gap = at - target, c = v + SPRING * gap, fade = Math.exp(-SPRING * dt)
      at = target + (gap + c * dt) * fade
      v = (v - SPRING * c * dt) * fade
      const resting = Math.abs(target - at) < 0.002 && Math.abs(v) < 0.02
      if (resting) { at = target; v = 0 }
      const p = at / beats
      chapters.forEach((c, i) => {
        const d = at - (travel && i ? i + 1 : i)
        const o = Math.max(0, 1 - Math.abs(d) * 2.2) // gone by halfway, so two chapters never overlap
        c.style.opacity = o.toFixed(3)
        c.style.transform = `translate3d(0, ${(-d * 56).toFixed(1)}px, 0)`
        c.style.pointerEvents = o > 0.5 ? 'auto' : 'none'
      })
      const t1 = travel ? ease(at) : 0 // to the centre as the hero gives way
      const t2 = travel ? ease(at - 1) : 0 // then on to the left as chapter one arrives
      if (device) {
        const deck = device.querySelector('.deck3d') ?? device
        const b = deck.getBoundingClientRect(), dv = device.getBoundingClientRect(), pr = pin.getBoundingClientRect()
        const left = dv.left - moved.x // where the device column rests
        const toCentre = pr.left + pr.width / 2 - (left + dv.width / 2)
        const toLeft = pr.left - left // the device column, mirrored
        const dy = pr.top + pr.height / 2 - (b.top + b.height / 2 - moved.y) // centred, the picker below it having faded
        const x = toCentre * t1 + (toLeft - toCentre) * t2
        moved = { x, y: dy * t1 }
        device.style.transform = t1 ? `translate3d(${moved.x.toFixed(1)}px, ${moved.y.toFixed(1)}px, 0)` : ''
        device.style.setProperty('--away', t1.toFixed(3))
        device.toggleAttribute('data-away', t1 > 0.4)
      }
      look.current = -1 + t1 + t2 // faces the hero, then straight ahead, then the chapters on the right
      const start = 0.5 / last // the tape starts scrubbing halfway to the first chapter
      setDrive(p < start ? null : Math.round(((p - start) / (1 - start)) * 100) / 100)
      before = resting ? 0 : t
      if (!resting) raf = requestAnimationFrame(update)
    }
    // Inside the story one wheel or trackpad gesture is one beat, however hard the flick; its momentum is swallowed.
    // Touch, keys and the scrollbar scroll as usual.
    const isNew = gestures()
    let free = true // this gesture scrolls the page as usual
    let below = false // the page was last seen past the story
    const wheel = (e: WheelEvent) => {
      if (!mq || mq.matches || e.ctrlKey || !e.deltaY || Math.abs(e.deltaX) > Math.abs(e.deltaY)) return
      const fresh = isNew(e.timeStamp, e.deltaY)
      const top = el.offsetTop, range = el.offsetHeight - innerHeight, y = scrollY - top
      const travel = getComputedStyle(el.querySelector('.scrolly-pin')!).getPropertyValue('--travel').trim() === '1'
      const beats = el.querySelectorAll('.chapter').length - (travel ? 0 : 1)
      const go = (beat: number) => {
        free = below = false
        scrollTo({ top: beat ? top + (range * beat) / beats : 0, behavior: 'smooth' })
      }
      if (y > range + 2) { // below the story: coming back up stops at its last chapter
        if (fresh) free = true
        below = free
        if (!free) e.preventDefault()
        return
      }
      if (below && e.deltaY < 0) go(beats)
      else if (fresh) {
        const next = Math.round((Math.max(0, y) / range) * beats) + Math.sign(e.deltaY)
        free = next < 0 || next > beats
        if (!free) go(next)
      }
      if (!free) e.preventDefault()
    }
    const on = () => (raf ||= requestAnimationFrame(update))
    update(0)
    addEventListener('scroll', on, { passive: true })
    addEventListener('resize', on)
    addEventListener('wheel', wheel, { passive: false })
    mq?.addEventListener('change', on)
    return () => {
      cancelAnimationFrame(raf)
      removeEventListener('scroll', on)
      removeEventListener('resize', on)
      removeEventListener('wheel', wheel)
      mq?.removeEventListener('change', on)
    }
  }, [])
  return { ref, drive, look }
}

export function FrontPage() {
  const now = useNow()
  const minute = Math.floor(now / 60_000) * 60_000 // keeps the query key stable for a minute
  const day = useCounts(new Date(minute - DAY_MS).toISOString())
  const all = useCounts()
  const failed = useExecutions('FAILED', '', 4)
  const running = useExecutions('RUNNING', '', 6)
  const recent = useExecutions('', '', 3)
  const workers = useWorkers()
  const [picked, setPicked] = useState<string | null>(null)

  const runningNow = all.data?.RUNNING ?? 0
  const live = (workers.data ?? [])
    .filter((w) => now - Date.parse(w.last_heartbeat) <= SILENT_MS)
    .sort((a, b) => b.last_heartbeat.localeCompare(a.last_heartbeat))
  const silent = (workers.data?.length ?? 0) - live.length
  const rows = EXEC_FILTERS
  const err = day.error ?? all.error ?? failed.error ?? running.error ?? workers.error ?? recent.error
  const tapeId = picked ?? recent.data?.[0]?.id
  const story = useScrollStory()
  const band = useRef<HTMLDivElement>(null)

  return (
    <div className="front">
      <section className="scrolly" ref={story.ref} aria-labelledby="h-hero">
        <div className="scrolly-pin">
        <div className="ghost" aria-hidden="true">Chronos</div>
        <div className="scrolly-text">
        <div className="chapter chapter-hero">
          <h1 id="h-hero">{day.data && all.data ? headline(day.data, runningNow) : 'Reading the ledger…'}</h1>
          {day.data && workers.data && <p className="hero-lede">{lede(day.data, runningNow, live.length)}</p>}
          <div className="hero-cta">
            {DEMO && <StartRun />}
            <a className={DEMO ? 'btn' : 'btn btn-primary'} href="#/executions">Open executions</a>
            {!DEMO && <button type="button" className="btn" onClick={() => band.current?.scrollIntoView()}>Skip to live status</button>}
          </div>
        </div>
        {CHAPTERS.map((c) => (
          <div className="chapter" key={c.title}>
            <h2>{c.title}</h2>
            <p>{c.body}</p>
          </div>
        ))}
        </div>

        <div className="hero-device">
          {tapeId ? (
            <Suspense fallback={<div className="deck3d" />}>
              <Deck3D id={tapeId} drive={story.drive} look={story.look} />
            </Suspense>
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
        </div>
      </section>

      {err && <ErrorNote error={err} what="the front page" />}

      <div className="band" ref={band}>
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
          {DEMO && <div className="actions"><StartRun label="Run an order" /><StartRun workflow="refund" label="Run a refund" quiet /></div>}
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
            {live.slice(0, DUTY).map((w) => (
              <li key={w.id}>
                <span><span className="mono">{w.id}</span> <span className="muted">{w.queues.join(', ')}</span></span>
                <span className="mono muted">{ago(w.last_heartbeat, now)}</span>
              </li>
            ))}
          </ul>
          {live.length + silent > Math.min(live.length, DUTY) && <a className="link" href="#/workers">All {plural(live.length + silent, 'worker')}</a>}
        </section>
      </div>

      <section className="ledger" aria-labelledby="h-ledger">
        <h2 id="h-ledger">Totals</h2>
        <table className="table numbers">
          <thead>
            <tr><th>Status</th><th className="num">Last 24 hours</th><th className="num">All time</th></tr>
          </thead>
          <tbody>
            {rows.map((s) => (
              <tr key={s} data-zero={!day.data?.[s] && !all.data?.[s] ? true : undefined}>
                <td><a className="plain" href={listHref(s, '')}><StatusMark status={s} /></a></td>
                <td className="num">{num(day.data?.[s] ?? 0)}</td>
                <td className="num">{num(all.data?.[s] ?? 0)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </section>
    </div>
  )
}
