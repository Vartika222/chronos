import { useEffect, useMemo, useRef, useState, type CSSProperties, type PointerEvent } from 'react'
import { isTerminal, useExecution, type WorkflowStep } from '../api'
import { pause, stateAt, tape, type Frame } from '../replay'
import { statusInfo, undoOf } from '../status'
import { duration } from '../time'
import { shortId } from './common'
import { layout } from './DagView'

const NODE_W = 150
const NODE_H = 40

const reducedMotion = () => typeof matchMedia === 'function' && matchMedia('(prefers-reduced-motion: reduce)').matches

export const describe = (f: Frame) =>
  [f.type === 'ATTEMPT_STARTED' ? 'claimed' : f.type.replaceAll('_', ' ').toLowerCase(), f.step, f.attempt && `attempt ${f.attempt}`, f.worker, f.then && `then ${statusInfo(f.then).label.toLowerCase()}`]
    .filter(Boolean)
    .join(' · ')

/**
 * The history tape deck: replays an execution's recorded history (plus worker claims) frame by frame,
 * lighting the graph as it goes. A running execution records: at the end of the tape it follows new events live.
 */
/** flat: just the panel, no CSS body or pointer tilt (on the front page, Deck3D gives it a real 3D body instead). */
export function TapeDeck({ id, autoplay = false, drive = null, flat = false }: { id: string; autoplay?: boolean; drive?: number | null; flat?: boolean }) {
  const { exec, workflow, attempts, history } = useExecution(id)
  const frames = useMemo(() => tape(history.data ?? [], attempts.data ?? []), [history.data, attempts.data])
  const n = frames.length
  const [cursor, setCursor] = useState<number | null>(null) // null: at the end, following new events
  const [playing, setPlaying] = useState(false)
  const pos = Math.min(cursor ?? n, n)

  const started = useRef(false)
  useEffect(() => {
    if (started.current || !n) return
    started.current = true
    if (autoplay && !reducedMotion()) {
      setCursor(0)
      setPlaying(true)
    }
  }, [n, autoplay])

  // Driven (the front page's scroll scrubs the tape): drive is a fraction of the tape, 0 to 1.
  useEffect(() => {
    if (drive == null || !n) return
    started.current = true
    setPlaying(false)
    const at = Math.round(drive * n)
    setCursor(at >= n ? null : at)
  }, [drive, n])

  useEffect(() => {
    if (!playing) return
    if (pos >= n) {
      setPlaying(false)
      setCursor(null)
      return
    }
    const t = setTimeout(() => setCursor(pos + 1), pause(frames, pos))
    return () => clearTimeout(t)
  }, [playing, pos, n, frames])

  const x = exec.data
  const recording = !!x && !isTerminal(x.status) && cursor === null
  const mode = drive != null ? 'Scrubbing' : playing ? 'Playing' : recording ? 'Recording' : pos >= n ? 'End of tape' : 'Paused'
  const frame = pos > 0 ? frames[pos - 1] : undefined
  const st = stateAt(frames, pos)
  const seek = (v: number) => {
    setPlaying(false)
    setCursor(v >= n ? null : Math.max(0, v))
  }
  const toggle = () => {
    if (playing) {
      setPlaying(false)
      setCursor(pos)
    } else {
      setCursor(pos >= n ? 0 : pos)
      setPlaying(true)
    }
  }
  const loadError = exec.error ?? history.error ?? attempts.error

  const body = (
    <div className={flat ? 'deck deck-flat' : 'deck'} role="group" aria-label="History tape deck">
      {!flat && (
        <>
          {EDGES.map((z) => <div key={z} className="deck-slice" style={{ '--z': z } as CSSProperties} aria-hidden="true" />)}
          <div className="deck-sheen" aria-hidden="true" />
          <svg className="deck-stamp" viewBox="0 0 120 120" aria-hidden="true">
            <path d={scallop(60, 60, 56, 50, 20)} />
            <text x="60" y="54" className="deck-stamp-small">RECORDED BY</text>
            <text x="60" y="76" className="deck-stamp-big">CHRONOS</text>
          </svg>
        </>
      )}
      <div className="deck-face">
        <div className="deck-grille" aria-hidden="true" />
        <div className="deck-screen">
          <div className="deck-top">
            <span className="deck-mode" data-mode={recording ? 'rec' : playing ? 'play' : 'idle'}>
              <i aria-hidden="true" />
              {mode}
            </span>
            <span>{x ? `${x.workflow} v${x.version} · ${shortId(x.id)}` : shortId(id)}</span>
          </div>
          {loadError ? (
            <p className="deck-msg">Couldn’t load this tape: {loadError.message}</p>
          ) : !workflow.data || !history.data ? (
            <p className="deck-msg">Threading the tape…</p>
          ) : (
            <>
              <MiniGraph steps={workflow.data.steps} states={st.steps} frames={frames} pos={pos} />
              <Wave frames={frames} pos={pos} />
            </>
          )}
          <div className="deck-readout" aria-live={playing ? 'off' : 'polite'}>
            <div className="deck-event">
              <span>{frame ? describe(frame) : n ? 'start of tape' : '—'}</span>
              <span className="deck-count">{pos}/{n}</span>
            </div>
            <div className="deck-sub">
              {frame?.error ? <span className="deck-err">{frame.error}</span> : <span>{statusInfo(st.workflow).label.toLowerCase()}</span>}
              {frame && n > 0 && <span>+{duration(frame.at - frames[0].at)}</span>}
            </div>
          </div>
        </div>
      </div>
      <div className="deck-controls">
        <button type="button" onClick={() => seek(0)} disabled={!n} aria-label="Rewind to start"><Icon d="M3 2h2v12H3zM14 2v12L6 8z" /></button>
        <button type="button" onClick={() => seek(pos - 1)} disabled={!n} aria-label="Step back"><Icon d="M12 2v12L4 8z" /></button>
        <button type="button" className="deck-play" onClick={toggle} disabled={!n} aria-label={playing ? 'Pause' : 'Play'}>
          {playing ? <Icon d="M4 2h3v12H4zM9 2h3v12H9z" /> : <Icon d="M4 2v12l10-6z" />}
        </button>
        <button type="button" onClick={() => seek(pos + 1)} disabled={!n} aria-label="Step forward"><Icon d="M4 2v12l8-6z" /></button>
        <button type="button" onClick={() => seek(n)} disabled={!n} aria-label={x && !isTerminal(x.status) ? 'Jump to live' : 'Jump to end'}><Icon d="M2 2v12l8-6zM11 2h2v12h-2z" /></button>
        <input
          type="range"
          min={0}
          max={n}
          value={pos}
          disabled={!n}
          onChange={(e) => seek(Number(e.target.value))}
          aria-label="Tape position"
          aria-valuetext={`${pos} of ${n} events`}
          style={{ '--fill': `${n ? (pos / n) * 100 : 0}%` } as CSSProperties}
        />
      </div>
    </div>
  )
  if (flat) return body
  return (
    <div className="deck-stage" onPointerMove={tilt} onPointerLeave={untilt}>
      <div className="deck-floor" aria-hidden="true" />
      {body}
    </div>
  )
}

// The body's thickness: stacked slices behind the face.
const EDGES = [1, 2, 3, 4, 5, 6, 7]

const canTilt = () => typeof matchMedia === 'function' && matchMedia('(hover: hover) and (prefers-reduced-motion: no-preference)').matches

/** Leans the deck toward the pointer (CSS variables only, no re-render). */
function tilt(e: PointerEvent<HTMLDivElement>) {
  if (!canTilt()) return
  const r = e.currentTarget.getBoundingClientRect()
  e.currentTarget.style.setProperty('--px', (((e.clientX - r.left) / r.width) * 2 - 1).toFixed(3))
  e.currentTarget.style.setProperty('--py', (((e.clientY - r.top) / r.height) * 2 - 1).toFixed(3))
}
function untilt(e: PointerEvent<HTMLDivElement>) {
  e.currentTarget.style.removeProperty('--px')
  e.currentTarget.style.removeProperty('--py')
}

function Icon({ d }: { d: string }) {
  return (
    <svg viewBox="0 0 16 16" width="16" height="16" aria-hidden="true">
      <path d={d} fill="currentColor" />
    </svg>
  )
}

/** A postage-stamp edge: a circle with `bumps` scallops between radius r and rIn. */
function scallop(cx: number, cy: number, r: number, rIn: number, bumps: number) {
  const pts: string[] = []
  for (let i = 0; i <= bumps * 8; i++) {
    const a = (i / (bumps * 8)) * Math.PI * 2
    const rr = rIn + (r - rIn) * Math.abs(Math.cos((a * bumps) / 2))
    pts.push(`${(cx + rr * Math.cos(a)).toFixed(2)},${(cy + rr * Math.sin(a)).toFixed(2)}`)
  }
  return `M${pts.join('L')}Z`
}

function MiniGraph({ steps, states, frames, pos }: { steps: WorkflowStep[]; states: Record<string, string>; frames: Frame[]; pos: number }) {
  // The console's layout, packed tighter: the screen is small, so columns sit one short gap apart.
  const at = Object.fromEntries(Object.entries(layout(steps)).map(([k, p]) => [k, { x: (p.x / 236) * (NODE_W + 34), y: (p.y / 92) * (NODE_H + 16) }]))
  const xs = steps.map((s) => at[s.id].x)
  const ys = steps.map((s) => at[s.id].y)
  const pad = 10
  const minX = Math.min(...xs) - pad
  const minY = Math.min(...ys) - pad
  const w = Math.max(...xs) - minX + NODE_W + pad
  const h = Math.max(...ys) - minY + NODE_H + pad
  const tries = (step: string) => frames.slice(0, pos).filter((f) => f.type === 'ATTEMPT_STARTED' && f.step === step).length
  const status = (step: string) => states[step] ?? 'PENDING'
  return (
    <svg className="deck-graph" viewBox={`${minX} ${minY} ${w} ${h}`} role="img"
      aria-label={steps.map((s) => `${s.id} ${statusInfo(status(s.id)).label}${states[undoOf(s.id)] ? `, undo ${statusInfo(states[undoOf(s.id)]).label}` : ''}`).join(', ')}>
      {steps.flatMap((s) =>
        (s.depends_on ?? []).map((d) => {
          const a = at[d], b = at[s.id]
          const x1 = a.x + NODE_W, y1 = a.y + NODE_H / 2, x2 = b.x, y2 = b.y + NODE_H / 2, mx = (x1 + x2) / 2
          return <path key={`${d}-${s.id}`} className="deck-edge" data-on={status(d) === 'COMPLETED' || undefined} d={`M${x1},${y1} C${mx},${y1} ${mx},${y2} ${x2},${y2}`} />
        }),
      )}
      {steps.map((s) => {
        const p = at[s.id]
        const k = tries(s.id)
        const undo = states[undoOf(s.id)] // its compensation step, once scheduled
        return (
          <g key={s.id} className="deck-node" data-status={status(s.id)} data-undo={undo} transform={`translate(${p.x},${p.y})`}>
            <rect width={NODE_W} height={NODE_H} rx={NODE_H / 2} />
            <text x={16} y={NODE_H / 2 + 7}>{s.id}</text>
            {k > 1 && <text className="deck-tries" x={NODE_W - (undo ? 40 : 14)} y={NODE_H / 2 + 7}>×{k}</text>}
            {undo && <text className="deck-tries" x={NODE_W - 14} y={NODE_H / 2 + 7}>↺</text>}
          </g>
        )
      })}
    </svg>
  )
}

const HEIGHT: Record<string, number> = { ATTEMPT_STARTED: 22, STEP_SCHEDULED: 14, STEP_COMPLETED: 32 }

/** Every frame as a bar at its real time; played bars are lit, the cursor marks the playhead. */
function Wave({ frames, pos }: { frames: Frame[]; pos: number }) {
  if (!frames.length) return <div className="deck-wave deck-wave-empty">blank tape</div>
  const t0 = frames[0].at
  const span = Math.max(frames.at(-1)!.at - t0, 1)
  const xOf = (f: Frame) => 4 + ((f.at - t0) / span) * 992
  const head = pos > 0 ? xOf(frames[pos - 1]) : 2
  return (
    <svg className="deck-wave" viewBox="0 0 1000 44" preserveAspectRatio="none" aria-hidden="true">
      {frames.map((f, i) => {
        const hgt = HEIGHT[f.type] ?? 40
        return <rect key={i} x={xOf(f) - 3} y={44 - hgt} width={6} height={hgt} data-on={i < pos || undefined} />
      })}
      <rect className="deck-head" x={head - 1} y={0} width={2} height={44} />
    </svg>
  )
}
