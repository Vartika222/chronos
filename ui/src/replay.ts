import type { Attempt, HistoryEvent } from './api'
import { undoOf } from './status'

/** One moment on the tape: a history event, or a worker claiming a step (claims live in attempts, not history). */
export interface Frame {
  at: number
  type: string
  step?: string
  attempt?: number
  worker?: string
  error?: string
  then?: string // WORKFLOW_COMPENSATING: the status the run ends with once undone
}

const str = (v: unknown) => (v == null || v === '' ? undefined : String(v))

/** History and attempt starts on one time line. The sort is stable, so same-instant history keeps its seq order. */
export function tape(history: HistoryEvent[], attempts: Attempt[]): Frame[] {
  const frames: Frame[] = history.map((e) => ({
    at: Date.parse(e.at),
    type: e.type,
    step: str(e.data?.step_id),
    attempt: e.data?.attempt == null ? undefined : Number(e.data.attempt),
    worker: str(e.data?.worker_id),
    error: str(e.data?.error) ?? str(e.data?.reason),
    then: str(e.data?.then),
  }))
  for (const a of attempts)
    frames.push({ at: Date.parse(a.started_at), type: 'ATTEMPT_STARTED', step: a.step_id, attempt: a.attempt, worker: a.worker_id })
  return frames.sort((a, b) => a.at - b.at)
}

/** Workflow and step statuses after the first n frames have played. */
export function stateAt(frames: Frame[], n: number): { workflow: string; steps: Record<string, string> } {
  let workflow = 'PENDING'
  const steps: Record<string, string> = {}
  for (const f of frames.slice(0, n)) {
    const s = f.step
    switch (f.type) {
      case 'WORKFLOW_STARTED': workflow = 'RUNNING'; break
      case 'STEP_SCHEDULED': if (s) steps[s] = 'QUEUED'; break
      case 'ATTEMPT_STARTED': if (s) steps[s] = 'RUNNING'; break
      case 'STEP_COMPLETED': if (s) steps[s] = 'COMPLETED'; break
      case 'STEP_SKIPPED': if (s) steps[s] = 'SKIPPED'; break
      case 'ATTEMPT_FAILED':
      case 'LEASE_EXPIRED': if (s) steps[s] = 'RETRYING'; break
      case 'STEP_FAILED': if (s) steps[s] = 'FAILED'; break
      case 'STEP_TIMED_OUT': if (s) steps[s] = 'TIMED_OUT'; break
      case 'COMPENSATION_SCHEDULED': if (s) steps[undoOf(s)] = 'QUEUED'; break
      default:
        if (f.type.startsWith('WORKFLOW_')) {
          workflow = f.type.slice('WORKFLOW_'.length) // COMPLETED | FAILED | CANCELLED | TIMED_OUT | COMPENSATING | COMPENSATION_FAILED
          if (workflow !== 'COMPLETED')
            for (const k in steps) if (steps[k] === 'QUEUED' || steps[k] === 'RUNNING' || steps[k] === 'RETRYING') steps[k] = 'CANCELLED'
        }
    }
  }
  return { workflow, steps }
}

/** Playback pause before showing frame i: longer real gaps (a 30 s lease expiry) feel longer, within bounds. */
export const pause = (frames: Frame[], i: number) =>
  i <= 0 ? 400 : Math.min(1100, Math.max(260, 260 + (frames[i].at - frames[i - 1].at) / 40))
