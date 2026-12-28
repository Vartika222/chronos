import type { Attempt, StepState } from './api'

// One table for every status the UI draws. Tone is emphasis: fg (white), live (the one cyan spark),
// alert (inverted: white plate, black type; the system has no warm colour), critical (alert with a second ring:
// worse than failed, a person must look), muted (steel). Mark is shape, so status never relies on colour alone.
export type Tone = 'fg' | 'live' | 'alert' | 'critical' | 'muted'
export type Mark = 'solid' | 'ring' | 'pulse' | 'dashed' | 'dotted' | 'slash' | 'clock' | 'undo' | 'cross'

export const STATUS: Record<string, { label: string; tone: Tone; mark: Mark }> = {
  RUNNING: { label: 'Running', tone: 'live', mark: 'pulse' },
  COMPENSATING: { label: 'Compensating', tone: 'live', mark: 'undo' }, // failed or timed out, undoing its started steps
  COMPLETED: { label: 'Completed', tone: 'fg', mark: 'solid' },
  FAILED: { label: 'Failed', tone: 'alert', mark: 'solid' },
  TIMED_OUT: { label: 'Timed out', tone: 'alert', mark: 'clock' },
  CANCELLED: { label: 'Cancelled', tone: 'muted', mark: 'slash' },
  COMPENSATION_FAILED: { label: 'Compensation failed', tone: 'critical', mark: 'cross' }, // an undo step gave up: check by hand
  // step-only
  PENDING: { label: 'Pending', tone: 'muted', mark: 'dotted' },
  QUEUED: { label: 'Queued', tone: 'fg', mark: 'ring' },
  RETRYING: { label: 'Retrying', tone: 'alert', mark: 'ring' },
  WAITING: { label: 'Waiting', tone: 'fg', mark: 'clock' }, // a timer or signal-wait step
  SKIPPED: { label: 'Skipped', tone: 'muted', mark: 'slash' }, // its branch wasn't taken
  // attempt results
  LEASE_EXPIRED: { label: 'Lease expired', tone: 'alert', mark: 'dashed' },
  // workers
  ACTIVE: { label: 'Active', tone: 'fg', mark: 'solid' },
  SILENT: { label: 'Silent', tone: 'muted', mark: 'dotted' },
}

export const statusInfo = (s: string) => STATUS[s] ?? { label: s, tone: 'muted' as Tone, mark: 'ring' as Mark }

export const EXEC_FILTERS = ['RUNNING', 'COMPENSATING', 'COMPLETED', 'FAILED', 'TIMED_OUT', 'CANCELLED', 'COMPENSATION_FAILED'] as const

/** The id of a step's compensation (undo) step, as it appears in the steps list, attempts and history. */
export const undoOf = (step: string) => (step.endsWith(':compensate') ? step : `${step}:compensate`)

/** The live status of a step: the stored status, refined by its attempts while it is SCHEDULED. */
export function stepStatus(state: StepState | undefined, attempts: Attempt[]): string {
  if (!state) return 'PENDING'
  if (state.status !== 'SCHEDULED') return state.status
  if (attempts.some((a) => !a.ended_at)) return 'RUNNING'
  return attempts.length > 0 ? 'RETRYING' : 'QUEUED'
}
