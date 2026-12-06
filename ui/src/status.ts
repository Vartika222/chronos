import type { Attempt, StepState } from './api'

// One table for every status the UI draws. Tone is emphasis: fg (white), live (the one cyan spark),
// alert (inverted: white plate, black type; the system has no warm colour), muted (steel).
// Mark is shape, so status never relies on colour alone.
export type Tone = 'fg' | 'live' | 'alert' | 'muted'
export type Mark = 'solid' | 'ring' | 'pulse' | 'dashed' | 'dotted' | 'slash' | 'clock'

export const STATUS: Record<string, { label: string; tone: Tone; mark: Mark }> = {
  RUNNING: { label: 'Running', tone: 'live', mark: 'pulse' },
  COMPLETED: { label: 'Completed', tone: 'fg', mark: 'solid' },
  FAILED: { label: 'Failed', tone: 'alert', mark: 'solid' },
  CANCELLED: { label: 'Cancelled', tone: 'muted', mark: 'slash' },
  TIMED_OUT: { label: 'Timed out', tone: 'alert', mark: 'clock' }, // phase 5
  // step-only
  PENDING: { label: 'Pending', tone: 'muted', mark: 'dotted' },
  QUEUED: { label: 'Queued', tone: 'fg', mark: 'ring' },
  RETRYING: { label: 'Retrying', tone: 'alert', mark: 'ring' },
  // attempt results
  LEASE_EXPIRED: { label: 'Lease expired', tone: 'alert', mark: 'dashed' },
  // workers
  ACTIVE: { label: 'Active', tone: 'fg', mark: 'solid' },
  SILENT: { label: 'Silent', tone: 'muted', mark: 'dotted' },
}

export const statusInfo = (s: string) => STATUS[s] ?? { label: s, tone: 'muted' as Tone, mark: 'ring' as Mark }

export const EXEC_FILTERS = ['RUNNING', 'COMPLETED', 'FAILED', 'CANCELLED'] as const // phase 5: add TIMED_OUT

/** The live status of a step: the stored status, refined by its attempts while it is SCHEDULED. */
export function stepStatus(state: StepState | undefined, attempts: Attempt[]): string {
  if (!state) return 'PENDING'
  if (state.status !== 'SCHEDULED') return state.status
  if (attempts.some((a) => !a.ended_at)) return 'RUNNING'
  return attempts.length > 0 ? 'RETRYING' : 'QUEUED'
}
