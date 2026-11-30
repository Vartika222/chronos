import type { Attempt, StepState } from './api'

// One table for every status the UI draws. Tone is colour (ink, the ember accent, or muted charcoal);
// mark is shape, so status never relies on colour alone.
export type Tone = 'ink' | 'ember' | 'muted'
export type Mark = 'solid' | 'ring' | 'pulse' | 'dashed' | 'dotted' | 'slash' | 'clock'

export const STATUS: Record<string, { label: string; tone: Tone; mark: Mark }> = {
  RUNNING: { label: 'Running', tone: 'ink', mark: 'pulse' },
  COMPLETED: { label: 'Completed', tone: 'ink', mark: 'solid' },
  FAILED: { label: 'Failed', tone: 'ember', mark: 'solid' },
  CANCELLED: { label: 'Cancelled', tone: 'muted', mark: 'slash' },
  TIMED_OUT: { label: 'Timed out', tone: 'ember', mark: 'clock' }, // phase 5
  // step-only
  PENDING: { label: 'Pending', tone: 'muted', mark: 'dotted' },
  QUEUED: { label: 'Queued', tone: 'ink', mark: 'ring' },
  RETRYING: { label: 'Retrying', tone: 'ember', mark: 'ring' },
  // attempt results
  LEASE_EXPIRED: { label: 'Lease expired', tone: 'ember', mark: 'dashed' },
  // workers
  ACTIVE: { label: 'Active', tone: 'ink', mark: 'solid' },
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
