// Typed client for the Chronos REST API (internal/api/api.go).
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'

export type ExecStatus = 'RUNNING' | 'COMPENSATING' | 'COMPLETED' | 'FAILED' | 'TIMED_OUT' | 'CANCELLED' | 'COMPENSATION_FAILED'

export interface ExecutionSummary {
  id: string
  workflow: string
  version: number
  status: ExecStatus
  error?: string
  created_at: string
  updated_at: string
  retry_of?: string // the run this one retries
  cost_usd: number // what its saved LLM calls cost
}

export interface Usage {
  input_tokens: number
  output_tokens: number
  cost_usd: number
  calls?: number
}

/** What one step's saved calls to one model cost, across all its attempts. */
export interface StepCost {
  step_id: string
  model: string
  calls: number
  input_tokens: number
  output_tokens: number
  cost_usd: number
}

export interface StepState {
  step_id: string
  status: string // PENDING | SCHEDULED | COMPLETED | FAILED | CANCELLED | TIMED_OUT; undo steps have step_id "<step>:compensate"
  attempt: number
  output: unknown
  error?: string
}

export interface Execution extends ExecutionSummary {
  namespace: string
  input: unknown
  output: unknown
  steps: StepState[]
  usage: Usage
  costs: StepCost[]
  retried_by?: string // the run that retries this one
}

export interface Attempt {
  step_id: string
  attempt: number
  worker_id: string
  started_at: string
  ended_at: string | null
  result?: 'COMPLETED' | 'FAILED' | 'LEASE_EXPIRED' | 'TIMED_OUT' | 'CANCELLED'
  error?: string
}

export interface HistoryEvent {
  seq: number
  type: string
  data: Record<string, unknown> | null
  at: string
}

export interface Worker {
  id: string
  queues: string[]
  last_heartbeat: string
  status: string
}

export interface Schedule {
  name: string
  workflow: string
  cron: string
  next_at: string
  last_run_id?: string
}

export interface Condition {
  step?: string // whose output to look at; empty = the run's input
  path?: string
  op?: string // "==" if empty
  value: unknown
}

export interface WorkflowStep {
  id: string
  type?: string // "activity"; phase 5 adds timer and signal-wait steps
  activity?: string
  queue: string
  depends_on?: string[]
  priority?: number
  when?: Condition // the step is SKIPPED unless this holds
}

export interface Workflow {
  name: string
  steps: WorkflowStep[]
}

const KEY = 'chronos.apiKey'
export const UNAUTHORIZED = 'chronos:unauthorized'

export const apiKey = {
  get: () => localStorage.getItem(KEY) ?? '',
  set: (k: string) => (k ? localStorage.setItem(KEY, k) : localStorage.removeItem(KEY)),
}

/** The static demo on the project site: recorded runs and simulated ones, no server. Other builds drop this code. */
export const DEMO = import.meta.env.MODE === 'demo'

export class ApiError extends Error {
  constructor(public status: number, message: string) {
    super(message)
  }
}

export async function api<T>(path: string, init?: RequestInit): Promise<T> {
  if (DEMO) return (await import('./demo')).demo(path, init) as T
  const headers: Record<string, string> = { Accept: 'application/json' }
  const key = apiKey.get()
  if (key) headers.Authorization = `Bearer ${key}`
  const res = await fetch(path, { ...init, headers })
  if (res.status === 401) window.dispatchEvent(new Event(UNAUTHORIZED))
  if (!res.ok) {
    const body = await res.json().catch(() => null)
    throw new ApiError(res.status, body?.error ?? `${res.status} ${res.statusText}`)
  }
  return res.json() as Promise<T>
}

const LIVE_MS = DEMO ? 500 : 2000 // the demo asks nobody but itself
// COMPENSATING is still in progress (undoing), so it is live like RUNNING.
export const isTerminal = (s?: string) => !!s && s !== 'RUNNING' && s !== 'COMPENSATING'
/** Cancel (and signals) answer 409 while compensating, so only a RUNNING execution can be cancelled. */
export const cancellable = (s?: string) => s === 'RUNNING'
/** A run that ended without completing can be retried: a new run of the same version and input. */
export const retryable = (s?: string) => !!s && isTerminal(s) && s !== 'COMPLETED'

/** Newest first; before (an id) gives the page after the one that run ended. */
export function useExecutions(status: string, workflow: string, limit?: number, before = '') {
  const q = new URLSearchParams()
  if (status) q.set('status', status)
  if (workflow) q.set('workflow', workflow)
  if (limit) q.set('limit', String(limit))
  if (before) q.set('before', before)
  return useQuery({
    queryKey: ['executions', status, workflow, limit, before],
    queryFn: () => api<ExecutionSummary[]>(`/v1/executions?${q}`),
    refetchInterval: LIVE_MS,
  })
}

/** Executions per status; with since (ISO time), only those created since then. */
export function useCounts(since?: string) {
  return useQuery({
    queryKey: ['counts', since],
    queryFn: () => api<Record<string, number>>(`/v1/executions/counts${since ? `?${new URLSearchParams({ since })}` : ''}`),
    refetchInterval: LIVE_MS,
    placeholderData: (prev) => prev,
  })
}

// Execution detail: the execution drives the polling; attempts and history follow it while it runs.
export function useExecution(id: string) {
  const exec = useQuery({
    queryKey: ['execution', id],
    queryFn: () => api<Execution>(`/v1/executions/${id}`),
    refetchInterval: (q) => (isTerminal(q.state.data?.status) ? false : LIVE_MS),
  })
  const live = isTerminal(exec.data?.status) ? false : LIVE_MS
  const workflow = useQuery({
    queryKey: ['workflow', exec.data?.workflow, exec.data?.version],
    queryFn: () => api<Workflow>(`/v1/workflows/${encodeURIComponent(exec.data!.workflow)}/versions/${exec.data!.version}`),
    enabled: !!exec.data,
    staleTime: Infinity, // a registered version never changes
  })
  const attempts = useQuery({
    queryKey: ['attempts', id, exec.data?.updated_at],
    queryFn: () => api<Attempt[]>(`/v1/executions/${id}/attempts`),
    enabled: !!exec.data,
    refetchInterval: live,
    placeholderData: (prev) => prev,
  })
  const history = useQuery({
    queryKey: ['history', id, exec.data?.updated_at],
    queryFn: () => api<HistoryEvent[]>(`/v1/executions/${id}/history`),
    enabled: !!exec.data,
    refetchInterval: live,
    placeholderData: (prev) => prev,
  })
  return { exec, workflow, attempts, history }
}

export function useCancel(id: string) {
  const qc = useQueryClient()
  return useMutation({
    mutationFn: () => api<{ status: string }>(`/v1/executions/${id}/cancel`, { method: 'POST' }),
    onSettled: () => qc.invalidateQueries(),
  })
}

/** Starts (or, if one exists, returns) the run that retries id, then opens it. */
export function useRetry(id: string) {
  const qc = useQueryClient()
  return useMutation({
    mutationFn: () => api<{ id: string }>(`/v1/executions/${id}/retry`, { method: 'POST' }),
    onSuccess: (r) => (location.hash = `#/executions/${r.id}`),
    onSettled: () => qc.invalidateQueries(),
  })
}

// phase 5: useSignal(id) → POST /v1/executions/{id}/signals/{name} with an Idempotency-Key header.

export function useSchedules() {
  return useQuery({ queryKey: ['schedules'], queryFn: () => api<Schedule[]>('/v1/schedules'), refetchInterval: LIVE_MS })
}

export function useWorkers() {
  return useQuery({ queryKey: ['workers'], queryFn: () => api<Worker[]>('/v1/workers'), refetchInterval: LIVE_MS })
}
