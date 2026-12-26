// The public demo's API: recorded runs instead of a server (vite build --mode demo; see .github/workflows/pages.yml).
import { ApiError, type Attempt, type Execution, type ExecutionSummary, type HistoryEvent, type Worker, type Workflow } from './api'
import raw from './demo.json?raw'

interface Recording {
  recorded_at: string
  summaries: ExecutionSummary[]
  runs: Record<string, { execution: Execution; attempts: Attempt[]; history: HistoryEvent[] }>
  workflows: Record<string, Workflow>
  workers: Worker[]
}

/** Moves every time in the recording so that it ends at `now`: the console shows "2 minutes ago", not a date long past. */
export function replayAt(json: string, now: number): Recording {
  const shift = now - Date.parse((JSON.parse(json) as Recording).recorded_at)
  return JSON.parse(json.replace(/\d{4}-\d\d-\d\dT[\d:.]+Z/g, (t) => new Date(Date.parse(t) + shift).toISOString())) as Recording
}

const rec = replayAt(raw, Date.now())

export function demo(path: string, init?: RequestInit): unknown {
  if (init?.method) throw new ApiError(501, 'This demo is a recording, so nothing can be changed. Run Chronos yourself to try it.')
  const url = new URL(path, 'http://demo')
  const q = url.searchParams
  const p = decodeURIComponent(url.pathname).replace('/v1/', '')
  if (p === 'workers') return rec.workers.map((w) => ({ ...w, last_heartbeat: new Date().toISOString() }))
  if (p === 'executions/counts') {
    const since = Date.parse(q.get('since') ?? '') || 0
    const n: Record<string, number> = {}
    for (const s of rec.summaries) if (Date.parse(s.created_at) >= since) n[s.status] = (n[s.status] ?? 0) + 1
    return n
  }
  if (p === 'executions')
    return rec.summaries
      .filter((s) => (!q.get('status') || s.status === q.get('status')) && (!q.get('workflow') || s.workflow === q.get('workflow')))
      .slice(0, Number(q.get('limit')) || 100)
  const [kind, id, part] = p.split('/')
  const found = kind === 'workflows' ? rec.workflows[p.slice('workflows/'.length)] : rec.runs[id]?.[(part ?? 'execution') as 'execution']
  if (!found) throw new ApiError(404, 'Not in this recording')
  return found
}
