// The public demo's API: recorded runs, and live ones played in the browser (sim.ts), instead of a server
// (vite build --mode demo; see .github/workflows/pages.yml).
import { ApiError, type Attempt, type Execution, type ExecutionSummary, type HistoryEvent, type Worker, type Workflow } from './api'
import raw from './demo.json?raw'
import { createSim } from './sim'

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
const sim = createSim()
sim.advanceTo(Date.now())
sim.putSchedule('morning-order', { workflow: 'order', cron: '0 9 * * *', input: { order: 1 } })

export function demo(path: string, init?: RequestInit): unknown {
  sim.advanceTo(Date.now())
  const url = new URL(path, 'http://demo')
  const q = url.searchParams
  const p = decodeURIComponent(url.pathname).replace('/v1/', '')
  const [kind, id, part] = p.split('/')
  const live = kind === 'executions' ? sim.get(id) : undefined
  if (init?.method) {
    const body = init.body ? JSON.parse(String(init.body)) : {}
    if (kind === 'workflows' && part === 'executions') return { id: sim.start(id, body.input) }
    if (kind === 'schedules') return init.method === 'PUT' ? sim.putSchedule(id, body) : (sim.deleteSchedule(id), { ok: true })
    if (live) return sim.act(id, part)
    throw new ApiError(501, 'This run is a recording, so it can’t be changed. Start one yourself to break it.')
  }
  const summaries: ExecutionSummary[] = [...sim.list(), ...rec.summaries]
  if (p === 'schedules') return sim.schedules()
  if (p === 'workers') {
    const live = sim.workers() // same names as the recorded ones, which they replace
    return [...live, ...rec.workers.filter((w) => !live.some((l) => l.id === w.id)).map((w) => ({ ...w, last_heartbeat: new Date().toISOString() }))]
  }
  if (p === 'executions/counts') {
    const since = Date.parse(q.get('since') ?? '') || 0
    const n: Record<string, number> = {}
    for (const s of summaries) if (Date.parse(s.created_at) >= since) n[s.status] = (n[s.status] ?? 0) + 1
    return n
  }
  if (p === 'executions')
    return summaries
      .slice(summaries.findIndex((s) => s.id === q.get('before')) + 1)
      .filter((s) => (!q.get('status') || s.status === q.get('status')) && (!q.get('workflow') || s.workflow === q.get('workflow')))
      .slice(0, Number(q.get('limit')) || 100)
  const definition = p.slice('workflows/'.length)
  const found = kind === 'workflows' ? (sim.workflow(definition) ?? rec.workflows[definition]) : (live ?? rec.runs[id])?.[(part ?? 'execution') as 'execution']
  if (!found) throw new ApiError(404, 'Not in this demo')
  return found
}
