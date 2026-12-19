// Phase 9's proof as a test: from the execution list, an operator finds the failed run, the step
// that failed, its error and what its LLM calls cost, then retries it as a new run.
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { cleanup, fireEvent, render, screen, within } from '@testing-library/react'
import { afterEach, expect, test, vi } from 'vitest'
import { App } from './App'

afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
})

const ID = '227ca076-508e-4e78-b6d8-54c10c69fad9'
const RETRY = '11111111-2222-3333-4444-555555555555'
const ERROR = 'step recheck failed after 1 attempt(s): findings no longer hold: STALE: the source was retracted'
const at = '2026-12-19T18:00:00Z'
const summary = { id: ID, workflow: 'research', version: 1, status: 'FAILED', error: ERROR, created_at: at, updated_at: '2026-12-19T18:00:04Z', cost_usd: 0.0015 }
const execution = {
  ...summary,
  namespace: 'default',
  input: { topic: 'demo', calls: 4 },
  output: null,
  steps: [
    { step_id: 'research', status: 'COMPLETED', attempt: 1, output: {} },
    { step_id: 'approve', status: 'COMPLETED', attempt: 0, output: {} },
    { step_id: 'recheck', status: 'FAILED', attempt: 1, output: null, error: 'findings no longer hold: STALE: the source was retracted' },
    { step_id: 'publish', status: 'CANCELLED', attempt: 0, output: null },
  ],
  usage: { input_tokens: 119, output_tokens: 60, cost_usd: 0.0015, calls: 5 },
  costs: [
    { step_id: 'research', model: 'fake-llm', calls: 4, input_tokens: 90, output_tokens: 48, cost_usd: 0.0012 },
    { step_id: 'recheck', model: 'fake-llm', calls: 1, input_tokens: 29, output_tokens: 12, cost_usd: 0.0003 },
  ],
}
const workflow = {
  name: 'research',
  steps: [
    { id: 'research', queue: 'agents' },
    { id: 'approve', type: 'signal-wait', queue: '', depends_on: ['research'] },
    { id: 'recheck', queue: 'agents', depends_on: ['approve'] },
    { id: 'publish', queue: 'agents', depends_on: ['recheck'] },
  ],
}

test('an operator finds a failed step, its error and its LLM cost, then retries the run', async () => {
  vi.stubGlobal('ResizeObserver', class { observe() {} unobserve() {} disconnect() {} })
  const fetch = vi.fn(async (url: string, init?: RequestInit) => {
    const json = (v: unknown) => new Response(JSON.stringify(v), { status: 200 })
    if (url.startsWith('/v1/executions?')) return json(url.includes('status=FAILED') || url.endsWith('?') ? [summary] : [])
    if (url === `/v1/executions/${ID}/retry` && init?.method === 'POST') return json({ id: RETRY })
    if (url === `/v1/executions/${ID}`) return json(execution)
    if (url.startsWith('/v1/workflows/research/versions/1')) return json(workflow)
    if (url.startsWith(`/v1/executions/${ID}/`)) return json([]) // attempts, history
    return new Response('{"error":"not found"}', { status: 404 })
  })
  vi.stubGlobal('fetch', fetch)
  location.hash = '#/executions'
  render(
    <QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
      <App />
    </QueryClientProvider>,
  )

  // The list: filter to failed runs; the row shows the error and the run's LLM cost.
  fireEvent.click(await screen.findByRole('link', { name: 'Failed' }))
  const row = (await screen.findByText(ERROR)).closest('tr')!
  expect(within(row).getByText('$0.0015')).toBeTruthy()
  fireEvent.click(within(row).getByRole('link', { name: ID.slice(0, 8) }))

  // The run: its error names the failed step, and the cost table splits the spend by step and model.
  expect(await screen.findByText(ERROR, { selector: 'p' })).toBeTruthy()
  const costs = screen.getByRole('table', { name: 'LLM cost by step' })
  const recheck = within(costs).getByText('recheck').closest('tr')!
  expect(within(recheck).getByText('$0.0003')).toBeTruthy()
  expect(within(costs).getByText('Total').closest('tr')!.textContent).toContain('$0.0015')

  // Retry starts a new run and opens it.
  fireEvent.click(screen.getByRole('button', { name: 'Retry as new run' }))
  await vi.waitFor(() => expect(location.hash).toBe(`#/executions/${RETRY}`))
})
