import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import { afterEach, expect, test, vi } from 'vitest'
import { ExecutionList } from './pages/ExecutionList'

afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
})

const id = '18fd42e5-a02f-4d9d-9e44-f5fa0b8fd2f4'

function renderList() {
  vi.stubGlobal('fetch', async () =>
    new Response(JSON.stringify([{ id, workflow: 'order', version: 1, status: 'COMPLETED', created_at: '2026-11-30T12:00:00Z', updated_at: '2026-11-30T12:00:05Z' }])),
  )
  render(
    <QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
      <ExecutionList status="" workflow="" />
    </QueryClientProvider>,
  )
}

test('status filters link to the filtered list', async () => {
  renderList()
  await screen.findByText('order')
  expect(screen.getByRole('link', { name: 'Running' }).getAttribute('href')).toBe('#/executions?status=RUNNING')
  expect(screen.getByRole('link', { name: 'All' }).getAttribute('href')).toBe('#/executions')
})

// Regression: rows used a stretched ::after overlay that, in Safari, covered the whole page and swallowed
// clicks on the filters. Rows must not carry an overlay, and clicking a row opens its execution.
test('clicking a row opens the execution without an overlay link', async () => {
  location.hash = '#/executions'
  renderList()
  fireEvent.click(await screen.findByText('order'))
  expect(location.hash).toBe(`#/executions/${id}`)
  expect(document.querySelector('.stretch')).toBeNull()
})

test('a full page links to the older one, which links back', async () => {
  const page = Array.from({ length: 100 }, (_, i) => ({ id: `${String(i).padStart(8, '0')}${id.slice(8)}`, workflow: 'order', version: 1, status: 'COMPLETED', created_at: '2026-11-30T12:00:00Z', updated_at: '2026-11-30T12:00:05Z' }))
  const asked: string[] = []
  vi.stubGlobal('fetch', async (url: string) => {
    asked.push(url)
    return new Response(JSON.stringify(page))
  })
  render(
    <QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
      <ExecutionList status="FAILED" workflow="" before={id} />
    </QueryClientProvider>,
  )
  const older = await screen.findByRole('link', { name: 'Older' })
  expect(older.getAttribute('href')).toBe(`#/executions?status=FAILED&before=${page[99].id}`)
  expect(screen.getByRole('link', { name: 'Newest' }).getAttribute('href')).toBe('#/executions?status=FAILED')
  expect(asked[0]).toContain(`before=${id}`)
})
