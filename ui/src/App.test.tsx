import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { afterEach, expect, test, vi } from 'vitest'
import { App } from './App'

afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
  localStorage.clear()
})

test('a 401 asks for the API key, stores it, and sends it as a bearer token', async () => {
  const fetch = vi.fn(async (_url: string, init?: RequestInit) => {
    const auth = (init?.headers as Record<string, string>)?.Authorization
    return auth === 'Bearer s3cret'
      ? new Response('[]', { status: 200 })
      : new Response('{"error":"unauthorized"}', { status: 401 })
  })
  vi.stubGlobal('fetch', fetch)
  location.hash = '#/executions'
  render(
    <QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
      <App />
    </QueryClientProvider>,
  )
  fireEvent.change(await screen.findByLabelText('Key'), { target: { value: ' s3cret ' } })
  fireEvent.click(screen.getByRole('button', { name: 'Save and continue' }))
  expect(localStorage.getItem('chronos.apiKey')).toBe('s3cret')
  await screen.findByText('No executions yet.')
  await waitFor(() => expect(fetch).toHaveBeenLastCalledWith('/v1/executions?limit=100', expect.anything()))
})
