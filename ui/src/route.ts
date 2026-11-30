import { useEffect, useState } from 'react'

// Hash routes keep the embedded file server trivial (no SPA fallback):
// #/ (front page), #/executions?status=&workflow=, #/executions/<id>, #/workers.
export type Route =
  | { page: 'front' }
  | { page: 'list'; status: string; workflow: string }
  | { page: 'execution'; id: string }
  | { page: 'workers' }

export function parse(hash: string): Route {
  const [path, query = ''] = hash.replace(/^#/, '').split('?')
  const m = path.match(/^\/executions\/([0-9a-fA-F-]{36})$/)
  if (m) return { page: 'execution', id: m[1] }
  if (path === '/workers') return { page: 'workers' }
  if (path !== '/executions') return { page: 'front' }
  const q = new URLSearchParams(query)
  return { page: 'list', status: q.get('status') ?? '', workflow: q.get('workflow') ?? '' }
}

export function listHref(status: string, workflow: string) {
  const q = new URLSearchParams()
  if (status) q.set('status', status)
  if (workflow) q.set('workflow', workflow)
  return `#/executions${q.size ? `?${q}` : ''}`
}

export function useRoute() {
  const [route, setRoute] = useState(() => parse(location.hash))
  useEffect(() => {
    const on = () => setRoute(parse(location.hash))
    addEventListener('hashchange', on)
    return () => removeEventListener('hashchange', on)
  }, [])
  return route
}
