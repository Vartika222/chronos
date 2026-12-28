import { useQueryClient } from '@tanstack/react-query'
import { useEffect, useState } from 'react'
import { apiKey, DEMO, UNAUTHORIZED } from './api'
import { Banner } from './components/common'
import { ExecutionDetail } from './pages/ExecutionDetail'
import { ExecutionList } from './pages/ExecutionList'
import { FrontPage } from './pages/FrontPage'
import { Schedules } from './pages/Schedules'
import { Workers } from './pages/Workers'
import { useRoute } from './route'

export function App() {
  const route = useRoute()
  const [needKey, setNeedKey] = useState(false)
  useEffect(() => {
    const on = () => setNeedKey(true)
    addEventListener(UNAUTHORIZED, on)
    return () => removeEventListener(UNAUTHORIZED, on)
  }, [])

  return (
    <div className="page">
      <nav className="masthead" aria-label="Main">
        <a className="wordmark" href="#/">Chronos</a>
        <div className="masthead-links">
          <a href="#/" aria-current={route.page === 'front' ? 'page' : undefined}>Overview</a>
          <a href="#/executions" aria-current={route.page === 'list' || route.page === 'execution' ? 'page' : undefined}>Executions</a>
          {!DEMO && <a href="#/schedules" aria-current={route.page === 'schedules' ? 'page' : undefined}>Schedules</a>}
          <a href="#/workers" aria-current={route.page === 'workers' ? 'page' : undefined}>Workers</a>
          {DEMO && <a href="https://vartika222.github.io/chronos/">Docs</a>}
          {apiKey.get() && (
            <button type="button" className="link" onClick={() => { apiKey.set(''); setNeedKey(true) }}>
              Forget API key
            </button>
          )}
        </div>
      </nav>
      <main>
        {needKey ? (
          <KeyPrompt onDone={() => setNeedKey(false)} />
        ) : route.page === 'execution' ? (
          <ExecutionDetail id={route.id} />
        ) : route.page === 'schedules' ? (
          <Schedules />
        ) : route.page === 'workers' ? (
          <Workers />
        ) : route.page === 'front' ? (
          <FrontPage />
        ) : (
          <ExecutionList status={route.status} workflow={route.workflow} before={route.before} />
        )}
      </main>
    </div>
  )
}

/** Shown when the server answers 401 (CHRONOS_API_KEY is set). The key stays in this browser's localStorage. */
export function KeyPrompt({ onDone }: { onDone: () => void }) {
  const qc = useQueryClient()
  const [key, setKey] = useState('')
  const hadKey = !!apiKey.get()
  return (
    <>
      <Banner title="API key" />
      <form
        className="key-form"
        onSubmit={(e) => {
          e.preventDefault()
          apiKey.set(key.trim())
          qc.resetQueries()
          onDone()
        }}
      >
        <p>
          {hadKey ? 'The server rejected the saved key.' : 'This server requires an API key.'} Enter the value of{' '}
          <code>CHRONOS_API_KEY</code>. It is kept in this browser only.
        </p>
        <label className="field">
          <span>Key</span>
          <input type="password" autoComplete="off" required value={key} onChange={(e) => setKey(e.target.value)} autoFocus />
        </label>
        <button className="btn btn-primary" type="submit">Save and continue</button>
      </form>
    </>
  )
}
