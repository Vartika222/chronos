import type { ReactNode } from 'react'
import { statusInfo } from '../status'

export function StatusMark({ status, stamp }: { status: string; stamp?: boolean }) {
  const s = statusInfo(status)
  return (
    <span className={stamp ? 'status stamp' : 'status'} data-tone={s.tone} data-mark={s.mark}>
      <i aria-hidden="true" />
      {s.label}
    </span>
  )
}

/** The ink display banner that opens every page. */
export function Banner({ title, sub, children }: { title: ReactNode; sub?: ReactNode; children?: ReactNode }) {
  return (
    <header className="banner">
      <div className="banner-title">
        <h1>{title}</h1>
        {sub && <div className="banner-sub">{sub}</div>}
      </div>
      {children && <div className="banner-aside">{children}</div>}
    </header>
  )
}

export function Section({ title, aside, children }: { title: string; aside?: ReactNode; children: ReactNode }) {
  return (
    <section className="section">
      <div className="section-head">
        <h2>{title}</h2>
        {aside && <div className="section-aside">{aside}</div>}
      </div>
      {children}
    </section>
  )
}

export function ErrorNote({ error, what }: { error: unknown; what: string }) {
  return (
    <p className="note note-error" role="alert">
      Couldn’t load {what}: {error instanceof Error ? error.message : String(error)}. Retrying automatically.
    </p>
  )
}

export const Json = ({ value }: { value: unknown }) => (
  <pre className="json">{value === null || value === undefined ? 'null' : JSON.stringify(value, null, 2)}</pre>
)

/** An id's last 8 characters: ids begin with the time, so runs started together share their first ones. */
export const shortId = (id: string) => id.slice(-8)

/** US dollars: cents above a cent, four places below (LLM calls are often fractions of a cent). */
export const usd = (n: number) => (n === 0 ? '$0' : n < 0.01 ? `$${n.toFixed(4)}` : `$${n.toFixed(2)}`)
