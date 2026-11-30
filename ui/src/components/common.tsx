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
export function Banner({ title, sub, lead, children }: { title: ReactNode; sub?: ReactNode; lead?: boolean; children?: ReactNode }) {
  return (
    <header className={lead ? 'banner banner-lead' : 'banner'}>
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

/** A captioned engraving, printed onto the page (multiply blend, so its white paper becomes parchment). */
export function Plate({ src, alt, title, credit, className }: { src: string; alt: string; title: string; credit: string; className?: string }) {
  return (
    <figure className={className ? `plate ${className}` : 'plate'}>
      <img src={src} alt={alt} loading="lazy" decoding="async" />
      <figcaption>
        <span className="plate-title">{title}</span>
        <span className="plate-credit">{credit}</span>
      </figcaption>
    </figure>
  )
}

export const Json = ({ value }: { value: unknown }) => (
  <pre className="json">{value === null || value === undefined ? 'null' : JSON.stringify(value, null, 2)}</pre>
)

export const shortId = (id: string) => id.slice(0, 8)
