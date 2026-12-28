import { useEffect, useState } from 'react'
import { DEMO, isTerminal, useExecutions } from '../api'
import { Banner, ErrorNote, StatusMark, shortId, usd } from '../components/common'
import { StartRun } from '../components/LiveRun'
import { listHref } from '../route'
import { EXEC_FILTERS, statusInfo } from '../status'
import { ago, clock, duration, useNow } from '../time'

const PAGE = 100

export function ExecutionList({ status, workflow, before = '' }: { status: string; workflow: string; before?: string }) {
  const { data, error, isPending } = useExecutions(status, workflow, PAGE, before)
  const now = useNow()
  const [draft, setDraft] = useState(workflow)
  useEffect(() => setDraft(workflow), [workflow])

  // Workflow names seen so far feed the filter's suggestions.
  const [names, setNames] = useState<string[]>([])
  useEffect(() => {
    if (data) setNames((n) => [...new Set([...n, ...data.map((x) => x.workflow)])].sort())
  }, [data])

  const go = (s: string, w: string) => (location.hash = listHref(s, w))

  return (
    <>
      <Banner title="Executions" sub={`${data?.length ?? '…'} ${before ? 'older ones' : 'shown'}, newest first · refreshed every ${DEMO ? 'half second' : '2 s'}`}>
        {DEMO && <div className="actions"><StartRun label="Run an order" /><StartRun workflow="refund" label="Run a refund" quiet /></div>}
      </Banner>

      <form
        className="filters"
        role="search"
        onSubmit={(e) => {
          e.preventDefault()
          go(status, draft.trim())
        }}
      >
        <div className="tabs" role="group" aria-label="Filter by status">
          {['', ...EXEC_FILTERS].map((s) => (
            <a key={s || 'all'} href={listHref(s, workflow)} aria-current={s === status ? 'true' : undefined}>
              {s ? statusInfo(s).label : 'All'}
            </a>
          ))}
        </div>
        <label className="field">
          <span>Workflow</span>
          <input
            list="workflow-names"
            value={draft}
            placeholder="any"
            onChange={(e) => setDraft(e.target.value)}
            onBlur={() => draft.trim() !== workflow && go(status, draft.trim())}
          />
          <datalist id="workflow-names">
            {names.map((n) => <option key={n} value={n} />)}
          </datalist>
        </label>
        {(status || workflow) && (
          <a className="link" href={listHref('', '')}>
            Clear filters
          </a>
        )}
      </form>

      {error && <ErrorNote error={error} what="executions" />}

      <div className="table-wrap">
        <table className="table">
          <thead>
            <tr>
              <th>Status</th>
              <th>Workflow</th>
              <th>Execution</th>
              <th className="wide">Started</th>
              <th className="wide">Updated</th>
              <th className="num">Duration</th>
              <th className="num wide">LLM cost</th>
            </tr>
          </thead>
          <tbody>
            {isPending && (
              <tr>
                <td colSpan={7} className="empty">Loading executions…</td>
              </tr>
            )}
            {data?.length === 0 && (
              <tr>
                <td colSpan={7} className="empty">
                  {before ? 'Nothing older.' : status || workflow ? 'No executions match these filters.' : 'No executions yet.'}
                  {!before && (
                    <span className="hint">
                      Start some with <code>go run ./examples/order -start 5</code>
                    </span>
                  )}
                </td>
              </tr>
            )}
            {data?.map((x) => {
              const end = isTerminal(x.status) ? Date.parse(x.updated_at) : now
              return (
                <tr
                  key={x.id}
                  className="row-link"
                  data-status={x.status}
                  // The whole row opens the execution; the id stays a real link for keyboard and Cmd-click.
                  // (Not a stretched ::after overlay: WebKit ignores position on <tr>, so the overlay covered the page.)
                  onClick={(e) => {
                    if (!(e.target as Element).closest('a') && !getSelection()?.toString()) location.hash = `#/executions/${x.id}`
                  }}
                >
                  <td><StatusMark status={x.status} /></td>
                  <td>
                    <span className="wf">{x.workflow}</span> <span className="ver">v{x.version}</span>
                    {x.retry_of && <span className="ver" title={`Retry of ${x.retry_of}`}> · retry</span>}
                    {x.error && <div className="row-error" title={x.error}>{x.error}</div>}
                  </td>
                  <td>
                    <a className="mono row-id" href={`#/executions/${x.id}`} title={x.id}>
                      {shortId(x.id)}
                    </a>
                  </td>
                  <td className="wide nums" title={x.created_at}>{clock(x.created_at)}</td>
                  <td className="muted wide nums" title={x.updated_at}>{ago(x.updated_at, now)}</td>
                  <td className="num">{duration(end - Date.parse(x.created_at))}</td>
                  <td className="num wide">{x.cost_usd ? usd(x.cost_usd) : '—'}</td>
                </tr>
              )
            })}
          </tbody>
        </table>
      </div>

      {(before || data?.length === PAGE) && (
        <nav className="actions pager" aria-label="Pages">
          {before && <a className="btn" href={listHref(status, workflow)}>Newest</a>}
          {data?.length === PAGE && <a className="btn" href={listHref(status, workflow, data[PAGE - 1].id)}>Older</a>}
        </nav>
      )}
    </>
  )
}
