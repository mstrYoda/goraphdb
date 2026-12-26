import { useMemo, useState } from 'react'
import { useNavigate, useSearchParams } from 'react-router-dom'
import { Activity, ArrowDown, CircleStop, RotateCcw, Search, SquareTerminal, Timer } from 'lucide-react'
import { api } from '../api/client'
import { Dialog, Empty, Fallback, PageHeader, Tabs, useAction, useFeedback } from '../components/ui'
import { ago, compact, count, ms, percent } from '../lib/format'
import { usePoll } from '../lib/hooks'
import { NodePicker, useSession } from '../session'
import type { QueryStat, SlowQuery } from '../types'

type Tab = 'stats' | 'running' | 'slow'

export default function QueriesPage() {
  const [params, setParams] = useSearchParams()
  const tab = (['stats', 'running', 'slow'].includes(params.get('tab') ?? '') ? params.get('tab') : 'stats') as Tab
  const { node, can } = useSession()
  const running = usePoll(async () => (can('admin') ? (await api.running(node)).queries : []), tab === 'running' ? 1000 : 5000, [node, tab])
  return (
    <div className="max-w-7xl mx-auto">
      <PageHeader title="Queries" sub="What runs, what it costs, and what is slow.">
        <NodePicker />
      </PageHeader>
      <div className="mb-4 overflow-x-auto">
        <Tabs label="View" value={tab} onChange={(t) => setParams(t === 'stats' ? {} : { tab: t }, { replace: true })} tabs={[
          { id: 'stats', name: 'Statistics' },
          { id: 'running', name: <>Running {running.data?.length ? <span className="font-mono text-blue-300">{running.data.length}</span> : null}</> },
          { id: 'slow', name: 'Slow queries' },
        ]} />
      </div>
      {tab === 'stats' && <Statistics />}
      {tab === 'running' && <Running poll={running} />}
      {tab === 'slow' && <Slow />}
    </div>
  )
}

const COLS: [keyof QueryStat, string, (q: QueryStat) => string][] = [
  ['total_ms', 'Total time', (q) => ms(q.total_ms)],
  ['calls', 'Calls', (q) => compact(q.calls)],
  ['mean_ms', 'Mean', (q) => ms(q.mean_ms)],
  ['p99_ms', 'p99', (q) => ms(q.p99_ms)],
  ['max_ms', 'Max', (q) => ms(q.max_ms)],
  ['rows', 'Rows', (q) => compact(q.rows)],
  ['errors', 'Errors', (q) => compact(q.errors)],
]

function Statistics() {
  const { node } = useSession()
  const { confirm } = useFeedback()
  const { run, busy } = useAction()
  const p = usePoll(() => api.queryStats(node), 5000, [node])
  const [sort, setSort] = useState<keyof QueryStat>('total_ms')
  const [find, setFind] = useState('')
  const [open, setOpen] = useState<QueryStat | null>(null)
  const rows = useMemo(() => {
    const f = find.toLowerCase()
    return (p.data?.queries ?? []).filter((q) => q.query.toLowerCase().includes(f)).sort((a, b) => (b[sort] as number) - (a[sort] as number))
  }, [p.data, sort, find])
  const total = (p.data?.queries ?? []).reduce((a, q) => a + q.total_ms, 0)

  const reset = async () => {
    if (await confirm({ title: 'Reset the statistics?', body: 'All counters on this page start at zero. Queries are not affected.', action: 'Reset' }))
      if (await run(() => api.resetQueryStats(node), 'Statistics reset')) p.refresh()
  }

  if (!p.data) return <div className="card"><Fallback error={p.error} loading={p.loading} what="query statistics" /></div>
  return (
    <>
      <div className="flex flex-wrap items-center gap-2 mb-3">
        <label className="relative flex-1 min-w-[200px] max-w-md">
          <Search className="absolute left-3 top-2.5 w-4 h-4 text-slate-500" />
          <input className="input pl-9" placeholder="Filter by text" aria-label="Filter by text" value={find} onChange={(e) => setFind(e.target.value)} />
        </label>
        <span className="text-xs text-slate-500">{count(p.data.total)} statements since {ago(p.data.since)}</span>
        <button className="btn-secondary ml-auto" onClick={reset} disabled={busy}><RotateCcw className="w-3.5 h-3.5" /> Reset</button>
      </div>
      <div className="card overflow-x-auto">
        <table className="w-full text-[13px]">
          <thead>
            <tr className="border-b border-slate-800 text-xs text-slate-400">
              <th className="px-4 py-2.5 text-left font-normal">Statement</th>
              {COLS.map(([k, name]) => (
                <th key={k} aria-sort={sort === k ? 'descending' : undefined} className="px-3 py-2.5 text-right font-normal whitespace-nowrap">
                  <button className={`inline-flex items-center gap-1 hover:text-white ${sort === k ? 'text-white' : ''}`} onClick={() => setSort(k)}>{name}{sort === k && <ArrowDown className="w-3 h-3" />}</button>
                </th>
              ))}
            </tr>
          </thead>
          <tbody>
            {rows.map((q) => (
              <tr key={q.kind + q.query} className="border-b border-slate-800/60 last:border-0 hover:bg-slate-850/60 cursor-pointer" onClick={() => setOpen(q)}>
                <td className="px-4 py-2 max-w-0 w-full min-w-[220px]">
                  <button className="block w-full text-left font-mono text-[12px] text-slate-100 truncate" title={q.query}>{q.query}</button>
                  <div className="mt-1.5 flex items-center gap-2 text-[11px] text-slate-500">
                    <span className="w-24 h-1 rounded-full bg-blue-900/60 overflow-hidden"><span className="block h-full rounded-full bg-blue-600" style={{ width: `${(q.total_ms / total) * 100}%` }} /></span>
                    {percent(q.total_ms / total)} · {q.kind}
                  </div>
                </td>
                {COLS.map(([k, , f]) => <td key={k} className={`px-3 py-2 text-right tabular-nums whitespace-nowrap ${k === 'errors' && q.errors ? 'text-red-300' : sort === k ? 'text-white' : 'text-slate-400'}`}>{f(q)}</td>)}
              </tr>
            ))}
          </tbody>
        </table>
        {rows.length === 0 && <Empty icon={Activity} title={find ? 'No statement matches' : 'No queries yet'}>Statements are grouped by shape: literal values are replaced with “?”.</Empty>}
      </div>
      {open && <StatPanel q={open} total={total} onClose={() => setOpen(null)} />}
    </>
  )
}

function StatPanel({ q, total, onClose }: { q: QueryStat; total: number; onClose: () => void }) {
  const go = useNavigate()
  const facts: [string, string][] = [
    ['Share of all time', percent(q.total_ms / total)], ['Calls', count(q.calls)], ['Errors', count(q.errors)], ['Rows per call', compact(q.rows / Math.max(1, q.calls))],
    ['Mean', ms(q.mean_ms)], ['p50', ms(q.p50_ms)], ['p95', ms(q.p95_ms)], ['p99', ms(q.p99_ms)], ['Max', ms(q.max_ms)], ['Last run', ago(q.last_seen)],
  ]
  return (
    <Dialog side title="Statement" onClose={onClose}>
      <pre className="rounded-lg border border-slate-800 bg-slate-925 p-3 font-mono text-[12px] leading-relaxed text-slate-100 whitespace-pre-wrap break-words">{q.query}</pre>
      <button className="btn-secondary mt-3" onClick={() => go('/query', { state: { query: q.query } })}><SquareTerminal className="w-3.5 h-3.5" /> Open in editor</button>
      {/[(\[ ]\?/.test(q.query) && <p className="mt-2 text-xs text-slate-500">Replace each “?” with a value before you run it.</p>}
      <dl className="mt-5 grid grid-cols-2 gap-px rounded-lg overflow-hidden border border-slate-800 bg-slate-800">
        {facts.map(([k, v]) => <div key={k} className="bg-slate-900 px-3 py-2.5"><dt className="text-[11px] text-slate-500">{k}</dt><dd className="mt-0.5 text-sm text-white tabular-nums">{v}</dd></div>)}
      </dl>
      {q.rows / Math.max(1, q.calls) < 5 && q.p50_ms > 5 && q.kind === 'read' && (
        <p className="mt-4 rounded-lg border border-slate-800 bg-slate-925 p-3 text-xs leading-relaxed text-slate-300">It returns few rows but takes long, so it probably reads many nodes. Run it with <b>Explain</b> in the editor: a scan followed by a filter usually means that an index is missing.</p>
      )}
    </Dialog>
  )
}

function Running({ poll }: { poll: ReturnType<typeof usePoll<Awaited<ReturnType<typeof api.running>>['queries']>> }) {
  const { node, can } = useSession()
  const { confirm } = useFeedback()
  const { run, busy } = useAction()
  if (!can('admin')) return <div className="card"><Fallback error={{ status: 403, message: 'This needs the admin role.' } as any} loading={false} what="running queries" /></div>
  if (!poll.data) return <div className="card"><Fallback error={poll.error} loading={poll.loading} what="running queries" /></div>
  const stop = async (id: number, query: string) => {
    if (await confirm({ title: 'Stop this query?', danger: true, action: 'Stop query', body: <><p>The client gets an error.</p><pre className="mt-3 max-h-40 overflow-auto rounded-lg bg-slate-925 border border-slate-800 p-3 font-mono text-xs whitespace-pre-wrap break-words">{query}</pre></> }))
      if (await run(() => api.stopQuery(id, node), 'The query is stopping')) poll.refresh()
  }
  return (
    <div className="card overflow-hidden">
      {poll.data.length === 0 && <Empty icon={Activity} title="Nothing is running">Queries appear here while they run. The list refreshes every second; most queries are faster than that.</Empty>}
      <ul className="divide-y divide-slate-800/60">
        {poll.data.map((q) => (
          <li key={q.id} className="flex items-center gap-4 px-4 py-3">
            <div className="min-w-0 flex-1">
              <code className="block text-[12px] text-slate-100 truncate" title={q.query}>{q.query}</code>
              <p className="mt-1 text-[11px] text-slate-500">{q.user && <span className="text-slate-300">{q.user} · </span>}{q.remote}{q.waiting && <span className="text-amber-400"> · waiting for its turn</span>}</p>
            </div>
            <span className="text-sm tabular-nums text-white whitespace-nowrap">{ms(q.elapsed_ms)}</span>
            <button className="btn-secondary h-8" disabled={busy} onClick={() => stop(q.id, q.query)}><CircleStop className="w-3.5 h-3.5 text-red-400" /> Stop</button>
          </li>
        ))}
      </ul>
    </div>
  )
}

function Slow() {
  const { node } = useSession()
  const go = useNavigate()
  const p = usePoll(() => api.slowQueries(node), 5000, [node])
  const set = usePoll(() => api.settings(node), 0, [node])
  const [open, setOpen] = useState<SlowQuery | null>(null)
  if (!p.data) return <div className="card"><Fallback error={p.error} loading={p.loading} what="slow queries" /></div>
  const limit = set.data?.slow_query_ms
  return (
    <>
      <p className="mb-3 text-xs text-slate-500">
        {limit === 0 ? 'The slow-query log is off.' : <>Statements that took longer than <span className="text-slate-200">{ms(limit)}</span>. The last 100 are kept until the server restarts.</>}{' '}
        <button className="text-blue-300 hover:text-blue-200" onClick={() => go('/settings')}>Change the threshold</button>
      </p>
      <div className="card overflow-hidden">
        {p.data.queries.length === 0 && <Empty icon={Timer} title="No slow queries" />}
        <ul className="divide-y divide-slate-800/60">
          {p.data.queries.map((q, i) => (
            <li key={q.timestamp + i}>
              <button className="flex items-center gap-4 w-full px-4 py-3 text-left hover:bg-slate-850/60" onClick={() => setOpen(q)}>
                <div className="min-w-0 flex-1">
                  <code className="block text-[12px] text-slate-100 truncate">{q.query}</code>
                  <p className="mt-1 text-[11px] text-slate-500 truncate">{ago(q.timestamp)} · {count(q.rows)} {q.rows === 1 ? 'row' : 'rows'}{q.user && ` · ${q.user}`}{q.error && <span className="text-red-300"> · {q.error}</span>}</p>
                </div>
                <span className="text-sm tabular-nums text-white whitespace-nowrap">{ms(q.duration_ms)}</span>
              </button>
            </li>
          ))}
        </ul>
      </div>
      {open && (
        <Dialog side title="Slow query" onClose={() => setOpen(null)}>
          <pre className="rounded-lg border border-slate-800 bg-slate-925 p-3 font-mono text-[12px] text-slate-100 whitespace-pre-wrap break-words">{open.query}</pre>
          <button className="btn-secondary mt-3" onClick={() => go('/query', { state: { query: open.query } })}><SquareTerminal className="w-3.5 h-3.5" /> Open in editor</button>
          <dl className="mt-5 space-y-2.5 text-[13px]">
            {([['Duration', ms(open.duration_ms)], ['When', new Date(open.timestamp).toLocaleString()], ['Kind', open.kind], ['Rows', count(open.rows)], ['Token', open.user], ['Trace', open.trace_id], ['Error', open.error]] as const).map(([k, v]) => v && <div key={k} className="grid grid-cols-[90px_1fr] gap-3"><dt className="text-slate-500">{k}</dt><dd className="text-slate-100 break-words min-w-0">{v}</dd></div>)}
          </dl>
        </Dialog>
      )}
    </>
  )
}
