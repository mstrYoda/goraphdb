import { useCallback, useEffect, useRef, useState } from 'react'
import { useLocation } from 'react-router-dom'
import { Bookmark, Braces, Download, FileCode2, History, ListTree, Loader2, Play, Share2, Square, Table, Terminal, Trash2 } from 'lucide-react'
import { api } from '../api/client'
import type { Saved } from '../components/CommandPalette'
import GraphViewer from '../components/GraphViewer'
import { mod } from '../components/Layout'
import Plan from '../components/Plan'
import QueryEditor from '../components/QueryEditor'
import ResultsTable from '../components/ResultsTable'
import { Dialog, Empty, ErrorBox, Tabs, useFeedback } from '../components/ui'
import { parseParams, toCSV, usedParams, withMode } from '../lib/cypher'
import { count, ms } from '../lib/format'
import { usePoll, useStored } from '../lib/hooks'
import { useSession } from '../session'
import type { CypherResponse } from '../types'

const EXAMPLES: [string, string, string?][] = [
  ['Some nodes', 'MATCH (n) RETURN n LIMIT 25'],
  ['Who is connected to whom', 'MATCH (a)-[r]->(b) RETURN a, type(r), b LIMIT 25'],
  ['Count nodes', 'MATCH (n) RETURN count(n) AS nodes'],
  ['Find by property', 'MATCH (n:Person {name: $name})\nRETURN n', '{"name": "Alice"}'],
  ['Friends of friends', 'MATCH (a:Person {name: $name})-[:FOLLOWS*1..2]->(b)\nRETURN b LIMIT 25', '{"name": "Alice"}'],
  ['Create two people', 'CREATE (a:Person {name: "Alice", age: 30})-[:FOLLOWS]->(b:Person {name: "Bob", age: 27})\nRETURN a, b'],
  ['Create or find', 'MERGE (n:Person {name: $name})\nRETURN n', '{"name": "Alice"}'],
  ['Similar vectors', 'MATCH (m:Memory)\nRETURN m.text, vector.similarity.cosine(m.embedding, $q) AS score\nORDER BY score DESC LIMIT 10', '{"q": [0.1, 0.2, 0.3]}'],
  ['Words and meaning', 'MATCH (m:Memory)\nRETURN m.text, search.hybrid(m.text, $words, m.embedding, $q) AS score\nORDER BY score DESC LIMIT 10', '{"words": "green tea", "q": [0.1, 0.2, 0.3]}'],
]

type View = 'table' | 'graph' | 'json' | 'plan'

export default function EditorPage() {
  const { state } = useLocation() as { state: { query?: string; params?: string } | null }
  const { who } = useSession()
  const { toast } = useFeedback()
  const [query, setQuery] = useStored('goraphdb.query', 'MATCH (n) RETURN n LIMIT 25', sessionStorage)
  const [params, setParams] = useStored('goraphdb.params', '', sessionStorage)
  const [history, setHistory] = useStored<{ query: string; params: string }[]>('goraphdb.history', [], sessionStorage)
  const [saved, setSaved] = useStored<Saved[]>('goraphdb.saved', [])
  const [result, setResult] = useState<CypherResponse | null>(null)
  const [error, setError] = useState('')
  const [view, setView] = useState<View>('table')
  const [busy, setBusy] = useState(false)
  const [panel, setPanel] = useState<'examples' | 'history' | 'saved'>('examples')
  const [saving, setSaving] = useState(false)
  const abort = useRef<AbortController | null>(null)
  const schema = usePoll(() => api.schema(), 0)

  useEffect(() => {
    if (state?.query) {
      setQuery(state.query)
      setParams(state.params ?? '')
      window.history.replaceState({}, '') // a reload keeps later edits
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [state])
  useEffect(() => () => abort.current?.abort(), [])

  const used = usedParams(query)
  const showParams = used.length > 0 || params.trim() !== ''

  const execute = useCallback(async (mode?: 'EXPLAIN' | 'PROFILE') => {
    if (!query.trim() || abort.current) return
    const c = new AbortController()
    abort.current = c
    setBusy(true)
    setError('')
    try {
      const r = await api.cypher(mode ? withMode(query, mode) : query, parseParams(params), c.signal)
      setResult(r)
      setView((v) => (r.plan ? 'plan' : r.graph?.nodes.length ? (v === 'table' || v === 'plan' ? 'graph' : v) : v === 'json' ? v : 'table'))
      setHistory((h) => [{ query, params }, ...h.filter((x) => x.query !== query || x.params !== params)].slice(0, 50))
    } catch (e) {
      setResult(null)
      setError(c.signal.aborted ? 'Stopped' : (e as Error).message)
    } finally {
      abort.current = null
      setBusy(false)
    }
  }, [query, params, setHistory])

  const save = (type: 'csv' | 'json') => {
    if (!result) return
    const body = type === 'csv' ? toCSV(result.columns, result.rows) : JSON.stringify(result.rows, null, 2)
    const a = document.createElement('a')
    a.href = URL.createObjectURL(new Blob([body], { type: type === 'csv' ? 'text/csv' : 'application/json' }))
    a.download = `result.${type}`
    a.click()
    URL.revokeObjectURL(a.href)
  }
  const load = (q: string, p = '') => { setQuery(q); setParams(p) }

  const graph = result?.graph
  const hasGraph = !!graph?.nodes.length
  const entries = panel === 'examples' ? EXAMPLES.map(([name, q, p]) => ({ name, query: q, params: p ?? '' })) : panel === 'saved' ? saved : history.map((h) => ({ name: '', ...h }))

  return (
    <div className="flex flex-col xl:flex-row gap-5 xl:h-[calc(100dvh-48px)]">
      <div className="flex-1 flex flex-col min-w-0">
        <header className="mb-4">
          <h1 className="page-title">Editor</h1>
          <p className="page-subtitle">{who.role === 'read' ? 'Your token is read-only: statements that change data are refused.' : 'Run Cypher and see the result as a table, a graph or JSON.'}</p>
        </header>

        <div className="card overflow-hidden focus-within:border-slate-700 transition-colors flex-shrink-0">
          <div className="flex flex-wrap items-center gap-1.5 px-3 py-1.5 border-b border-slate-800 bg-slate-925/60">
            <span className="mr-auto"><span className="badge max-sm:hidden border-violet-400/25 bg-violet-400/10 text-violet-300 font-mono">cypher</span></span>
            <button className="btn-ghost h-7" onClick={() => setSaving(true)} disabled={!query.trim()}><Bookmark className="w-3.5 h-3.5" /> Save</button>
            <button className="btn-ghost h-7" onClick={() => execute('EXPLAIN')} disabled={busy} title="Show the plan without running the query"><ListTree className="w-3.5 h-3.5" /> Explain</button>
            <button className="btn-ghost h-7" onClick={() => execute('PROFILE')} disabled={busy} title="Run the query and measure the plan">Profile</button>
            {busy ? (
              <button onClick={() => abort.current?.abort()} className="btn-secondary h-7"><Square className="w-3 h-3 fill-current text-red-400" /> Stop</button>
            ) : (
              <button onClick={() => execute()} disabled={!query.trim()} className="btn-accent h-7 pl-2.5 pr-2">
                <Play className="w-3.5 h-3.5 fill-current" /> Run
                <span className="ml-1 hidden sm:inline rounded bg-slate-950/15 px-1 font-mono text-[10px]">{mod} ↵</span>
              </button>
            )}
          </div>
          <div className="py-1"><QueryEditor value={query} onChange={setQuery} onRun={() => execute()} schema={schema.data} /></div>
          {showParams && (
            <label className="flex items-start gap-3 px-3 py-2 border-t border-slate-800 bg-slate-925/60">
              <span className="pt-1 text-xs text-slate-400">Parameters</span>
              <textarea rows={Math.min(6, params.split('\n').length)} spellCheck={false} value={params} onChange={(e) => setParams(e.target.value)} placeholder={`{${used.map((u) => `"${u}": …`).join(', ')}}`} className="flex-1 bg-transparent font-mono text-[12px] leading-6 text-slate-100 placeholder:text-slate-600 outline-none resize-y" />
            </label>
          )}
        </div>

        {error && <div className="mt-3"><ErrorBox title={error === 'Stopped' ? undefined : 'Query failed'} error={error} /></div>}

        {result && (
          <div className="flex flex-wrap items-center gap-3 mt-4 mb-2.5">
            <Tabs label="Result view" value={view} onChange={setView} tabs={[
              ...(result.plan ? [{ id: 'plan' as View, name: <><ListTree className="w-3.5 h-3.5" /> Plan</> }] : []),
              { id: 'table', name: <><Table className="w-3.5 h-3.5" /> Table</> },
              { id: 'graph', name: <><Share2 className="w-3.5 h-3.5" /> Graph</>, disabled: !hasGraph },
              { id: 'json', name: <><Braces className="w-3.5 h-3.5" /> JSON</> },
            ]} />
            <span className="text-xs text-slate-500 tabular-nums" role="status">{count(result.rowCount)} {result.rowCount === 1 ? 'row' : 'rows'} · {ms(result.execTimeMs)}</span>
            {result.rows.length > 0 && (
              <span className="ml-auto flex items-center gap-1">
                <Download className="w-3.5 h-3.5 text-slate-500" />
                <button className="btn-ghost h-7 px-2" onClick={() => save('csv')}>CSV</button>
                <button className="btn-ghost h-7 px-2" onClick={() => save('json')}>JSON</button>
              </span>
            )}
          </div>
        )}

        <div className={`flex-1 min-h-[320px] ${result ? '' : 'mt-4'} ${busy ? 'opacity-60' : ''} transition-opacity`} aria-busy={busy}>
          {!result && !error && (
            <div className="h-full rounded-xl border border-dashed border-slate-800 canvas-dots grid place-items-center">
              {busy ? <Loader2 className="w-5 h-5 animate-spin text-slate-500" /> : <Empty icon={Terminal} title="Run a query to see results">Press <span className="kbd">{mod}</span> <span className="kbd">↵</span>. Suggestions come from your own labels and properties.</Empty>}
            </div>
          )}
          {result && view === 'plan' && result.plan && <Plan plan={result.plan} />}
          {result && view === 'table' && (result.rows.length ? <ResultsTable columns={result.columns} rows={result.rows} /> : <div className="card p-6 text-sm text-slate-400">The statement returned no rows.</div>)}
          {result && view === 'graph' && hasGraph && <GraphViewer nodes={graph!.nodes} edges={graph!.edges} />}
          {result && view === 'json' && <pre className="card h-full max-h-[70dvh] xl:max-h-none overflow-auto p-4 font-mono text-[12px] leading-relaxed text-slate-300">{JSON.stringify(result.rows.slice(0, 1000), null, 2)}{result.rows.length > 1000 && '\n… the first 1,000 rows; download the rest'}</pre>}
        </div>
      </div>

      <aside className="xl:w-72 flex-shrink-0 xl:pt-[64px]">
        <Tabs label="Query lists" value={panel} onChange={setPanel} tabs={[{ id: 'examples', name: 'Examples' }, { id: 'saved', name: <><FileCode2 className="w-3.5 h-3.5" /> Saved</> }, { id: 'history', name: <><History className="w-3.5 h-3.5" /> History</> }]} />
        <div className="card mt-2.5 p-1.5 xl:max-h-[calc(100dvh-180px)] overflow-auto">
          {entries.length === 0 && <p className="px-2.5 py-3 text-xs text-slate-500">{panel === 'saved' ? 'Queries you save stay in this browser.' : 'Queries you run appear here until you close the tab.'}</p>}
          {entries.map((e, i) => (
            <div key={i} className="group flex items-center rounded-lg hover:bg-slate-800/60">
              <button className="flex-1 min-w-0 text-left px-2.5 py-2" onClick={() => load(e.query, e.params)} title={e.query}>
                {e.name && <span className="block text-[12.5px] text-slate-200 truncate">{e.name}</span>}
                <span className="block font-mono text-[11px] text-slate-500 truncate">{e.query.replace(/\s+/g, ' ')}</span>
              </button>
              {panel === 'saved' && <button className="icon-btn w-7 h-7 mr-1" aria-label={`Delete saved query ${e.name}`} onClick={() => setSaved(saved.filter((_, k) => k !== i))}><Trash2 className="w-3.5 h-3.5" /></button>}
            </div>
          ))}
          {panel === 'history' && history.length > 0 && <button className="w-full py-2 text-xs text-slate-500 hover:text-slate-200" onClick={() => setHistory([])}>Clear history</button>}
        </div>
      </aside>

      {saving && (
        <Dialog title="Save query" onClose={() => setSaving(false)}>
          <form onSubmit={(e) => {
            e.preventDefault()
            const name = String(new FormData(e.currentTarget).get('name')).trim()
            if (!name) return
            setSaved([{ name, query, params }, ...saved.filter((s) => s.name !== name)])
            setPanel('saved')
            setSaving(false)
            toast(`Saved “${name}” in this browser`)
          }}>
            <label className="text-xs text-slate-400">Name<input name="name" autoFocus required maxLength={80} className="input mt-1.5" /></label>
            <div className="mt-5 flex justify-end gap-2"><button type="button" className="btn-secondary" onClick={() => setSaving(false)}>Cancel</button><button className="btn-accent">Save</button></div>
          </form>
        </Dialog>
      )}
    </div>
  )
}
