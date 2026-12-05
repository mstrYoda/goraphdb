import { useState, useCallback } from 'react'
import { Clock, Table, Share2, Braces, Rows3, History, Sparkles, AlertCircle, Terminal } from 'lucide-react'
import QueryEditor from '../components/QueryEditor'
import ResultsTable from '../components/ResultsTable'
import GraphViewer from '../components/GraphViewer'
import { api } from '../api/client'
import type { CypherResponse } from '../types'

const EXAMPLES = [
  'MATCH (n) RETURN n LIMIT 25',
  'MATCH (n {name: "Alice"}) RETURN n',
  'MATCH (n) WHERE n.age > 25 RETURN n.name, n.age',
  'MATCH (a)-[:follows]->(b) RETURN a, b LIMIT 25',
  'MATCH (a {name: "Alice"})-[:follows]->(b) RETURN b.name',
  'MATCH (a)-[:follows*1..2]->(b) RETURN b LIMIT 25',
  'MATCH (a)-[r]->(b) RETURN type(r), a, b LIMIT 25',
  'MATCH (n) RETURN n.name, n.age ORDER BY n.age DESC LIMIT 10',
  'CREATE (n:Person {name: "Alice", age: 30}) RETURN n',
  'CREATE (a:Person {name: "Bob"})-[:FOLLOWS]->(b:Person {name: "Charlie"}) RETURN a, b',
  'CREATE (n:City {name: "Istanbul", population: 16000000})',
  'MERGE (n:Person {name: "Alice"}) RETURN n',
]

export default function QueryPage() {
  const [query, setQuery] = useState('MATCH (n) RETURN n LIMIT 25')
  const [result, setResult] = useState<CypherResponse | null>(null)
  const [error, setError] = useState('')
  const [loading, setLoading] = useState(false)
  const [view, setView] = useState<'table' | 'graph' | 'json'>('table')
  const [history, setHistory] = useState<string[]>([])

  const execute = useCallback(async () => {
    const q = query.trim()
    if (!q) return
    setLoading(true)
    setError('')
    setResult(null)

    try {
      const res = await api.executeCypher(q)
      setResult(res)
      // Auto-switch to graph view if results have graph data.
      if (res.graph.nodes.length > 0) {
        setView('graph')
      } else {
        setView('table')
      }
      setHistory((prev) =>
        [q, ...prev.filter((h) => h !== q)].slice(0, 20),
      )
    } catch (e: any) {
      setError(e.message)
    } finally {
      setLoading(false)
    }
  }, [query])

  const hasGraph = !!result && result.graph.nodes.length > 0

  return (
    <div className="flex gap-5 h-[calc(100vh-48px)]">
      {/* Main column */}
      <div className="flex-1 flex flex-col min-w-0">
        <header className="flex items-end justify-between mb-4">
          <div>
            <h1 className="page-title">Query</h1>
            <p className="page-subtitle">Run Cypher against this node. Results render as a table or an interactive graph.</p>
          </div>
        </header>

        <QueryEditor value={query} onChange={setQuery} onExecute={execute} loading={loading} />

        {/* Error */}
        {error && (
          <div role="alert" className="mt-3 flex items-start gap-2.5 rounded-xl border border-red-500/25 bg-red-500/[0.07] px-4 py-3">
            <AlertCircle className="w-4 h-4 mt-0.5 text-red-400 flex-shrink-0" />
            <div className="min-w-0">
              <p className="text-[13px] font-medium text-red-300">Query failed</p>
              <p className="mt-0.5 font-mono text-[12px] text-red-300/80 break-words">{error}</p>
            </div>
          </div>
        )}

        {/* Results toolbar */}
        {result && (
          <div className="flex items-center justify-between mt-4 mb-2.5">
            <div className="segmented" role="tablist" aria-label="Result view">
              <button role="tab" aria-selected={view === 'table'} data-active={view === 'table'} onClick={() => setView('table')}>
                <Table className="w-3.5 h-3.5" /> Table
              </button>
              <button role="tab" aria-selected={view === 'graph'} data-active={view === 'graph'} onClick={() => setView('graph')} disabled={!hasGraph} className="disabled:opacity-40">
                <Share2 className="w-3.5 h-3.5" /> Graph
              </button>
              <button role="tab" aria-selected={view === 'json'} data-active={view === 'json'} onClick={() => setView('json')}>
                <Braces className="w-3.5 h-3.5" /> JSON
              </button>
            </div>
            <div className="flex items-center gap-3 font-mono text-[11px] text-slate-500">
              <span className="flex items-center gap-1">
                <Rows3 className="w-3 h-3" />
                {result.rowCount} {result.rowCount === 1 ? 'row' : 'rows'}
              </span>
              {hasGraph && (
                <span>
                  {result.graph.nodes.length}n · {result.graph.edges.length}r
                </span>
              )}
              <span className="flex items-center gap-1 text-emerald-300/90">
                <Clock className="w-3 h-3" />
                {result.execTimeMs.toFixed(2)} ms
              </span>
            </div>
          </div>
        )}

        {/* Results area */}
        <div className={`flex-1 min-h-0 ${result ? '' : 'mt-4'}`}>
          {loading && !result && (
            <div className="card h-full grid place-items-center">
              <div className="flex items-center gap-2 text-sm text-slate-500">
                <span className="w-1.5 h-1.5 rounded-full bg-blue-400 animate-pulse-dot" />
                Executing query…
              </div>
            </div>
          )}
          {!loading && !result && !error && (
            <div className="h-full rounded-xl border border-dashed border-slate-800 canvas-dots grid place-items-center">
              <div className="text-center max-w-sm px-6">
                <div className="mx-auto grid place-items-center w-10 h-10 rounded-xl border border-slate-800 bg-slate-900">
                  <Terminal className="w-4 h-4 text-slate-400" />
                </div>
                <p className="mt-3 text-sm font-medium text-slate-200">Run a query to see results</p>
                <p className="mt-1 text-xs text-slate-500">
                  Press <span className="kbd">⌘</span> <span className="kbd">↵</span> or pick an example from the panel on the right.
                </p>
              </div>
            </div>
          )}
          {result && view === 'table' && (
            result.rows.length > 0 ? (
              <ResultsTable columns={result.columns} rows={result.rows} />
            ) : (
              <div className="card p-6 text-sm text-slate-500">Query returned no rows.</div>
            )
          )}
          {result && view === 'graph' && (
            <GraphViewer nodes={result.graph.nodes} edges={result.graph.edges} />
          )}
          {result && view === 'json' && (
            <pre className="card h-full overflow-auto p-4 font-mono text-[12px] leading-relaxed text-slate-300">
              {JSON.stringify(result.rows, null, 2)}
            </pre>
          )}
        </div>
      </div>

      {/* Right rail */}
      <aside className="w-72 flex-shrink-0 flex flex-col gap-4 overflow-auto pt-[60px]">
        <section className="card">
          <div className="card-header">
            <h2 className="card-title flex items-center gap-2">
              <Sparkles className="w-3.5 h-3.5 text-violet-300" /> Examples
            </h2>
          </div>
          <div className="p-1.5">
            {EXAMPLES.map((ex, i) => (
              <button
                key={i}
                onClick={() => setQuery(ex)}
                className="block w-full text-left px-2.5 py-1.5 text-[11.5px] font-mono text-slate-400 hover:text-slate-100 hover:bg-slate-800/60 rounded-md transition-colors truncate"
                title={ex}
              >
                {ex}
              </button>
            ))}
          </div>
        </section>

        <section className="card">
          <div className="card-header">
            <h2 className="card-title flex items-center gap-2">
              <History className="w-3.5 h-3.5 text-slate-400" /> History
            </h2>
            {history.length > 0 && (
              <button onClick={() => setHistory([])} className="text-[11px] text-slate-500 hover:text-slate-300">
                Clear
              </button>
            )}
          </div>
          <div className="p-1.5">
            {history.length === 0 && (
              <p className="px-2.5 py-2 text-xs text-slate-600">Queries you run appear here.</p>
            )}
            {history.map((h, i) => (
              <button
                key={i}
                onClick={() => setQuery(h)}
                className="block w-full text-left px-2.5 py-1.5 text-[11.5px] font-mono text-slate-400 hover:text-slate-100 hover:bg-slate-800/60 rounded-md transition-colors truncate"
                title={h}
              >
                {h}
              </button>
            ))}
          </div>
        </section>
      </aside>
    </div>
  )
}
