import { useState, type FormEvent } from 'react'
import { Link, useNavigate, useSearchParams } from 'react-router-dom'
import { Fingerprint, KeyRound, RefreshCw, Shapes, Trash2 } from 'lucide-react'
import { api } from '../api/client'
import SchemaGraph from '../components/SchemaGraph'
import { Empty, Fallback, PageHeader, Section, Tabs, useAction, useFeedback } from '../components/ui'
import { checkName } from '../lib/cypher'
import { compact, count, percent } from '../lib/format'
import { usePoll } from '../lib/hooks'
import { useSession } from '../session'
import type { Schema } from '../types'

type Tab = 'graph' | 'indexes'
const n = (c: number, more?: boolean) => `${count(c)}${more ? '+' : ''}`

export default function SchemaPage() {
  const [params, setParams] = useSearchParams()
  const tab: Tab = params.get('tab') === 'indexes' ? 'indexes' : 'graph'
  const p = usePoll(() => api.schema(true), 0)
  const s = p.data
  return (
    <div className="max-w-7xl mx-auto">
      <PageHeader title="Schema" sub="What the graph contains. Properties and connections come from a sample of it.">
        <button className="btn-secondary" onClick={() => p.refresh()}><RefreshCw className="w-3.5 h-3.5" /> Refresh</button>
      </PageHeader>
      <div className="mb-4"><Tabs label="View" value={tab} onChange={(t) => setParams(t === 'graph' ? {} : { tab: t }, { replace: true })} tabs={[{ id: 'graph', name: 'Labels and relationships' }, { id: 'indexes', name: 'Indexes and constraints' }]} /></div>
      {!s ? <div className="card"><Fallback error={p.error} loading={p.loading} what="the schema" /></div> : tab === 'graph' ? <Structure s={s} /> : <Indexes s={s} refresh={p.refresh} />}
    </div>
  )
}

function Structure({ s }: { s: Schema }) {
  const go = useNavigate()
  if (s.nodes === 0) return <div className="card"><Empty icon={Shapes} title="The graph is empty">Create the first nodes in the <Link to="/query" className="text-blue-300">editor</Link>.</Empty></div>
  return (
    <>
      <div className="h-[380px] rounded-xl border border-slate-800 canvas-dots overflow-hidden mb-4"><SchemaGraph schema={s} onLabel={(l) => go(`/explorer?label=${encodeURIComponent(l)}`)} /></div>
      <div className="grid lg:grid-cols-2 gap-4 items-start">
        <Section title={`Labels (${s.labels.length})`}>
          <ul className="divide-y divide-slate-800/60">
            {s.labels.map((l) => (
              <li key={l.name} className="px-4 py-3">
                <div className="flex items-baseline justify-between gap-3">
                  <Link className="font-mono text-[13px] text-white hover:text-blue-300 truncate" to={`/explorer?label=${encodeURIComponent(l.name)}`}>{l.name}</Link>
                  <span className="text-xs text-slate-400 tabular-nums">{n(l.count, l.at_least)}</span>
                </div>
                <div className="mt-2 flex flex-wrap gap-1.5">
                  {l.properties.map((x) => (
                    <span key={x.name} className="inline-flex items-center gap-1.5 h-6 px-2 rounded-md border border-slate-800 bg-slate-925 font-mono text-[11px] text-slate-300" title={`On ${percent(x.seen / l.sampled)} of ${l.sampled} sampled nodes`}>
                      {x.name} <span className="text-slate-500">{x.types.join('|')}{x.seen < l.sampled ? '?' : ''}</span>
                    </span>
                  ))}
                </div>
              </li>
            ))}
            {s.labels.length === 0 && <li className="p-4 text-sm text-slate-500">No node has a label.</li>}
          </ul>
        </Section>
        <div className="space-y-4">
          <Section title={`Relationship types (${s.relationships.length})`}>
            <ul className="divide-y divide-slate-800/60">
              {s.relationships.map((r) => (
                <li key={r.type} className="px-4 py-3">
                  <div className="flex items-baseline justify-between gap-3"><span className="font-mono text-[13px] text-white truncate">{r.type}</span><span className="text-xs text-slate-400 tabular-nums">{n(r.count, r.at_least)}</span></div>
                  <p className="mt-1 text-xs text-slate-500 break-words">{r.connections.slice(0, 4).map((c) => `${c.from || '(no label)'} → ${c.to || '(no label)'}`).join(', ')}{r.connections.length > 4 && ` and ${r.connections.length - 4} more`}</p>
                </li>
              ))}
              {s.relationships.length === 0 && <li className="p-4 text-sm text-slate-500">No relationships yet.</li>}
            </ul>
          </Section>
          {s.vectors.length > 0 && (
            <Section title="Vectors">
              <ul className="divide-y divide-slate-800/60">
                {s.vectors.map((v) => <li key={v.property} className="flex items-baseline justify-between gap-3 px-4 py-3"><span className="font-mono text-[13px] text-white truncate">{v.property}</span><span className="text-xs text-slate-400 tabular-nums whitespace-nowrap">{n(v.count, v.at_least)} × {v.dimensions} dimensions</span></li>)}
              </ul>
            </Section>
          )}
        </div>
      </div>
    </>
  )
}

function Indexes({ s, refresh }: { s: Schema; refresh: () => void }) {
  const { can } = useSession()
  const { confirm } = useFeedback()
  const { run, busy } = useAction()
  const w = can('write')
  const names = [...new Set(s.labels.flatMap((l) => l.properties.map((p) => p.name)))].sort()
  const act = async (f: () => Promise<unknown>, ok: string) => { if (await run(f, ok)) refresh() }
  const add = (f: (d: FormData) => Promise<unknown>, ok: string) => async (e: FormEvent<HTMLFormElement>) => {
    e.preventDefault()
    const form = e.currentTarget
    if (await run(() => f(new FormData(form)), ok)) { form.reset(); refresh() }
  }
  return (
    <div className="grid lg:grid-cols-2 gap-4 items-start">
      <datalist id="props">{names.map((x) => <option key={x} value={x} />)}</datalist>
      <datalist id="labels">{s.labels.map((x) => <option key={x.name} value={x.name} />)}</datalist>
      <Section title="Property indexes" icon={KeyRound}>
        <p className="px-4 pt-3 text-xs text-slate-500">Finding a node by an indexed property does not scan the graph. Each index makes writes to its property slightly slower.</p>
        {w && (
          <form className="flex gap-2 p-4" onSubmit={add(async (d) => api.createIndex(checkName(String(d.get('p')), 'Property')), 'Index created')}>
            <input name="p" required list="props" className="input font-mono" placeholder="property" aria-label="Property" />
            <button className="btn-accent h-9" disabled={busy}>Create</button>
          </form>
        )}
        <ul className="border-t border-slate-800 divide-y divide-slate-800/60">
          {s.indexes.map((x) => (
            <li key={x} className="flex items-center gap-2 px-4 h-12">
              <span className="font-mono text-[13px] text-white truncate">{x}</span>
              {w && <span className="ml-auto flex">
                <button className="icon-btn" disabled={busy} aria-label={`Rebuild index ${x}`} title="Rebuild" onClick={() => act(() => api.rebuildIndex(x), `Rebuilt the index on ${x}`)}><RefreshCw className="w-3.5 h-3.5" /></button>
                <button className="icon-btn hover:text-red-400" disabled={busy} aria-label={`Drop index ${x}`} title="Drop" onClick={async () => { if (await confirm({ title: `Drop the index on ${x}?`, body: 'No data is lost, but queries that filter by this property get slower.', action: 'Drop index', danger: true })) act(() => api.dropIndex(x), `Dropped the index on ${x}`) }}><Trash2 className="w-3.5 h-3.5" /></button>
              </span>}
            </li>
          ))}
          {s.composite_indexes.map((x) => <li key={x.join()} className="flex items-center gap-2 px-4 h-12 font-mono text-[13px] text-white">{x.join(' + ')}<span className="badge border-slate-700 text-slate-400 font-sans ml-auto">composite</span></li>)}
          {s.indexes.length + s.composite_indexes.length === 0 && <li className="p-4 text-sm text-slate-500">No indexes yet.</li>}
        </ul>
      </Section>
      <Section title="Unique constraints" icon={Fingerprint}>
        <p className="px-4 pt-3 text-xs text-slate-500">No two nodes with the label can have the same value. Creating one fails if there are duplicates already.</p>
        {w && (
          <form className="flex gap-2 p-4" onSubmit={add(async (d) => api.createConstraint(checkName(String(d.get('l')), 'Label'), checkName(String(d.get('p')), 'Property')), 'Constraint created')}>
            <input name="l" required list="labels" className="input font-mono" placeholder="Label" aria-label="Label" />
            <input name="p" required list="props" className="input font-mono" placeholder="property" aria-label="Unique property" />
            <button className="btn-accent h-9" disabled={busy}>Create</button>
          </form>
        )}
        <ul className="border-t border-slate-800 divide-y divide-slate-800/60">
          {s.constraints.map((c) => (
            <li key={c.label + c.property} className="flex items-center gap-2 px-4 h-12">
              <span className="font-mono text-[13px] text-white truncate">{c.label}.{c.property}</span>
              {w && <button className="icon-btn ml-auto hover:text-red-400" disabled={busy} aria-label={`Drop constraint ${c.label}.${c.property}`} title="Drop" onClick={async () => { if (await confirm({ title: `Drop the constraint on ${c.label}.${c.property}?`, body: 'Duplicates become possible.', action: 'Drop constraint', danger: true })) act(() => api.dropConstraint(c.label, c.property), 'Constraint dropped') }}><Trash2 className="w-3.5 h-3.5" /></button>}
            </li>
          ))}
          {s.constraints.length === 0 && <li className="p-4 text-sm text-slate-500">No constraints yet.</li>}
        </ul>
      </Section>
      <p className="text-xs text-slate-500 lg:col-span-2">{compact(s.nodes)} nodes and {compact(s.edges)} relationships in the graph.</p>
    </div>
  )
}
