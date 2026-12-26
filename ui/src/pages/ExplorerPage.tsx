import { useCallback, useEffect, useState, type FormEvent } from 'react'
import { useSearchParams } from 'react-router-dom'
import { ChevronLeft, ChevronRight, Compass, Link2, Pencil, Plus, Trash2, X } from 'lucide-react'
import { api } from '../api/client'
import GraphViewer from '../components/GraphViewer'
import { Dialog, Empty, ErrorBox, Fallback, useAction, useFeedback } from '../components/ui'
import { checkName, parseValue } from '../lib/cypher'
import { count } from '../lib/format'
import { usePoll } from '../lib/hooks'
import { useSession } from '../session'
import type { NeighborhoodResponse, Props } from '../types'

const PAGE = 50
const nameOf = (id: number, p?: Props) => String(p?.name ?? p?.title ?? p?.label ?? p?.username ?? `Node ${id}`)
const show = (v: unknown) => (typeof v === 'object' ? JSON.stringify(v) : String(v))

export default function ExplorerPage() {
  const [params, setParams] = useSearchParams()
  const label = params.get('label') ?? ''
  const id = /^\d+$/.test(params.get('node') ?? '') ? Number(params.get('node')) : null
  const { can } = useSession()
  const [stack, setStack] = useState<number[]>([0])
  const [creating, setCreating] = useState(false)
  const schema = usePoll(() => api.schema(), 0)
  const cursor = stack[stack.length - 1]
  const list = usePoll(() => api.nodes(cursor, PAGE, label || undefined), 0, [cursor, label])

  const patch = useCallback((p: Record<string, string | null>) => setParams((old) => {
    const next = new URLSearchParams(old)
    for (const [k, v] of Object.entries(p)) v ? next.set(k, v) : next.delete(k)
    return next
  }), [setParams])
  const select = useCallback((n: number | null) => patch({ node: n === null ? null : String(n) }), [patch])
  const nodes = list.data?.nodes ?? []

  return (
    <div className="flex flex-col lg:flex-row gap-5 lg:h-[calc(100dvh-48px)]">
      <div className="lg:w-72 flex-shrink-0 flex flex-col min-h-0">
        <div className="flex items-end justify-between mb-4">
          <div><h1 className="page-title">Explorer</h1><p className="page-subtitle">Browse nodes and follow their relationships.</p></div>
        </div>
        <div className="flex gap-2 mb-2">
          <select className="input flex-1 min-w-0" aria-label="Label" value={label} onChange={(e) => { setStack([0]); patch({ label: e.target.value }) }}>
            <option value="">All labels</option>
            {label && !schema.data?.labels.some((l) => l.name === label) && <option value={label}>{label}</option>}
            {schema.data?.labels.map((l) => <option key={l.name} value={l.name}>{l.name} ({count(l.count)}{l.at_least ? '+' : ''})</option>)}
          </select>
          {can('write') && <button className="btn-secondary h-9" onClick={() => setCreating(true)}><Plus className="w-3.5 h-3.5" /> New</button>}
        </div>
        <form className="mb-3" onSubmit={(e: FormEvent<HTMLFormElement>) => { e.preventDefault(); const v = String(new FormData(e.currentTarget).get('id')).trim(); if (/^\d+$/.test(v)) select(Number(v)) }}>
          <input name="id" inputMode="numeric" pattern="\s*\d+\s*" title="A number" className="input font-mono" placeholder="Go to node id" aria-label="Go to node id" />
        </form>
        <div className={`card flex-1 overflow-auto min-h-[120px] ${id !== null ? 'max-lg:max-h-48' : 'max-lg:max-h-[60dvh]'}`}>
          <Fallback error={list.error} loading={list.loading} what="nodes" />
          {list.data && nodes.length === 0 && <p className="p-6 text-center text-sm text-slate-500">No nodes</p>}
          <ul>
            {nodes.map((n) => (
              <li key={n.id}>
                <button aria-current={id === n.id} onClick={() => select(n.id)} className={`w-full text-left px-4 py-2.5 border-l-2 transition-colors ${id === n.id ? 'bg-slate-800/70 border-blue-400' : 'border-transparent hover:bg-slate-850'}`}>
                  <span className="block text-[13px] text-slate-100 truncate">{nameOf(n.id, n.props)}</span>
                  <span className="block font-mono text-[11px] text-slate-500 truncate">{n.id}{n.labels?.length ? ` · ${n.labels.join(' ')}` : ''}</span>
                </button>
              </li>
            ))}
          </ul>
        </div>
        <div className="flex items-center justify-between mt-2 text-xs text-slate-500">
          <span>Page {stack.length}</span>
          <span className="flex">
            <button className="icon-btn disabled:opacity-30" aria-label="Previous page" disabled={stack.length === 1} onClick={() => setStack(stack.slice(0, -1))}><ChevronLeft className="w-4 h-4" /></button>
            <button className="icon-btn disabled:opacity-30" aria-label="Next page" disabled={!list.data?.has_more} onClick={() => setStack([...stack, list.data!.next_cursor])}><ChevronRight className="w-4 h-4" /></button>
          </span>
        </div>
      </div>
      <div className="flex-1 min-w-0 min-h-[420px] flex flex-col">
        {id === null ? (
          <div className="flex-1 rounded-xl border border-dashed border-slate-800 canvas-dots grid place-items-center"><Empty icon={Compass} title="Choose a node">Its properties and neighbors appear here.</Empty></div>
        ) : (
          <NodeView key={id} id={id} onSelect={select} onChanged={list.refresh} />
        )}
      </div>
      {creating && <CreateNode onClose={() => setCreating(false)} onCreated={(n) => { setCreating(false); list.refresh(); select(n) }} />}
    </div>
  )
}

function NodeView({ id, onSelect, onChanged }: { id: number; onSelect: (n: number | null) => void; onChanged: () => void }) {
  const { can } = useSession()
  const { confirm } = useFeedback()
  const { run, busy } = useAction()
  const hood = usePoll<NeighborhoodResponse>(() => api.neighborhood(id), 0, [id])
  const [edit, setEdit] = useState<{ key: string; value: string; fresh: boolean } | null>(null)
  const [linking, setLinking] = useState(false)

  if (!hood.data) return <div className="card"><Fallback error={hood.error} loading={hood.loading} what={`node ${id}`} /></div>
  const n = hood.data.center
  const props = Object.entries(n.props ?? {}).sort(([a], [b]) => a.localeCompare(b))
  const done = () => { hood.refresh(); onChanged() }

  const save = async (e: FormEvent) => {
    e.preventDefault()
    if (!edit) return
    if (await run(async () => api.updateNode(id, { [checkName(edit.key, 'Property')]: parseValue(edit.value) }), `Saved ${edit.key}`)) { setEdit(null); done() }
  }
  const removeProp = async (k: string) => {
    setEdit(null)
    if (await confirm({ title: `Remove ${k}?`, body: `The property is removed from node ${id}.`, action: 'Remove', danger: true }))
      if (await run(async () => api.cypher(`MATCH (n) WHERE id(n) = $id REMOVE n.${checkName(k, 'Property')}`, { id }), `Removed ${k}`)) done()
  }
  const remove = async () => {
    // The page may not have reloaded since the last change; ask for the count now.
    const e = await api.neighborhood(id).then((h) => h.total_edges, () => hood.data!.total_edges)
    if (await confirm({ title: `Delete ${nameOf(id, n.props)}?`, danger: true, action: 'Delete node', body: `Node ${id} and its ${e === 1 ? 'relationship' : `${count(e)} relationships`} are deleted. This cannot be undone.` }))
      if (await run(() => api.deleteNode(id), `Deleted node ${id}`)) { onSelect(null); onChanged() }
  }

  return (
    <>
      <section className="card mb-4 flex-shrink-0">
        <div className="card-header gap-3">
          <div className="min-w-0">
            <h2 className="text-sm font-medium text-white truncate">{nameOf(id, n.props)}</h2>
            <p className="font-mono text-[11px] text-slate-500 truncate">id {id}{n.labels?.map((l) => ` · ${l}`)}</p>
          </div>
          <span className="flex items-center gap-1">
            {can('write') && <>
              <button className="btn-ghost h-8 px-2" onClick={() => setEdit({ key: '', value: '', fresh: true })}><Plus className="w-3.5 h-3.5" /> <span className="max-sm:sr-only">Property</span></button>
              <button className="btn-ghost h-8 px-2" onClick={() => setLinking(true)}><Link2 className="w-3.5 h-3.5" /> <span className="max-sm:sr-only">Connect</span></button>
              <button className="icon-btn hover:text-red-400" onClick={remove} disabled={busy} aria-label="Delete node" title="Delete node"><Trash2 className="w-3.5 h-3.5" /></button>
            </>}
            <button className="icon-btn" onClick={() => onSelect(null)} aria-label="Close"><X className="w-4 h-4" /></button>
          </span>
        </div>
        <dl className="p-3 grid sm:grid-cols-2 2xl:grid-cols-3 gap-2 max-h-52 overflow-auto">
          {props.length === 0 && <p className="text-xs text-slate-500 p-1">No properties</p>}
          {props.map(([k, v]) => (
            <div key={k} className="group flex items-start gap-2 rounded-lg bg-slate-925 border border-slate-800 px-3 py-2 min-w-0">
              <div className="min-w-0 flex-1"><dt className="font-mono text-[11px] text-slate-500 truncate">{k}</dt><dd className="font-mono text-[12.5px] text-slate-100 truncate" title={show(v)}>{show(v)}</dd></div>
              {can('write') && <button className="icon-btn w-6 h-6 opacity-60 group-hover:opacity-100" aria-label={`Edit ${k}`} onClick={() => setEdit({ key: k, value: typeof v === 'string' ? v : JSON.stringify(v), fresh: false })}><Pencil className="w-3 h-3" /></button>}
            </div>
          ))}
        </dl>
      </section>
      {hood.data.total_edges > hood.data.edges.length && <p className="mb-2 text-xs text-slate-500">Showing {count(hood.data.edges.length)} of {count(hood.data.total_edges)} relationships.</p>}
      <div className="flex-1 min-h-[360px]">
        <GraphViewer nodes={[n, ...hood.data.neighbors.filter((x) => x.id !== id)]} edges={hood.data.edges} onNodeClick={(x) => x !== id && onSelect(x)} />
      </div>

      {edit && (
        <Dialog title={edit.fresh ? 'Add a property' : `Edit ${edit.key}`} onClose={() => setEdit(null)}>
          <form onSubmit={save} className="space-y-4">
            {edit.fresh && <label className="block text-xs text-slate-400">Name<input autoFocus required className="input mt-1.5 font-mono" value={edit.key} onChange={(e) => setEdit({ ...edit, key: e.target.value })} /></label>}
            <label className="block text-xs text-slate-400">Value<textarea autoFocus={!edit.fresh} rows={3} className="input mt-1.5 h-auto py-2 font-mono" value={edit.value} onChange={(e) => setEdit({ ...edit, value: e.target.value })} /></label>
            <p className="text-xs text-slate-500">Numbers, true, false and JSON lists are stored as such, everything else as text. Put a number in quotes to store it as text.</p>
            <div className="flex gap-2">
              {!edit.fresh && <button type="button" className="btn-ghost text-red-300" onClick={() => removeProp(edit.key)}>Remove property</button>}
              <button type="button" className="btn-secondary ml-auto" onClick={() => setEdit(null)}>Cancel</button><button className="btn-accent" disabled={busy}>Save</button>
            </div>
          </form>
        </Dialog>
      )}
      {linking && (
        <Dialog title={`Connect ${nameOf(id, n.props)}`} onClose={() => setLinking(false)}>
          <form className="space-y-4" onSubmit={async (e) => {
            e.preventDefault()
            const f = new FormData(e.currentTarget)
            if (await run(async () => api.createEdge(id, Number(f.get('to')), checkName(String(f.get('type')), 'Type')), 'Relationship created')) { setLinking(false); done() }
          }}>
            <label className="block text-xs text-slate-400">Relationship type<input name="type" autoFocus required className="input mt-1.5 font-mono" placeholder="FOLLOWS" /></label>
            <label className="block text-xs text-slate-400">To node id<input name="to" required inputMode="numeric" pattern="\d+" title="A number" className="input mt-1.5 font-mono" /></label>
            <div className="flex justify-end gap-2"><button type="button" className="btn-secondary" onClick={() => setLinking(false)}>Cancel</button><button className="btn-accent" disabled={busy}>Connect</button></div>
          </form>
        </Dialog>
      )}
    </>
  )
}

function CreateNode({ onClose, onCreated }: { onClose: () => void; onCreated: (id: number) => void }) {
  const [error, setError] = useState('')
  const [rows, setRows] = useState([{ k: 'name', v: '' }])
  const [label, setLabel] = useState('')
  useEffect(() => setError(''), [rows, label])
  const submit = async (e: FormEvent) => {
    e.preventDefault()
    try {
      const params: Record<string, unknown> = {}
      const props = rows.filter((r) => r.k.trim() && r.v !== '').map((r, i) => {
        params[`p${i}`] = parseValue(r.v)
        return `${checkName(r.k, 'Property')}: $p${i}`
      })
      const l = label.trim() ? `:${checkName(label, 'Label')}` : ''
      const r = await api.cypher(`CREATE (n${l}${props.length ? ` {${props.join(', ')}}` : ''}) RETURN n`, params)
      onCreated(r.graph!.nodes[0].id)
    } catch (e) {
      setError((e as Error).message)
    }
  }
  const set = (i: number, p: Partial<{ k: string; v: string }>) => setRows(rows.map((r, k) => (k === i ? { ...r, ...p } : r)))
  return (
    <Dialog title="New node" onClose={onClose}>
      <form onSubmit={submit} className="space-y-4">
        <label className="block text-xs text-slate-400">Label<input autoFocus className="input mt-1.5 font-mono" placeholder="Person" value={label} onChange={(e) => setLabel(e.target.value)} /></label>
        <fieldset>
          <legend className="text-xs text-slate-400 mb-1.5">Properties</legend>
          {rows.map((r, i) => (
            <div key={i} className="flex gap-2 mb-2">
              <input className="input font-mono" aria-label="Property name" placeholder="name" value={r.k} onChange={(e) => set(i, { k: e.target.value })} />
              <input className="input font-mono" aria-label="Property value" placeholder="value" value={r.v} onChange={(e) => set(i, { v: e.target.value })} />
            </div>
          ))}
          <button type="button" className="btn-ghost h-7 px-2" onClick={() => setRows([...rows, { k: '', v: '' }])}><Plus className="w-3.5 h-3.5" /> Add property</button>
        </fieldset>
        {error && <ErrorBox error={error} />}
        <div className="flex justify-end gap-2"><button type="button" className="btn-secondary" onClick={onClose}>Cancel</button><button className="btn-accent">Create</button></div>
      </form>
    </Dialog>
  )
}
