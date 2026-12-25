import { useState } from 'react'
import { useNavigate } from 'react-router-dom'
import { Camera, Crown, Gauge, Plus, Server, UserMinus, WifiOff } from 'lucide-react'
import { api } from '../api/client'
import { Dialog, ErrorBox, Fallback, PageHeader, useAction, useFeedback } from '../components/ui'
import { bytes, compact, count, duration, ms } from '../lib/format'
import { usePoll } from '../lib/hooks'
import { useSession } from '../session'
import type { ClusterNode, ClusterNodes } from '../types'

export default function ClusterPage() {
  const { can, status } = useSession()
  const { run, busy } = useAction()
  const p = usePoll(api.clusterNodes, 3000)
  const [adding, setAdding] = useState(false)
  if (!p.data) return <><PageHeader title="Cluster" /><div className="card"><Fallback error={p.error} loading={p.loading} what="the cluster" /></div></>
  const d = p.data
  const single = d.mode === 'standalone'
  const raft = status?.replication === 'raft'
  const up = d.nodes.filter((n) => n.reachable).length
  const need = Math.floor(d.nodes.length / 2) + 1
  const spare = up - need

  return (
    <div className="max-w-7xl mx-auto">
      <PageHeader title="Cluster" sub={single ? 'One server, no replication.' : `${d.nodes.length} nodes, connected to ${d.self}`}>
        {raft && can('admin') && <>
          <button className="btn-secondary" disabled={busy} onClick={() => run(api.snapshot, `Snapshot taken on ${d.self}`)}><Camera className="w-3.5 h-3.5" /> Snapshot</button>
          <button className="btn-accent" onClick={() => setAdding(true)}><Plus className="w-3.5 h-3.5" /> Add node</button>
        </>}
      </PageHeader>
      {p.error && <div className="mb-4"><ErrorBox title="Not up to date" error={p.error.message} /></div>}

      {!single && (
        <section className="card p-4 mb-4 grid md:grid-cols-[1fr_300px] gap-6 items-center">
          <Topology d={d} />
          <div className="text-[13px]">
            <p className={`text-base font-medium ${spare < 0 || !d.leader_id ? 'text-red-300' : 'text-white'}`}>
              {!d.leader_id ? 'No leader: writes fail' : spare < 0 ? 'Too few nodes: writes fail' : spare === 0 ? 'Writes work, but no more nodes may fail' : `${spare} more ${spare === 1 ? 'node' : 'nodes'} may fail`}
            </p>
            <p className="mt-1.5 text-slate-400 leading-relaxed">{up} of {d.nodes.length} nodes answer. A write needs {need}.</p>
          </div>
        </section>
      )}

      <div className="grid md:grid-cols-2 xl:grid-cols-3 gap-4">
        {d.nodes.map((n) => <NodeCard key={n.node_id} n={n} d={d} removable={raft && can('admin') && d.nodes.length > 1} refresh={p.refresh} />)}
      </div>

      {single && (
        <p className="mt-4 text-xs text-slate-500">To replicate the data, start three servers with <code className="text-slate-300">-node-id</code>, <code className="text-slate-300">-raft-addr</code> and <code className="text-slate-300">-peers</code>.</p>
      )}
      {adding && (
        <Dialog title="Add a node" onClose={() => setAdding(false)}>
          <form className="space-y-4" onSubmit={async (e) => {
            e.preventDefault()
            const f = new FormData(e.currentTarget)
            const v = (k: string) => String(f.get(k)).trim()
            if (await run(() => api.join(v('id'), v('raft'), v('http')), `${v('id')} was added`)) { setAdding(false); p.refresh() }
          }}>
            <p className="text-xs leading-relaxed text-slate-400">Start the new server first, with the same security settings as the others. It then receives all data from the leader.</p>
            <label className="block text-xs text-slate-400">Node id<input name="id" autoFocus required className="input mt-1.5 font-mono" placeholder="node4" /></label>
            <label className="block text-xs text-slate-400">Raft address<input name="raft" required className="input mt-1.5 font-mono" placeholder="10.0.0.4:7000" /></label>
            <label className="block text-xs text-slate-400">HTTP address<input name="http" required className="input mt-1.5 font-mono" placeholder="10.0.0.4:7474" /></label>
            <div className="flex justify-end gap-2"><button type="button" className="btn-secondary" onClick={() => setAdding(false)}>Cancel</button><button className="btn-accent" disabled={busy}>Add node</button></div>
          </form>
        </Dialog>
      )}
    </div>
  )
}

function Topology({ d }: { d: ClusterNodes }) {
  const W = 560
  const lead = d.nodes.find((n) => n.node_id === d.leader_id)
  const rest = d.nodes.filter((n) => n !== lead)
  const x = (i: number) => (W / (rest.length + 1)) * (i + 1)
  const cut = (s: string) => (s.length > 16 ? s.slice(0, 15) + '…' : s)
  const dot = (n: ClusterNode, cx: number, cy: number) => (
    <g key={n.node_id}>
      <circle cx={cx} cy={cy} r="20" fill="#0e1013" stroke={!n.reachable ? '#f87171' : n === lead ? '#fbbf24' : '#2dd4f0'} strokeWidth="1.5" strokeDasharray={n.reachable ? undefined : '4 4'} />
      {n.reachable ? (n === lead ? <Crown x={cx - 8} y={cy - 8} width={16} height={16} color="#fbbf24" /> : <Server x={cx - 7} y={cy - 7} width={14} height={14} color="#67e3f9" />) : <WifiOff x={cx - 7} y={cy - 7} width={14} height={14} color="#f87171" />}
    </g>
  )
  return (
    <svg viewBox={`0 0 ${W} 176`} className="w-full max-h-48" role="img" aria-label={`Leader ${d.leader_id || 'none'}, ${rest.length} other nodes`}>
      {lead && rest.map((n, i) => (
        <g key={n.node_id}>
          <line x1={W / 2} y1={56} x2={x(i)} y2={112} stroke={n.reachable ? '#363a43' : '#5b2a2e'} strokeWidth="1.5" />
          {n.reachable && lead.reachable && <line x1={W / 2} y1={56} x2={x(i)} y2={112} stroke="#2dd4f0" strokeWidth="1.5" strokeDasharray="4 14" className="cluster-flow" />}
        </g>
      ))}
      {lead && <>{dot(lead, W / 2, 34)}<text x={W / 2 + 30} y={38} fontSize="12" fill="#eceef2" className="font-mono">{cut(lead.node_id)}</text></>}
      {rest.map((n, i) => <g key={n.node_id}>{dot(n, x(i), 134)}<text x={x(i)} y={171} fontSize="12" fill="#eceef2" textAnchor="middle" className="font-mono">{cut(n.node_id)}</text></g>)}
    </svg>
  )
}

function NodeCard({ n, d, removable, refresh }: { n: ClusterNode; d: ClusterNodes; removable: boolean; refresh: () => void }) {
  const go = useNavigate()
  const { setNode } = useSession()
  const { confirm } = useFeedback()
  const { run, busy } = useAction()
  const leader = n.node_id === d.leader_id
  const m = n.metrics
  const r = m?.raft
  const state = !n.reachable ? ['bg-red-400', 'Unreachable'] : n.writable || n.readable ? ['bg-emerald-400', leader ? 'Leader' : n.role === 'standalone' ? 'Running' : 'Follower'] : ['bg-amber-300', 'Not serving']
  const facts: [string, string][] = [
    ['Nodes', compact(n.stats?.node_count)], ['Relationships', compact(n.stats?.edge_count)],
    ['On disk', bytes(m?.storage ? m.storage.file_bytes + m.storage.log_bytes : n.stats?.disk_size_bytes)], ['Uptime', duration(m?.process?.uptime_seconds)],
    ['Read p99', ms(m?.latency?.read?.p99_ms)], ['Write p99', ms(m?.latency?.write?.p99_ms)],
    ...(r ? ([['Term', count(r.term)], ['Left to apply', count(r.apply_lag)]] as [string, string][]) : []),
  ]
  const remove = async () => {
    if (await confirm({ title: `Remove ${n.node_id}?`, danger: true, action: 'Remove node', type: n.node_id, body: <>The node no longer receives data and no longer counts for the majority. Its files stay on its disk.{leader && ' It is the leader, so another node takes over first.'}</> }))
      if (await run(() => api.leave(n.node_id), `${n.node_id} was removed`)) refresh()
  }
  return (
    <section className={`card p-4 ${n.reachable ? '' : 'border-red-500/30'}`} aria-label={n.node_id}>
      <div className="flex items-center gap-2.5">
        <span className={`w-2 h-2 rounded-full ${state[0]}`} />
        <h2 className="font-mono text-sm text-white truncate">{n.node_id}</h2>
        {leader && <Crown className="w-3.5 h-3.5 text-amber-300" aria-hidden />}
        <span className="text-xs text-slate-400 ml-auto">{state[1]}{n.node_id === d.self && !(d.mode === 'standalone') && ' · connected'}</span>
      </div>
      {n.reachable ? (
        <dl className="mt-4 grid grid-cols-2 gap-x-4 gap-y-3">
          {facts.map(([k, v]) => <div key={k}><dt className="text-[11px] text-slate-500">{k}</dt><dd className="text-sm text-slate-100 tabular-nums">{v}</dd></div>)}
        </dl>
      ) : <p className="mt-3 text-xs text-red-300 break-words">{n.error || 'No answer'}</p>}
      {(n.http_addr || n.raft_addr) && <p className="mt-4 font-mono text-[11px] text-slate-500 break-all">{n.http_addr && `http ${n.http_addr.replace(/^http:\/\//, '')}`}{n.raft_addr && ` · raft ${n.raft_addr}`}</p>}
      <div className="mt-3 pt-3 border-t border-slate-800 flex gap-1 -mb-1 -ml-2">
        {n.reachable && <button className="btn-ghost h-8 px-2" onClick={() => { setNode(n.node_id === d.self ? undefined : n.node_id); go('/monitoring') }}><Gauge className="w-3.5 h-3.5" /> Metrics</button>}
        {removable && <button className="btn-ghost h-8 px-2 ml-auto hover:text-red-300" disabled={busy} onClick={remove}><UserMinus className="w-3.5 h-3.5" /> Remove</button>}
      </div>
    </section>
  )
}
