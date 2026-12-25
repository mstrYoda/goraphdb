import { useState } from 'react'
import { Link } from 'react-router-dom'
import { AlertTriangle, ArrowRight, CheckCircle2, CircleAlert, Info, ShieldCheck } from 'lucide-react'
import { api } from '../api/client'
import Chart, { fit, Sparkline } from '../components/Chart'
import { Fallback, PageHeader, Section } from '../components/ui'
import { bytes, compact, count, duration, ms, percent } from '../lib/format'
import { findings } from '../lib/health'
import { useHistory, usePoll } from '../lib/hooks'
import { NodePicker, useSession } from '../session'

const LEVEL = {
  critical: { icon: CircleAlert, cls: 'text-red-400', name: 'Critical' },
  warning: { icon: AlertTriangle, cls: 'text-amber-300', name: 'Warning' },
  info: { icon: Info, cls: 'text-blue-300', name: 'Note' },
}

export function Tile({ label, value, sub, trend }: { label: string; value: string; sub?: string; trend?: number[] }) {
  return (
    <div className="card p-4 min-w-0">
      <p className="text-xs text-slate-400">{label}</p>
      <p className="mt-1.5 text-2xl leading-none font-semibold tracking-tight text-white truncate">{value}</p>
      <p className="mt-1.5 text-[11px] text-slate-500 truncate">{sub ?? '\u00a0'}</p>
      {trend && <div className="mt-2"><Sparkline values={trend} /></div>}
    </div>
  )
}

export default function Overview() {
  const { node, status, who, can } = useSession()
  const m = usePoll(() => api.metrics(node), 5000, [node])
  const h = useHistory('hour', node)
  const top = usePoll(async () => (can('admin') ? (await api.queryStats(node)).queries.slice(0, 6) : []), 10_000, [node])
  const [now] = useState(() => window.location.hostname)

  if (!m.data) return <><PageHeader title="Overview" /><Fallback error={m.error} loading={m.loading} what="this server" /></>
  const d = m.data
  const s = (n: string) => h.data?.series[n] ?? []
  const last = (n: string) => s(n)[s(n).length - 1]
  const list = findings(d, h.data, status, who.auth, now)
  const worst = list[0]?.level
  const t = h.data?.t ?? []
  const { from, to } = fit(t, 15 * 60_000)
  const hits = d.node_cache_hits_total ?? 0
  const looked = hits + (d.node_cache_misses_total ?? 0)
  const total = (top.data ?? []).reduce((a, q) => a + q.total_ms, 0)

  return (
    <div className="max-w-7xl mx-auto">
      <PageHeader title="Overview" sub={<>{d.node_id ?? 'Standalone server'} · up {duration(d.process.uptime_seconds)} · version {d.process.version}</>}>
        <NodePicker />
      </PageHeader>

      <section className="card mb-4" aria-label="Health">
        <div className="flex items-center gap-3 px-4 h-14">
          {worst === 'critical' ? <CircleAlert className="w-5 h-5 text-red-400" /> : worst === 'warning' ? <AlertTriangle className="w-5 h-5 text-amber-300" /> : <CheckCircle2 className="w-5 h-5 text-emerald-400" />}
          <h2 className="text-sm font-medium text-white">
            {worst === 'critical' ? 'Needs attention now' : worst === 'warning' ? 'Needs a look' : 'Healthy'}
          </h2>
          <span className="ml-auto flex items-center gap-1.5 text-xs text-slate-500">
            {who.auth && <><ShieldCheck className="w-3.5 h-3.5" /> Tokens on</>}
          </span>
        </div>
        {list.length > 0 && (
          <ul className="border-t border-slate-800 divide-y divide-slate-800/70">
            {list.map((f) => {
              const L = LEVEL[f.level]
              return (
                <li key={f.id} className="flex items-start gap-3 px-4 py-3">
                  <L.icon className={`w-4 h-4 mt-0.5 flex-shrink-0 ${L.cls}`} aria-label={L.name} />
                  <div className="min-w-0">
                    <p className="text-[13px] font-medium text-slate-100">{f.title}</p>
                    <p className="text-xs text-slate-400 mt-0.5">{f.detail}</p>
                  </div>
                  {f.to && <Link to={f.to} className="btn-secondary h-7 ml-auto flex-shrink-0 text-xs">{f.action}</Link>}
                </li>
              )
            })}
          </ul>
        )}
      </section>

      <div className="grid grid-cols-2 lg:grid-cols-4 gap-3 sm:gap-4 mb-4">
        <Tile label="Reads per second" value={compact(last('reads'))} sub={`p99 ${ms(last('read_p99'))}`} trend={s('reads')} />
        <Tile label="Writes per second" value={compact(last('writes'))} sub={`p99 ${ms(last('write_p99'))}`} trend={s('writes')} />
        <Tile label="CPU cores in use" value={compact(last('cpu'))} sub={`of ${d.process.cpus}`} trend={s('cpu')} />
        <Tile label="Memory held by Go" value={bytes(d.process.go_bytes)} sub={`${bytes(d.process.heap_bytes)} in use`} trend={s('go_memory')} />
        <Tile label="Nodes" value={compact(d.node_count)} sub={count(d.node_count)} />
        <Tile label="Relationships" value={compact(d.edge_count)} sub={count(d.edge_count)} />
        <Tile label="On disk" value={bytes(d.storage.file_bytes + d.storage.log_bytes)} sub={`${bytes(d.storage.free_bytes)} free inside`} />
        <Tile label="Node cache hits" value={looked ? percent(hits / looked) : '—'} sub={`${bytes(d.node_cache_bytes_used)} of ${bytes(d.node_cache_budget_bytes)}`} />
      </div>

      <div className="grid lg:grid-cols-2 gap-4">
        <Chart title="Throughput" note="Statements per second, last 15 minutes" t={t} interval={5000} from={from} to={to} format={compact} lines={[{ name: 'reads', values: s('reads') }, { name: 'writes', values: s('writes') }]} />
        <Chart title="Latency, p99" note="Inside the engine, last 15 minutes" t={t} interval={5000} from={from} to={to} format={ms} lines={[{ name: 'reads', values: s('read_p99') }, { name: 'writes', values: s('write_p99') }]} />
      </div>

      {can('admin') && (
        <Section className="mt-4" title="Where the time goes" right={<Link to="/queries" className="text-xs text-slate-400 hover:text-white inline-flex items-center gap-1">All queries <ArrowRight className="w-3 h-3" /></Link>}>
          <Fallback error={top.error} loading={top.loading} what="query statistics" />
          {top.data?.length === 0 && <p className="p-4 text-sm text-slate-500">No queries yet.</p>}
          <ul className="divide-y divide-slate-800/60">
            {top.data?.map((q) => (
              <li key={q.query + q.kind} className="relative px-4 py-2.5">
                <div className="absolute inset-y-1 left-1 rounded bg-blue-600/15" style={{ width: `calc(${(q.total_ms / total) * 100}% - 8px)` }} aria-hidden />
                <div className="relative flex items-center gap-4 text-xs">
                  <code className="min-w-0 flex-1 truncate text-slate-200">{q.query}</code>
                  <span className="text-slate-400 tabular-nums whitespace-nowrap">{compact(q.calls)} × {ms(q.mean_ms)}</span>
                </div>
              </li>
            ))}
          </ul>
        </Section>
      )}
    </div>
  )
}
