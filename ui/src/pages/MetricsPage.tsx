import { useState } from 'react'
import Chart, { fit, type Line } from '../components/Chart'
import { Fallback, PageHeader, Tabs } from '../components/ui'
import { bytes, compact, ms, percent } from '../lib/format'
import { useHistory } from '../lib/hooks'
import { NodePicker, useSession } from '../session'

const RANGES = { '15m': 15, '1h': 60, '24h': 1440 } as const
type Range = keyof typeof RANGES

type Def = [title: string, note: string, format: (v: number) => string, series: [key: string, name: string][], max?: number]
const GROUPS: [string, Def[]][] = [
  ['Queries', [
    ['Throughput', 'Statements per second', compact, [['reads', 'reads'], ['writes', 'writes']]],
    ['Read latency', 'Inside the engine', ms, [['read_p50', 'p50'], ['read_p95', 'p95'], ['read_p99', 'p99']]],
    ['Write latency', 'Includes the disk sync', ms, [['write_p50', 'p50'], ['write_p95', 'p95'], ['write_p99', 'p99']]],
    ['Failed and slow', 'Statements per second', compact, [['errors', 'failed'], ['slow', 'slow']]],
    ['HTTP requests', 'Per second, this console included', compact, [['requests', 'requests']]],
    ['Running queries', 'At the time of the sample', compact, [['running', 'running']]],
  ]],
  ['Storage', [
    ['Commits', 'Per second; writes can share one', compact, [['commits', 'commits']]],
    ['Commit and sync, p99', 'Every commit waits for a sync', ms, [['commit_p99', 'commit'], ['sync_p99', 'sync']]],
    ['Waiting for checkpoints', 'Milliseconds per second, all writers', ms, [['checkpoint_wait', 'wait']]],
    ['Cache hit rate', 'Gaps: nothing was looked up', percent, [['node_cache_hit', 'nodes'], ['plan_cache_hit', 'query plans']], 1],
    ['On disk', 'Database file and page log', bytes, [['disk', 'size']]],
    ['Nodes and relationships', 'In the graph', compact, [['nodes', 'nodes'], ['edges', 'relationships']]],
  ]],
  ['Process', [
    ['CPU', 'Cores in use', compact, [['cpu', 'cores']]],
    ['Memory', 'Go runtime, without the file cache', bytes, [['go_memory', 'held'], ['heap', 'in use']]],
    ['Garbage collection', 'Milliseconds stopped per second', ms, [['gc_pause', 'paused']]],
  ]],
]
const RAFT: [string, Def[]] = ['Replication', [['Entries left to apply', 'Committed, not yet visible on this node', compact, [['raft_lag', 'entries']]]]]

export default function MetricsPage() {
  const { node, status } = useSession()
  const [range, setRange] = useState<Range>('15m')
  const h = useHistory(range === '24h' ? 'day' : 'hour', node)
  const t = h.data?.t ?? []
  const { from, to } = fit(t, RANGES[range] * 60_000)
  const lines = (s: [string, string][]): Line[] => s.map(([k, name]) => ({ name, values: h.data?.series[k] ?? [] }))

  return (
    <div className="max-w-7xl mx-auto">
      <PageHeader title="Metrics" sub={<>Kept in memory by the server. For longer periods, Prometheus can scrape <code className="text-slate-300">/metrics</code>.</>}>
        <Tabs label="Time range" value={range} onChange={setRange} tabs={(Object.keys(RANGES) as Range[]).map((r) => ({ id: r, name: r }))} />
        <NodePicker />
      </PageHeader>
      {!h.data ? (
        <Fallback error={h.error} loading={h.loading} what="the history" />
      ) : (
        [...GROUPS, ...(status?.mode === 'cluster' ? [RAFT] : [])].map(([name, defs]) => (
          <section key={name} className="mb-7">
            <h2 className="eyebrow mb-2.5">{name}</h2>
            <div className="grid md:grid-cols-2 xl:grid-cols-3 gap-4">
              {defs.map(([title, note, format, series, max]) => (
                <Chart key={title} title={title} note={note} t={t} interval={h.data!.interval_ms} from={from} to={to} format={format} lines={lines(series)} max={max} />
              ))}
            </div>
          </section>
        ))
      )}
    </div>
  )
}
