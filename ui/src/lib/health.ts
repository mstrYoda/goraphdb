import type { HistoryResponse, MetricsSnapshot, NodeStatus } from '../types'
import { bytes, duration, ms, percent } from './format.ts'

export type Level = 'critical' | 'warning' | 'info'
export interface Finding {
  id: string
  level: Level
  title: string
  detail: string
  to?: string
  action?: string
}

const last = (h: HistoryResponse | null, name: string, n: number): number[] => (h?.series[name] ?? []).slice(-n).filter((v) => v >= 0)
const avg = (v: number[]) => (v.length ? v.reduce((a, b) => a + b, 0) / v.length : 0)

/** Things an operator should look at, worst first. Uses the last five minutes of history. */
export function findings(m: MetricsSnapshot | null, h: HistoryResponse | null, st: NodeStatus | null, authOn: boolean | null, host: string): Finding[] {
  const out: Finding[] = []
  const N = 60
  if (st?.mode === 'cluster' && !st.leader_id)
    out.push({ id: 'leader', level: 'critical', title: 'The cluster has no leader', detail: 'Writes fail until a majority of the nodes can elect one.', to: '/cluster', action: 'View cluster' })
  const raft = m?.raft
  if (raft && raft.has_leader && !raft.is_leader && raft.last_contact_seconds > 5)
    out.push({ id: 'contact', level: 'warning', title: 'This node has lost the leader', detail: `Last heard from ${Math.round(raft.last_contact_seconds)} s ago. Reads here can be old.`, to: '/cluster', action: 'View cluster' })
  if (raft && raft.apply_lag > 10_000)
    out.push({ id: 'lag', level: 'warning', title: 'This node is behind', detail: `${Math.round(raft.apply_lag)} committed entries are not applied yet.`, to: '/cluster', action: 'View cluster' })
  const b = m?.backup
  if (b?.failing) out.push({ id: 'backup', level: 'warning', title: 'The last backup failed', detail: b.last_at_ms ? `The newest good one is ${duration((Date.now() - b.last_at_ms) / 1000)} old.` : 'There is no good one yet.', to: '/settings', action: 'Backups' })
  else if (b && b.every_ms > 0 && Date.now() - b.last_at_ms > 2 * b.every_ms && (m?.process?.uptime_seconds ?? 0) > 600)
    out.push({ id: 'backup', level: 'warning', title: 'The last backup is too old', detail: `One is due every ${duration(b.every_ms / 1000)}.`, to: '/settings', action: 'Backups' })
  if (authOn === false && !/^(localhost|127\.|\[?::1)/.test(host))
    out.push({ id: 'auth', level: 'critical', title: 'Anyone who reaches this server has full access', detail: 'It runs without tokens. Start it with -auth-file and -tls-cert.', to: '/settings', action: 'Security' })

  const ops = avg(last(h, 'reads', N)) + avg(last(h, 'writes', N))
  const errors = avg(last(h, 'errors', N))
  if (errors > 0.05 && errors > ops * 0.02)
    out.push({ id: 'errors', level: 'warning', title: `${percent(errors / Math.max(ops, errors))} of statements fail`, detail: 'Average of the last five minutes.', to: '/queries', action: 'Find them' })
  if (avg(last(h, 'slow', N)) > 0.02)
    out.push({ id: 'slow', level: 'info', title: 'Some queries are slow', detail: 'They went over the slow-query threshold in the last five minutes.', to: '/queries?tab=slow', action: 'Slow queries' })
  if (m?.waiting_reads)
    out.push({ id: 'busy', level: 'warning', title: `${m.waiting_reads} ${m.waiting_reads === 1 ? 'read waits' : 'reads wait'} for others to finish`, detail: `At most ${m.max_reads} run at once (-max-reads). See which ones take the time.`, to: '/queries', action: 'Queries' })
  const sync = last(h, 'sync_p99', N).filter((v) => v > 0)
  if (sync.length >= 5 && avg(sync) > 100)
    out.push({ id: 'sync', level: 'warning', title: 'The disk is slow', detail: `p99 of a sync is ${ms(avg(sync))}. Every write waits for one.`, to: '/monitoring', action: 'Metrics' })
  if (m) {
    const hits = m.node_cache_hits_total ?? 0
    const misses = m.node_cache_misses_total ?? 0
    const used = (m.node_cache_bytes_used ?? 0) / Math.max(m.node_cache_budget_bytes ?? 0, 1)
    if (hits + misses > 50_000 && hits / (hits + misses) < 0.7 && used > 0.9)
      out.push({ id: 'cache', level: 'info', title: `Node cache hit rate is ${percent(hits / (hits + misses))}`, detail: 'The cache is full. A larger one would save disk reads.', to: '/monitoring', action: 'Metrics' })
    const s = m.storage
    if (s && s.free_bytes > 64 << 20 && s.free_bytes > s.file_bytes * 0.4)
      out.push({ id: 'free', level: 'info', title: `${bytes(s.free_bytes)} of the database file is unused`, detail: 'Later writes reuse it. Compacting gives it back to the disk.', to: '/settings', action: 'Compact' })
  }
  const rank = { critical: 0, warning: 1, info: 2 }
  return out.sort((a, b) => rank[a.level] - rank[b.level])
}
