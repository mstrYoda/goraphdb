// API types: the JSON of the Go server.

export type Props = Record<string, any>
export type Role = 'read' | 'write' | 'admin'

export interface WhoAmI {
  auth: boolean
  name?: string
  role: Role
}

export interface GraphStats {
  node_count: number
  edge_count: number
  shard_count: number
  disk_size_bytes: number
}

export interface GraphVizNode {
  id: number
  props: Props
  label: string
  labels?: string[]
}

export interface GraphVizEdge {
  id: number
  from: number
  to: number
  label: string
}

export interface PlanNode {
  operator: string
  details?: string
  est_rows: number
  rows: number
  elapsed_ms: number
  children?: PlanNode[]
}

export interface CypherResponse {
  columns: string[]
  rows: Record<string, any>[]
  graph?: { nodes: GraphVizNode[]; edges: GraphVizEdge[] }
  rowCount: number
  execTimeMs: number
  plan?: { profile: boolean; root: PlanNode }
}

export interface NeighborhoodResponse {
  center: GraphVizNode
  neighbors: GraphVizNode[]
  edges: GraphVizEdge[]
  total_edges: number
}

export interface GNode {
  id: number
  labels?: string[]
  props?: Props
}

export interface NodeCursorPage {
  nodes: GNode[]
  next_cursor: number
  has_more: boolean
}

export interface Constraint {
  label: string
  property: string
}

export interface Schema {
  labels: {
    name: string
    count: number
    at_least?: boolean
    sampled: number
    properties: { name: string; types: string[]; seen: number }[]
  }[]
  relationships: {
    type: string
    count: number
    at_least?: boolean
    connections: { from: string; to: string; seen: number }[]
  }[]
  vectors: { property: string; dimensions: number; count: number; at_least?: boolean }[]
  indexes: string[]
  composite_indexes: string[][]
  constraints: Constraint[]
  nodes: number
  edges: number
}

export interface Latency {
  count: number
  mean_ms: number
  p50_ms: number
  p95_ms: number
  p99_ms: number
}

export interface MetricsSnapshot {
  node_id?: string
  queries_total: number
  reads_total: number
  writes_total: number
  slow_queries_total: number
  query_errors_total: number
  parse_errors_total: number
  node_count?: number
  edge_count?: number
  node_cache_bytes_used?: number
  node_cache_budget_bytes?: number
  node_cache_hits_total?: number
  node_cache_misses_total?: number
  query_cache_entries?: number
  query_cache_capacity?: number
  auth_refused_total: number
  running_queries: number
  waiting_reads?: number
  /** 0 = no limit */
  max_reads?: number
  reads_refused_total?: number
  http_in_flight: number
  latency: Record<string, Latency>
  storage: { file_bytes: number; log_bytes: number; free_bytes: number; open_reads: number }
  process: {
    cpu_seconds: number
    cpus: number
    heap_bytes: number
    go_bytes: number
    resident_bytes: number
    goroutines: number
    uptime_seconds: number
    version: string
    go_version: string
  }
  raft?: Record<string, number>
  /** Only with a backup directory. last_at_ms 0 = never. */
  backup?: { every_ms: number; last_at_ms: number; failing: boolean }
}

export interface Backups {
  enabled: boolean
  dir?: string
  every_ms?: number
  keep?: number
  running: boolean
  last_at?: string
  last_took_ms?: number
  last_error?: string
  files: { name: string; bytes: number; created_at: string }[]
}

export interface HistoryResponse {
  interval_ms: number
  t: number[]
  series: Record<string, number[]>
}

export interface QueryStat {
  query: string
  kind: 'read' | 'write'
  calls: number
  errors: number
  rows: number
  total_ms: number
  mean_ms: number
  p50_ms: number
  p95_ms: number
  p99_ms: number
  max_ms: number
  last_seen: string
}

export interface RunningQuery {
  id: number
  query: string
  user?: string
  remote: string
  started: string
  elapsed_ms: number
  waiting?: boolean
}

export interface SlowQuery {
  query: string
  duration_ms: number
  rows: number
  timestamp: string
  kind?: string
  user?: string
  trace_id?: string
  error?: string
}

export interface Settings {
  slow_query_ms: number
  log_level?: string
}

export interface NodeStatus {
  mode: string
  node_id?: string
  role: string
  leader_id?: string
  http_addr?: string
  replication?: string
}

export interface ClusterNode {
  node_id: string
  role: string
  status: string
  readable: boolean
  writable: boolean
  http_addr: string
  raft_addr?: string
  stats?: GraphStats
  replication?: Record<string, any>
  metrics?: MetricsSnapshot
  reachable: boolean
  error?: string
}

export interface ClusterNodes {
  mode: string
  self: string
  leader_id: string
  nodes: ClusterNode[]
}
