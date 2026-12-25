import type {
  ClusterNodes,
  CypherResponse,
  GNode,
  GraphStats,
  HistoryResponse,
  MetricsSnapshot,
  NeighborhoodResponse,
  NodeCursorPage,
  NodeStatus,
  Props,
  QueryStat,
  RunningQuery,
  Schema,
  Settings,
  SlowQuery,
  WhoAmI,
} from '../types'

// The token lives in this browser tab only and is gone when the tab closes.
const KEY = 'goraphdb.token'
let token = sessionStorage.getItem(KEY) ?? ''
let onRefused = () => {}

export const session = {
  hasToken: () => token !== '',
  set(t: string) {
    token = t
    if (t) sessionStorage.setItem(KEY, t)
    else sessionStorage.removeItem(KEY)
  },
  /** Called when the server no longer accepts the token. */
  onRefused(f: () => void) {
    onRefused = f
  },
}

export class ApiError extends Error {
  constructor(
    message: string,
    readonly status: number,
  ) {
    super(message)
  }
}

async function call<T>(method: string, path: string, body?: unknown, signal?: AbortSignal): Promise<T> {
  const headers: Record<string, string> = {}
  if (body !== undefined) headers['Content-Type'] = 'application/json'
  const sent = token
  if (sent) headers.Authorization = `Bearer ${sent}`
  let res: Response
  try {
    res = await fetch('/api' + path, { method, headers, signal, body: body === undefined ? undefined : JSON.stringify(body) })
  } catch (e) {
    if (signal?.aborted) throw new ApiError('Stopped', 0)
    throw new ApiError('The server cannot be reached', 0)
  }
  if (!res.ok) {
    const b = await res.json().catch(() => ({}))
    if (res.status === 401 && path !== '/whoami' && sent === token) onRefused()
    throw new ApiError(b.error || `HTTP ${res.status}`, res.status)
  }
  return res.json()
}

const enc = encodeURIComponent
/** ?node=ID asks another member of the cluster through the connected one. */
const at = (path: string, node?: string) => (node ? `${path}${path.includes('?') ? '&' : '?'}node=${enc(node)}` : path)

export const api = {
  whoami: () => call<WhoAmI>('GET', '/whoami'),
  stats: () => call<GraphStats>('GET', '/stats'),
  cypher: (query: string, params?: Record<string, unknown>, signal?: AbortSignal) =>
    call<CypherResponse>('POST', '/cypher?graph=true', { query, params }, signal),

  schema: (fresh = false) => call<Schema>('GET', '/schema' + (fresh ? '?fresh=1' : '')),
  createIndex: (property: string) => call('POST', '/indexes', { property }),
  dropIndex: (name: string) => call('DELETE', `/indexes/${enc(name)}`),
  rebuildIndex: (name: string) => call('POST', `/indexes/${enc(name)}/reindex`),
  createConstraint: (label: string, property: string) => call('POST', '/constraints', { label, property }),
  dropConstraint: (label: string, property: string) => call('DELETE', '/constraints', { label, property }),

  nodes: (cursor: number, limit: number, label?: string) =>
    call<NodeCursorPage>('GET', `/nodes/cursor?cursor=${cursor}&limit=${limit}${label ? `&label=${enc(label)}` : ''}`),
  node: (id: number) => call<GNode>('GET', `/nodes/${id}`),
  neighborhood: (id: number, limit = 100) => call<NeighborhoodResponse>('GET', `/nodes/${id}/neighborhood?limit=${limit}`),
  updateNode: (id: number, props: Props) => call('PUT', `/nodes/${id}`, { props }),
  deleteNode: (id: number) => call('DELETE', `/nodes/${id}`),
  createEdge: (from: number, to: number, label: string) => call<{ id: number }>('POST', '/edges', { from, to, label }),

  metrics: (node?: string) => call<MetricsSnapshot>('GET', at('/metrics', node)),
  history: (range: 'hour' | 'day', since: number, node?: string) =>
    call<HistoryResponse>('GET', at(`/metrics/history?range=${range}&since=${since}`, node)),
  queryStats: (node?: string) => call<{ queries: QueryStat[]; total: number; since: string }>('GET', at('/queries/stats', node)),
  resetQueryStats: (node?: string) => call('DELETE', at('/queries/stats', node)),
  running: (node?: string) => call<{ queries: RunningQuery[] }>('GET', at('/queries/running', node)),
  stopQuery: (id: number, node?: string) => call('DELETE', at(`/queries/running/${id}`, node)),
  slowQueries: (node?: string) => call<{ queries: SlowQuery[] }>('GET', at('/slow-queries?limit=100', node)),
  settings: (node?: string) => call<Settings>('GET', at('/settings', node)),
  changeSettings: (s: Partial<Settings>, node?: string) => call<Settings>('PUT', at('/settings', node), s),
  compact: (node?: string) => call<{ reclaimed_bytes: number; elapsed_ms: number }>('POST', at('/compact', node)),

  status: () => call<NodeStatus>('GET', '/cluster'),
  clusterNodes: () => call<ClusterNodes>('GET', '/cluster/nodes'),
  join: (node_id: string, raft_addr: string, http_addr: string) => call('POST', '/cluster/join', { node_id, raft_addr, http_addr }),
  leave: (id: string) => call('DELETE', `/cluster/members/${enc(id)}`),
  snapshot: () => call('POST', '/cluster/snapshot'),
}
