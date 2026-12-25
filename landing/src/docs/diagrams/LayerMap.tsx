import { useState } from 'react'
import { Braces, ChevronDown, Database, Globe, LayoutDashboard, Network, Package, Split } from 'lucide-react'
import { highlight, type Lang } from '../../components/highlight'
import { DiagramFrame, usePlayer } from './player'

type LayerId = 'ui' | 'http' | 'raft' | 'api' | 'cypher' | 'shard' | 'storage'

const layers: { id: LayerId; icon: typeof Globe; name: string; sub: string; parts: string[] }[] = [
  { id: 'ui', icon: LayoutDashboard, name: 'Management UI', sub: 'editor, explorer, metrics, cluster', parts: ['Overview', 'Editor', 'Explorer', 'Schema', 'Queries', 'Metrics', 'Cluster', 'Settings', 'React + TypeScript', 'cytoscape.js'] },
  { id: 'http', icon: Globe, name: 'HTTP / JSON API', sub: '/api/cypher, /api/nodes, /metrics', parts: ['/api/cypher', '/api/nodes', '/api/edges', '/api/indexes', '/api/stats', '/api/health', '/api/cluster', '/metrics', 'Tokens and roles', 'HTTPS'] },
  { id: 'raft', icon: Network, name: 'Replication', sub: 'cluster mode only', parts: ['Raft log', 'State machine', 'Snapshots', 'Membership', 'Read consistency', 'Write forwarding', 'Leader tracking'] },
  { id: 'api', icon: Package, name: 'Public Go API', sub: 'nodes, edges, transactions, paths', parts: ['Node / edge CRUD', 'Labels', 'Begin / Commit', 'BFS / DFS', 'Paths', 'Query builder', 'VectorSearch', 'VerifyIntegrity'] },
  { id: 'cypher', icon: Braces, name: 'Cypher engine', sub: 'parser, planner, executor', parts: ['Lexer → parser → AST', 'Index-aware executor', 'Query cache', 'EXPLAIN / PROFILE', 'Parameters', 'LIMIT push-down', 'Top-K heap'] },
  { id: 'shard', icon: Split, name: 'Shard manager', sub: 'routing, worker pool, node cache', parts: ['Hash routing', 'Cross-shard edges', 'Worker pool', 'LRU node cache'] },
  { id: 'storage', icon: Database, name: 'Storage', sub: 'bbolt B+tree, one file per shard', parts: ['bbolt B+tree', 'Memory-mapped files', 'MVCC', 'MessagePack', 'CRC32 checksums'] },
]

const buckets = ['nodes', 'edges', 'adj_out', 'adj_in', 'idx_prop', 'idx_edge_type', 'node_labels', 'idx_node_label', 'idx_unique', 'vectors', 'meta']

type Step = { layer: LayerId; title: string; text: string; touches?: string[] }
const paths: { id: string; label: string; lang: Lang; code: string; steps: Step[] }[] = [
  {
    id: 'read',
    label: 'Read over HTTP',
    lang: 'cypher',
    code: 'MATCH (a:Person {name: "Ada"})-[:FOLLOWS]->(b) RETURN b.name',
    steps: [
      { layer: 'http', title: 'The request arrives', text: 'POST /api/cypher carries the query and its parameters. The console uses the same endpoint.' },
      { layer: 'raft', title: 'May this node answer?', text: 'In a cluster, reads go to the leader by default. Ask for read-your-writes or stale and any node can answer. A single server skips this layer.' },
      { layer: 'api', title: 'Into the engine', text: 'The server calls the same Go function an embedded program would call.' },
      { layer: 'cypher', title: 'Parse once, then plan', text: 'The parsed query comes from the cache if it ran before. The executor starts from an index on name if there is one, otherwise from the Person label.' },
      { layer: 'shard', title: 'Find the right file', text: 'The node ID decides the shard. Recently used nodes come straight from the in-memory cache.' },
      { layer: 'storage', title: 'Follow the edges', text: 'Reads take a snapshot and no lock. Ada comes from an index, the FOLLOWS edges from the adjacency list, the names from nodes.', touches: ['idx_prop', 'idx_node_label', 'adj_out', 'nodes'] },
    ],
  },
  {
    id: 'write',
    label: 'Write in a cluster',
    lang: 'cypher',
    code: 'MATCH (a:Person {name: "Ada"}), (b:Person {name: "Bob"}) CREATE (a)-[:FOLLOWS]->(b)',
    steps: [
      { layer: 'http', title: 'The request arrives', text: 'A follower forwards it to the leader, so clients can use any node.' },
      { layer: 'api', title: 'Into the engine', text: 'On the leader the server hands the query to the Go API.' },
      { layer: 'cypher', title: 'Match, then collect the changes', text: 'The engine finds Ada and Bob and buffers the new edge. Nothing is written yet.' },
      { layer: 'raft', title: 'One command, stored by a majority', text: 'All changes of the query become one Raft entry. Once a majority stored it, every node hands it to its state machine.' },
      { layer: 'storage', title: 'Apply in one transaction', text: 'The edge, both directions of the adjacency list, the type index and the Raft position are saved together, or not at all.', touches: ['edges', 'adj_out', 'adj_in', 'idx_edge_type', 'meta'] },
    ],
  },
  {
    id: 'embedded',
    label: 'Embedded',
    lang: 'go',
    code: 'db.AddNodeWithLabels([]string{"Person"}, graphdb.Props{"name": "Ada"})',
    steps: [
      { layer: 'api', title: 'A plain function call', text: 'No server, no network and no Cypher: your program calls the library directly.' },
      { layer: 'shard', title: 'Pick an ID and a file', text: 'The node gets the next ID, and the ID decides the shard. With the default of one shard there is a single file.' },
      { layer: 'storage', title: 'Save the node and its indexes', text: 'The node, its label and the index entries go into one bbolt transaction.', touches: ['nodes', 'node_labels', 'idx_node_label', 'idx_prop', 'meta'] },
    ],
  },
]

export default function LayerMap() {
  const [active, setActive] = useState(paths[0].id)
  const [open, setOpen] = useState<LayerId | null>(null)
  const path = paths.find((p) => p.id === active)!
  const player = usePlayer(path.steps.length, 4600)
  const step = path.steps[Math.min(player.step, path.steps.length - 1)]

  return (
    <DiagramFrame
      label="The layers of GoraphDB and how a request passes through them"
      scenarios={paths}
      active={active}
      onScenario={(id) => {
        setActive(id)
        player.restart()
      }}
      player={player}
      steps={path.steps}
    >
      <div className="p-3 sm:p-5">
        <div className="grid">
          {paths.map((p) => (
            <pre
              key={p.id}
              aria-hidden={p.id !== active}
              className={`[grid-area:1/1] !p-0 !text-[12px] sm:!text-[12.5px] !whitespace-pre-wrap [overflow-wrap:anywhere] ${p.id === active ? '' : 'invisible'}`}
            >
              {highlight(p.code, p.lang)}
            </pre>
          ))}
        </div>

        <div className="mt-4 space-y-1.5">
          {layers.map(({ id, icon: Icon, name, sub, parts }) => {
            const at = path.steps.findIndex((s) => s.layer === id)
            const on = step.layer === id
            const skipped = at < 0
            const expanded = open === id
            return (
              <div
                key={id}
                className={`rounded-xl border transition-all duration-300 ${
                  on
                    ? 'border-brand-400/50 bg-brand-400/[0.08] shadow-[0_0_28px_-8px_rgba(45,212,240,0.5)]'
                    : skipped
                      ? 'border-white/[0.05] bg-transparent'
                      : 'border-white/[0.08] bg-white/[0.02]'
                }`}
              >
                <button
                  type="button"
                  aria-expanded={expanded}
                  onClick={() => setOpen(expanded ? null : id)}
                  className="flex w-full items-center gap-3 px-3 sm:px-4 h-12 text-left rounded-xl"
                >
                  <span
                    className={`grid place-items-center w-6 h-6 flex-shrink-0 rounded-full font-mono text-[11px] transition-colors duration-300 ${
                      on ? 'bg-brand-400 text-ink-950' : skipped ? 'text-ink-600' : 'bg-white/[0.07] text-ink-300'
                    }`}
                  >
                    {skipped ? '–' : at + 1}
                  </span>
                  <Icon className={`w-4 h-4 flex-shrink-0 ${on ? 'text-brand-300' : 'text-ink-500'}`} strokeWidth={1.75} />
                  <span className={`text-[13.5px] font-medium whitespace-nowrap ${on ? 'text-white' : skipped ? 'text-ink-500' : 'text-ink-200'}`}>{name}</span>
                  <span className="hidden sm:block min-w-0 truncate text-[12.5px] text-ink-500">{skipped ? 'not used here' : sub}</span>
                  <ChevronDown className={`ml-auto w-4 h-4 flex-shrink-0 text-ink-500 transition-transform ${expanded ? 'rotate-180' : ''}`} />
                </button>
                {expanded && (
                  <div className="flex flex-wrap gap-1.5 px-3 sm:px-4 pb-3.5">
                    {parts.map((p) => (
                      <span key={p} className="rounded-md border border-white/[0.07] bg-ink-950/60 px-2 py-1 text-[12px] text-ink-300">{p}</span>
                    ))}
                  </div>
                )}
                {id === 'storage' && (
                  <div className="flex flex-wrap gap-1.5 border-t border-white/[0.06] px-3 sm:px-4 py-3" aria-label="Buckets in the database file">
                    {buckets.map((b) => {
                      const hit = step.touches?.includes(b)
                      return (
                        <span
                          key={b}
                          className={`rounded-md border px-2 py-0.5 font-mono text-[11.5px] transition-colors duration-300 ${
                            hit ? 'border-emerald-400/50 bg-emerald-400/15 text-emerald-200' : 'border-white/[0.07] text-ink-500'
                          }`}
                        >
                          {b}
                        </span>
                      )
                    })}
                  </div>
                )}
              </div>
            )
          })}
        </div>
        <p className="mt-3 text-[12px] text-ink-500">Select a layer to see its parts.</p>
      </div>
    </DiagramFrame>
  )
}
