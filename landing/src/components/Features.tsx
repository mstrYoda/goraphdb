import type { ReactNode } from 'react'
import { Braces, Package, Network, ListTree, ShieldCheck, Activity, Layers, Waves } from 'lucide-react'
import Reveal from './Reveal'
import { highlight } from './highlight'

function Card({
  icon: Icon,
  title,
  body,
  children,
  className = '',
  delay = 0,
}: {
  icon: typeof Braces
  title: string
  body: string
  children?: ReactNode
  className?: string
  delay?: number
}) {
  return (
    <Reveal delay={delay} className={`group panel overflow-hidden p-6 sm:p-7 flex flex-col transition-colors hover:border-white/15 ${className}`}>
      <div className="flex items-center gap-2.5">
        <span className="grid place-items-center w-8 h-8 rounded-lg border border-white/10 bg-white/[0.03]">
          <Icon className="w-4 h-4 text-brand-300" strokeWidth={1.75} />
        </span>
        <h3 className="text-[15px] font-medium text-white">{title}</h3>
      </div>
      <p className="mt-3 text-[14.5px] leading-relaxed text-ink-400 max-w-md">{body}</p>
      {children && <div className="mt-6 flex-1 flex flex-col justify-end">{children}</div>}
    </Reveal>
  )
}

const cypher = `EXPLAIN MATCH (n:Person) WHERE n.age > 25 RETURN n`
const plan = `└── ProduceResults (n)
    └── Filter (WHERE clause)
        └── NodeByLabelScan (n:Person)`

const embed = `db, _ := graphdb.Open("./my.db",
    graphdb.DefaultOptions())
defer db.Close()

alice, _ := db.AddNode(
    graphdb.Props{"name": "Alice"})`

const tx = `tx, _ := db.Begin()
a, _ := tx.AddNode(alice) // graphdb.Props
b, _ := tx.AddNode(bob)
tx.AddEdge(a, b, "follows", nil)
tx.Commit() // all or nothing`

function Spark() {
  const pts = [14, 18, 12, 22, 19, 28, 24, 31, 27, 36, 30, 42, 38, 47, 41, 52]
  const max = 56
  const d = pts.map((v, i) => `${i ? 'L' : 'M'}${(i / (pts.length - 1)) * 300},${60 - (v / max) * 56}`).join(' ')
  return (
    <svg viewBox="0 0 300 60" className="w-full h-16" preserveAspectRatio="none" aria-hidden="true">
      <defs>
        <linearGradient id="sp" x1="0" y1="0" x2="0" y2="1">
          <stop offset="0" stopColor="#2dd4f0" stopOpacity=".3" />
          <stop offset="1" stopColor="#2dd4f0" stopOpacity="0" />
        </linearGradient>
      </defs>
      <path d={`${d} L300,60 L0,60 Z`} fill="url(#sp)" />
      <path d={d} fill="none" stroke="#2dd4f0" strokeWidth="1.5" vectorEffect="non-scaling-stroke" />
    </svg>
  )
}

function RaftViz() {
  return (
    <svg viewBox="0 0 300 150" className="w-full h-36" aria-hidden="true">
      <defs>
        <linearGradient id="rf" x1="0" x2="1">
          <stop offset="0" stopColor="#fbbf24" />
          <stop offset="1" stopColor="#2dd4f0" />
        </linearGradient>
      </defs>
      {[
        [150, 30, 60, 110],
        [150, 30, 240, 110],
      ].map(([x1, y1, x2, y2], i) => (
        <g key={i}>
          <path d={`M${x1},${y1} L${x2},${y2}`} stroke="#2a2e36" strokeWidth="1.25" />
          <path d={`M${x1},${y1} L${x2},${y2}`} stroke="url(#rf)" strokeWidth="1.5" strokeDasharray="3 12" className="animate-dash" />
          <circle r="3" fill="#fde68a">
            <animateMotion dur="1.8s" begin={`${i * 0.3}s`} repeatCount="indefinite" path={`M${x1},${y1} L${x2},${y2}`} />
          </circle>
        </g>
      ))}
      <g>
        <circle cx="150" cy="30" r="16" fill="#fbbf24" fillOpacity=".12" stroke="#fbbf24" strokeWidth="1.5" />
        <circle cx="150" cy="30" r="5" fill="#fbbf24" />
        <text x="196" y="34" fontSize="10" className="fill-amber-200 font-mono">leader</text>
      </g>
      {[60, 240].map((x) => (
        <g key={x}>
          <circle cx={x} cy="110" r="14" fill="#2dd4f0" fillOpacity=".1" stroke="#2dd4f0" strokeWidth="1.5" />
          <circle cx={x} cy="110" r="4" fill="#2dd4f0" />
          <text x={x} y="142" textAnchor="middle" fontSize="10" className="fill-ink-400 font-mono">follower</text>
        </g>
      ))}
    </svg>
  )
}

export default function Features() {
  return (
    <section id="features" className="relative py-28 sm:py-36">
      <div className="container-page">
        <Reveal className="max-w-2xl">
          <p className="eyebrow">Features</p>
          <h2 className="h2 mt-4">Everything a graph workload needs. Nothing it doesn't.</h2>
          <p className="lede mt-5">
            Production primitives such as replication, indexes, transactions and observability are built
            into the engine, not bolted on as separate services.
          </p>
        </Reveal>

        <div className="mt-14 grid grid-cols-1 md:grid-cols-3 gap-4">
          <Card
            className="md:col-span-2"
            icon={Braces}
            title="Cypher, natively"
            body="MATCH, OPTIONAL MATCH, MERGE, SET, DELETE, variable-length paths and parameters, with an index-aware planner, cached plans and EXPLAIN / PROFILE."
          >
            <div className="rounded-xl border border-white/[0.07] bg-ink-950/70 font-mono text-[12.5px] leading-[1.75] overflow-hidden">
              <div className="px-4 py-3 border-b border-white/[0.05] text-ink-200 overflow-x-auto whitespace-pre">{highlight(cypher, 'cypher')}</div>
              <pre className="px-4 py-3 text-ink-400 overflow-x-auto">{plan}</pre>
            </div>
          </Card>

          <Card
            delay={80}
            icon={Package}
            title="Embedded first"
            body="Import it like any other package. Your graph lives in a file next to your binary, with no daemon to babysit."
          >
            <pre className="rounded-xl border border-white/[0.07] bg-ink-950/70 px-4 py-3 font-mono text-[11.5px] leading-[1.75] text-ink-200 overflow-x-auto">
              {highlight(embed, 'go')}
            </pre>
          </Card>

          <Card
            icon={Network}
            title="Raft replication"
            body="Every write is a Raft log entry, acknowledged once a majority has it. Lose any minority of nodes, including the leader, and keep every acknowledged write."
          >
            <RaftViz />
          </Card>

          <Card
            delay={80}
            icon={ListTree}
            title="Indexes & constraints"
            body="B+tree property indexes, composite indexes and unique constraints turn full scans into O(log n) lookups."
          >
            <div className="space-y-2">
              {[
                ['unique', ':User(email)', 'O(1)'],
                ['composite', '(city, age)', 'O(log n)'],
                ['index', '(name)', 'O(log n)'],
              ].map(([k, p, t]) => (
                <div key={p} className="flex items-center gap-3 h-9 px-3 rounded-lg border border-white/[0.06] bg-ink-950/60 font-mono text-[12px]">
                  <span className="w-1.5 h-1.5 rounded-full bg-emerald-400" />
                  <span className="text-ink-500">{k}</span>
                  <span className="text-ink-100">{p}</span>
                  <span className="ml-auto text-[10.5px] text-ink-500">{t}</span>
                </div>
              ))}
            </div>
          </Card>

          <Card
            delay={160}
            icon={Layers}
            title="ACID transactions"
            body="Begin, Commit and Rollback across many writes, with read-your-writes inside the transaction."
          >
            <pre className="rounded-xl border border-white/[0.07] bg-ink-950/70 px-4 py-3 font-mono text-[11.5px] leading-[1.75] text-ink-200 overflow-x-auto">
              {highlight(tx, 'go')}
            </pre>
          </Card>

          <Card
            className="md:col-span-2"
            icon={Activity}
            title="Observable by default"
            body="Prometheus metrics at /metrics, a slow-query log with configurable thresholds, health checks for load balancers, and live dashboards in the console."
          >
            <div className="grid grid-cols-3 gap-3">
              {[
                ['graphdb_queries_total', 'counter'],
                ['graphdb_cache_hits_total', 'counter'],
                ['graphdb_slow_queries_total', 'counter'],
              ].map(([m, t]) => (
                <div key={m} className="rounded-lg border border-white/[0.06] bg-ink-950/60 px-3 py-2.5 min-w-0">
                  <div className="font-mono text-[11px] text-ink-300 truncate">{m}</div>
                  <div className="font-mono text-[10px] text-ink-600">{t}</div>
                </div>
              ))}
            </div>
            <div className="mt-3 rounded-lg border border-white/[0.06] bg-ink-950/60 px-3 pt-3">
              <Spark />
            </div>
          </Card>

          <Card
            delay={80}
            icon={ShieldCheck}
            title="Integrity you can verify"
            body="CRC32-C checksums on every node and edge, verified on read, plus a full VerifyIntegrity() scan. Compact MessagePack encoding on disk."
          >
            <div className="rounded-xl border border-white/[0.07] bg-ink-950/70 font-mono text-[11.5px] overflow-hidden">
              {[
                ['node:1042', 'a3f9c27e'],
                ['node:1043', '5be1d084'],
                ['edge:88211', 'c09e7f13'],
                ['edge:88212', '7d42a6b5'],
              ].map(([k, c]) => (
                <div key={k} className="flex items-center gap-3 px-3.5 h-8 border-t border-white/[0.05] first:border-t-0">
                  <span className="text-ink-400">{k}</span>
                  <span className="ml-auto text-ink-600">crc32c</span>
                  <span className="text-ink-300">{c}</span>
                  <span className="text-emerald-400">✓</span>
                </div>
              ))}
            </div>
          </Card>
        </div>

        <Reveal className="mt-4 grid grid-cols-2 md:grid-cols-4 gap-4">
          {[
            [Waves, 'Streaming results', 'NDJSON row streaming, O(1) memory'],
            [ListTree, 'Cursor pagination', 'O(limit) scans, no offsets'],
            [Package, 'Prepared statements', 'Bounded LRU plan cache'],
            [Activity, 'Graph algorithms', 'BFS, DFS, Dijkstra, topo sort'],
          ].map(([Icon, t, d]) => {
            const I = Icon as typeof Braces
            return (
              <div key={t as string} className="rounded-2xl border border-white/[0.06] bg-white/[0.015] p-5">
                <I className="w-4 h-4 text-ink-400" strokeWidth={1.75} />
                <div className="mt-3 text-[14px] font-medium text-ink-100">{t as string}</div>
                <div className="mt-1 text-[13px] text-ink-500">{d as string}</div>
              </div>
            )
          })}
        </Reveal>
      </div>
    </section>
  )
}
