import { useState } from 'react'
import { ArrowUpRight, Activity, Database, HardDrive } from 'lucide-react'
import Reveal from './Reveal'
import { BENCHMARK_DOC, BENCHMARK_HARNESS } from '../site'

type EngineId = 'goraphdb' | 'neo4j' | 'age'
type Score = { p50: number; ops: number } | null
type Mode = 'reads' | 'writes' | 'load'

const engines: {
  id: EngineId
  name: string
  short: string
  dot: string
  bar: string
  text: string
}[] = [
  { id: 'goraphdb', name: 'GoraphDB', short: 'GoraphDB', dot: 'bg-brand-400', bar: 'bg-brand-400', text: 'text-brand-200' },
  { id: 'neo4j', name: 'Neo4j 5.26', short: 'Neo4j', dot: 'bg-violet-400', bar: 'bg-violet-400', text: 'text-violet-200' },
  { id: 'age', name: 'Apache AGE 1.7', short: 'AGE', dot: 'bg-amber-300', bar: 'bg-amber-300', text: 'text-amber-200' },
]

type BenchmarkRow = {
  name: string
  query: string
  scores: Record<EngineId, Score>
}

const readRows: BenchmarkRow[] = [
  {
    name: 'Point lookup',
    query: 'MATCH (p:Person {name: $name}) RETURN p.name',
    scores: {
      goraphdb: { p50: 0.081, ops: 42122 },
      neo4j: { p50: 0.191, ops: 26605 },
      age: { p50: 0.126, ops: 38318 },
    },
  },
  {
    name: 'Indexed property',
    query: 'MATCH (p:Person {id: $id}) RETURN p.name',
    scores: {
      goraphdb: { p50: 0.081, ops: 42551 },
      neo4j: { p50: 0.189, ops: 27707 },
      age: { p50: 0.124, ops: 39153 },
    },
  },
  {
    name: '1-hop traversal',
    query: 'MATCH (p:Person {name: $name})-[:FOLLOWS]->(f) RETURN f.name LIMIT 20',
    scores: {
      goraphdb: { p50: 0.091, ops: 39327 },
      neo4j: { p50: 0.203, ops: 25146 },
      age: { p50: 0.266, ops: 16499 },
    },
  },
  {
    name: '2-hop traversal',
    query: 'MATCH (p:Person {name: $name})-[:FOLLOWS*2..2]->(x) RETURN x.name LIMIT 50',
    scores: {
      goraphdb: { p50: 0.111, ops: 31677 },
      neo4j: { p50: 0.289, ops: 17201 },
      age: { p50: 136.853, ops: 12 },
    },
  },
  {
    name: '3-hop traversal',
    query: 'MATCH (p:Person {name: $name})-[:FOLLOWS*3..3]->(x) RETURN x.name LIMIT 50',
    scores: {
      goraphdb: { p50: 0.147, ops: 25275 },
      neo4j: { p50: 0.392, ops: 13296 },
      age: { p50: 251.659, ops: 9 },
    },
  },
  {
    name: 'Neighborhood',
    query: 'MATCH (p:Person {name: $name})-[r]->(n) RETURN type(r), n.name LIMIT 50',
    scores: {
      goraphdb: { p50: 0.089, ops: 38359 },
      neo4j: { p50: 0.209, ops: 23521 },
      age: { p50: 10.055, ops: 283 },
    },
  },
  {
    name: 'Unindexed sort + LIMIT',
    query: 'MATCH (p:Person) RETURN p.name, p.age ORDER BY p.age DESC LIMIT 10',
    scores: {
      goraphdb: { p50: 1.317, ops: 939 },
      neo4j: { p50: 8.787, ops: 359 },
      age: { p50: 61.685, ops: 20 },
    },
  },
  {
    name: 'Label scan + LIMIT',
    query: 'MATCH (p:Person) RETURN p.name LIMIT 20',
    scores: {
      goraphdb: { p50: 0.087, ops: 36093 },
      neo4j: { p50: 0.243, ops: 20409 },
      age: { p50: 0.112, ops: 41781 },
    },
  },
]

const writeRows: BenchmarkRow[] = [
  {
    name: 'CREATE node',
    query: 'CREATE (e:Event {k: $k, v: $v}) RETURN e.k',
    scores: {
      goraphdb: { p50: 0.743, ops: 8763 },
      neo4j: { p50: 0.739, ops: 10204 },
      age: { p50: 0.625, ops: 12789 },
    },
  },
  {
    name: 'SET property',
    query: 'MATCH (p:Person {name: $name}) SET p.age = $age RETURN p.name',
    scores: {
      goraphdb: { p50: 0.668, ops: 8807 },
      neo4j: { p50: 0.716, ops: 9728 },
      age: { p50: 3.302, ops: 1606 },
    },
  },
  {
    name: 'MERGE upsert',
    query: 'MERGE (p:Person {name: $name}) ON MATCH SET p.age = $age RETURN p.name',
    scores: {
      goraphdb: { p50: 0.648, ops: 9027 },
      neo4j: { p50: 0.771, ops: 3105 },
      age: null,
    },
  },
  {
    name: 'CREATE edge',
    query: 'MATCH (a:Person {name: $a}) MATCH (b:Person {name: $b}) CREATE (a)-[:FOLLOWS {since: 2026}]->(b)',
    scores: {
      goraphdb: { p50: 0.731, ops: 3608 },
      neo4j: { p50: 2.098, ops: 8822 },
      age: { p50: 6.863, ops: 678 },
    },
  },
]

const loadRows: { label: string; sub: string; values: Record<EngineId, string> }[] = [
  {
    label: 'Load time',
    sub: '110k nodes + 550k edges',
    values: { goraphdb: '3.23 s engine / 3.68 s wall', neo4j: '3.58 s import', age: '3.80 s engine / 3.89 s wall' },
  },
  {
    label: 'Index setup',
    sub: 'unique constraints + secondary indexes',
    values: { goraphdb: '95 ms unique · 136 ms indexes', neo4j: '568 ms all indexes', age: '704 ms index step' },
  },
  {
    label: 'Disk usage',
    sub: 'loaded graph on disk',
    values: { goraphdb: '285.0 MB', neo4j: '596.2 MB', age: '324.0 MB' },
  },
  {
    label: 'Idle memory',
    sub: 'container footprint before queries',
    values: { goraphdb: '23.7 MiB', neo4j: '2.34 GiB', age: '164.2 MiB' },
  },
  {
    label: 'Memory under load',
    sub: 'container footprint after the benchmark',
    values: { goraphdb: '426 MiB', neo4j: '2.56 GiB', age: '191 MiB' },
  },
  {
    label: 'Cypher feature checks',
    sub: '13-query compatibility suite',
    values: { goraphdb: '13 / 13', neo4j: '13 / 13', age: '11 / 13' },
  },
]

const tabs: { id: Mode; label: string; caption: string }[] = [
  { id: 'reads', label: 'Reads', caption: 'p50 latency · c=16 throughput · 100k-node graph' },
  { id: 'writes', label: 'Writes', caption: 'Strict durable commits · p50 latency · c=16 throughput' },
  { id: 'load', label: 'Load & footprint', caption: 'Offline import · index build · disk + memory' },
]

function fmtMs(v: number) {
  if (v < 1) return v.toFixed(3)
  if (v < 10) return v.toFixed(2)
  if (v < 100) return v.toFixed(1)
  return v.toFixed(0)
}

function fmtOps(v: number) {
  if (v >= 1000) return `${(v / 1000).toFixed(1)}k`
  return `${Math.round(v)}`
}

function BenchmarkTable({ rows }: { rows: BenchmarkRow[] }) {
  return (
    <>
      <div className="hidden lg:grid grid-cols-[minmax(230px,1.15fr)_repeat(3,minmax(0,1fr))] gap-4 px-7 py-3 border-b border-white/[0.06] font-mono text-[10.5px] uppercase tracking-[0.12em] text-ink-600">
        <span>Query</span>
        {engines.map((e) => (
          <span key={e.id} className="flex items-center gap-2">
            <span className={`w-1.5 h-1.5 rounded-full ${e.dot}`} />
            <span className={e.text}>{e.name}</span>
          </span>
        ))}
      </div>
      <div className="divide-y divide-white/[0.05]">
        {rows.map((row) => {
          const maxOps = Math.max(...engines.map((e) => row.scores[e.id]?.ops ?? 0), 1)
          const scored = engines
            .map((e) => row.scores[e.id])
            .filter((s): s is NonNullable<Score> => s !== null)
          const bestP50 = Math.min(...scored.map((s) => s.p50))

          return (
            <div
              key={row.name}
              className="grid gap-3 lg:grid-cols-[minmax(230px,1.15fr)_repeat(3,minmax(0,1fr))] lg:gap-4 px-5 sm:px-7 py-5"
            >
              <div className="min-w-0">
                <div className="text-[13.5px] font-medium text-ink-100">{row.name}</div>
                <div className="mt-1 font-mono text-[11px] text-ink-600 truncate" title={row.query}>
                  {row.query}
                </div>
              </div>

              <div className="grid grid-cols-3 lg:contents gap-3 lg:gap-4">
                {engines.map((engine) => {
                  const score = row.scores[engine.id]
                  if (!score) {
                    return (
                      <div key={engine.id} className="min-w-0">
                        <div className="font-mono text-[10px] uppercase tracking-[0.08em] text-ink-600 lg:hidden">
                          {engine.short}
                        </div>
                        <div className="mt-0.5 font-mono text-[13.5px] text-ink-600">—</div>
                        <div className="mt-0.5 font-mono text-[10.5px] text-ink-600">unsupported</div>
                        <div className="mt-2 h-1 rounded-full bg-white/[0.04]" />
                      </div>
                    )
                  }

                  const isBest = score.p50 === bestP50
                  return (
                    <div key={engine.id} className="min-w-0">
                      <div className="font-mono text-[10px] uppercase tracking-[0.08em] text-ink-600 lg:hidden">
                        {engine.short}
                      </div>
                      <div className="flex items-baseline gap-1.5">
                        <span
                          className={`font-mono text-[12px] sm:text-[13.5px] tabular-nums ${
                            isBest ? 'font-medium text-white' : 'text-ink-200'
                          }`}
                        >
                          {fmtMs(score.p50)}
                          <span className="ml-0.5 font-mono text-[10px] font-normal text-ink-600">ms</span>
                        </span>
                        <span className="ml-auto font-mono text-[10px] sm:text-[11px] tabular-nums text-ink-500">
                          {fmtOps(score.ops)}
                          <span className="ml-0.5 text-[10px] text-ink-600">/s</span>
                        </span>
                      </div>
                      <div className="mt-2 h-1 rounded-full bg-white/[0.05] overflow-hidden" aria-hidden="true">
                        <div
                          className={`h-full rounded-full ${engine.bar} transition-[width] duration-500 ease-out`}
                          style={{ width: `${Math.max((score.ops / maxOps) * 100, 2)}%` }}
                        />
                      </div>
                    </div>
                  )
                })}
              </div>
            </div>
          )
        })}
      </div>
    </>
  )
}

function LoadTable() {
  return (
    <>
      <div className="hidden lg:grid grid-cols-[minmax(230px,1.15fr)_repeat(3,minmax(0,1fr))] gap-4 px-7 py-3 border-b border-white/[0.06] font-mono text-[10.5px] uppercase tracking-[0.12em] text-ink-600">
        <span>Metric</span>
        {engines.map((e) => (
          <span key={e.id} className="flex items-center gap-2">
            <span className={`w-1.5 h-1.5 rounded-full ${e.dot}`} />
            <span className={e.text}>{e.name}</span>
          </span>
        ))}
      </div>
      <div className="divide-y divide-white/[0.05]">
        {loadRows.map((row) => (
          <div
            key={row.label}
            className="grid gap-3 lg:grid-cols-[minmax(230px,1.15fr)_repeat(3,minmax(0,1fr))] lg:gap-4 px-5 sm:px-7 py-4"
          >
            <div>
              <div className="text-[13.5px] font-medium text-ink-100">{row.label}</div>
              <div className="mt-0.5 font-mono text-[11px] text-ink-600">{row.sub}</div>
            </div>
            <div className="grid grid-cols-1 sm:grid-cols-3 lg:contents gap-3 lg:gap-4">
              {engines.map((engine) => (
                <div key={engine.id} className="min-w-0">
                  <div className="font-mono text-[10.5px] uppercase tracking-[0.08em] text-ink-600 lg:hidden">
                    {engine.short}
                  </div>
                  <div
                    className={`mt-0.5 font-mono text-[11.5px] leading-relaxed tabular-nums ${
                      engine.id === 'goraphdb' ? 'text-white' : 'text-ink-300'
                    }`}
                  >
                    {row.values[engine.id]}
                  </div>
                </div>
              ))}
            </div>
          </div>
        ))}
      </div>
    </>
  )
}

export default function Benchmarks() {
  const [mode, setMode] = useState<Mode>('reads')
  const activeTab = tabs.find((t) => t.id === mode)!

  return (
    <section id="benchmarks" className="relative py-28 sm:py-36 border-t border-white/[0.06] overflow-hidden">
      <div aria-hidden="true" className="absolute inset-0 grid-bg opacity-40 [mask-image:radial-gradient(65%_50%_at_50%_0%,black,transparent)]" />
      <div className="relative container-page">
        <Reveal className="max-w-4xl">
          <h2 className="h2">Measured against Neo4j and Apache AGE.</h2>
          <p className="lede mt-5 max-w-3xl">
            Same 100k-node, 550k-edge graph. Same 4 CPU / 4 GiB box. GoraphDB serves point reads at 42k ops/s
            under 16-way concurrency and answers 3-hop traversals in 0.15 ms p50, ahead of Neo4j on every read
            we measured. Durable single-client writes are level with Neo4j at about 0.7 ms p50. With 16 writers
            Neo4j still leads on most of them, by the widest margin on creating edges.
          </p>
        </Reveal>

        <Reveal delay={70} className="mt-7 flex flex-wrap items-center gap-x-5 gap-y-2 font-mono text-[11.5px] text-ink-500">
          <span>100k nodes · 550k edges</span>
          <span aria-hidden="true" className="w-1 h-1 rounded-full bg-ink-700" />
          <span>4 CPUs · 4 GiB RAM</span>
          <span aria-hidden="true" className="w-1 h-1 rounded-full bg-ink-700" />
          <span>random keys · median of 3 runs · c=16</span>
          <span aria-hidden="true" className="w-1 h-1 rounded-full bg-ink-700" />
          <span className="text-ink-400">GoraphDB default: strict durability</span>
        </Reveal>

        <Reveal delay={100} className="mt-9 flex flex-col gap-4 sm:flex-row sm:items-center sm:justify-between">
          <div
            role="tablist"
            aria-label="Benchmark category"
            className="inline-flex w-fit max-w-full overflow-x-auto rounded-full border border-white/[0.08] bg-ink-900/70 p-1"
          >
            {tabs.map((tab) => {
              const Icon = tab.id === 'reads' ? Activity : tab.id === 'writes' ? Database : HardDrive
              return (
                <button
                  key={tab.id}
                  id={`benchmark-tab-${tab.id}`}
                  role="tab"
                  type="button"
                  aria-selected={mode === tab.id}
                  aria-controls={`benchmark-panel-${tab.id}`}
                  onClick={() => setMode(tab.id)}
                  className={`inline-flex items-center gap-1.5 h-8 whitespace-nowrap rounded-full px-3 sm:px-3.5 text-[12.5px] font-medium transition-colors ${
                    mode === tab.id ? 'bg-white/[0.09] text-white' : 'text-ink-400 hover:text-ink-100'
                  }`}
                >
                  <Icon className="w-3.5 h-3.5" strokeWidth={1.75} />
                  {tab.label}
                </button>
              )
            })}
          </div>
          <span className="hidden sm:block font-mono text-[11.5px] text-ink-600">{activeTab.caption}</span>
        </Reveal>

        <Reveal delay={130} className="mt-4 panel overflow-hidden">
          <div
            key={mode}
            role="tabpanel"
            id={`benchmark-panel-${mode}`}
            aria-labelledby={`benchmark-tab-${mode}`}
            className="animate-[fadein_.25s_ease]"
          >
            <div className="flex items-center justify-between gap-4 px-5 sm:px-7 h-12 border-b border-white/[0.06] bg-ink-925/50">
              <span className="text-[12.5px] text-ink-300">
                {mode === 'reads'
                  ? 'p50 latency in ms · c=16 throughput in ops/s'
                  : mode === 'writes'
                    ? 'Strict durable writes · p50 latency in ms · c=16 throughput in ops/s'
                    : 'Bulk import + footprint · lower is better'}
              </span>
              <span className="hidden md:inline font-mono text-[10.5px] uppercase tracking-[0.12em] text-ink-600">
                {mode === 'load' ? 'Lower is better' : 'Faster p50 in white'}
              </span>
            </div>

            {mode === 'reads' && <BenchmarkTable rows={readRows} />}
            {mode === 'writes' && <BenchmarkTable rows={writeRows} />}
            {mode === 'load' && <LoadTable />}

            <div className="flex flex-col gap-4 border-t border-white/[0.06] px-5 sm:px-7 py-5 lg:flex-row lg:items-center lg:justify-between">
              <p className="max-w-2xl text-[12.5px] leading-relaxed text-ink-500">
                Methodology, per-query p99s and the full feature matrix are in the{' '}
                <a
                  href={BENCHMARK_DOC}
                  className="text-ink-300 underline decoration-ink-600 underline-offset-4 hover:text-white"
                >
                  benchmark report
                </a>
                . GoraphDB uses its default strict durability; loaders use each engine&apos;s documented
                offline import path.
              </p>
              <div className="flex shrink-0 flex-wrap items-center gap-4 text-[12.5px]">
                <a
                  href={BENCHMARK_HARNESS}
                  className="inline-flex items-center gap-1 text-ink-300 hover:text-white transition-colors"
                >
                  Reproduce the run
                  <ArrowUpRight className="w-3.5 h-3.5 text-ink-500" />
                </a>
                <a
                  href={BENCHMARK_DOC}
                  className="inline-flex items-center gap-1 text-brand-300 hover:text-brand-200 transition-colors"
                >
                  Read the report
                  <ArrowUpRight className="w-3.5 h-3.5" />
                </a>
              </div>
            </div>
          </div>
        </Reveal>
      </div>
    </section>
  )
}
