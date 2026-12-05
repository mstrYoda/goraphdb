import Reveal from './Reveal'
import { GITHUB } from '../site'

// Figures from the README's benchmark section (examples/benchmark, Apple M-series).
const stats = [
  ['< 1 ms', 'indexed property lookup', '100K nodes'],
  ['< 1 ms', '1-hop Cypher traversal', 'index-aware'],
  ['~120 ms', 'bulk insert of 100K nodes', 'AddNodeBatch'],
  ['~60 ms', 'ORDER BY + LIMIT 10', 'heap top-k, 100K nodes'],
]

const rows = [
  ['AddNodeBatch (100K nodes)', '~120 ms', 0.6],
  ['CreateIndex (100K nodes)', '~180 ms', 0.9],
  ['FindByProperty (indexed)', '< 1 ms', 0.02],
  ['Cypher property filter (indexed, 100K)', '< 1 ms', 0.02],
  ['Cypher 1-hop traversal (indexed)', '< 1 ms', 0.02],
  ['Cypher ORDER BY + LIMIT 10 (100K)', '~60 ms', 0.3],
  ['1000× repeated Cypher (cached plans)', '~200 ms', 1],
] as const

export default function Performance() {
  return (
    <section id="performance" className="relative py-28 sm:py-36 border-t border-white/[0.06]">
      <div className="container-page">
        <Reveal className="max-w-2xl">
          <p className="eyebrow">Performance</p>
          <h2 className="h2 mt-4">Fast where it matters: lookups and hops.</h2>
          <p className="lede mt-5">
            Index-aware planning, LIMIT push-down, a byte-budgeted node cache and a bloom filter in front of
            edge checks keep hot paths off the disk.
          </p>
        </Reveal>

        <Reveal delay={80} className="mt-14 grid grid-cols-2 lg:grid-cols-4 rounded-2xl border border-white/[0.08] overflow-hidden">
          {stats.map(([v, l, s], i) => (
            <div
              key={l}
              className={`p-6 sm:p-8 bg-white/[0.015] ${i % 2 ? 'border-l' : ''} ${i >= 2 ? 'border-t lg:border-t-0' : ''} ${i === 2 ? 'lg:border-l' : ''} border-white/[0.08]`}
            >
              <div className="text-[34px] sm:text-[42px] font-semibold tracking-[-0.04em] text-white tabular-nums">{v}</div>
              <div className="mt-2 text-[14px] text-ink-300">{l}</div>
              <div className="mt-0.5 font-mono text-[11.5px] text-ink-600">{s}</div>
            </div>
          ))}
        </Reveal>

        <Reveal delay={120} className="mt-6 panel overflow-hidden">
          <div className="flex items-center justify-between px-6 h-12 border-b border-white/[0.06]">
            <span className="text-[13.5px] font-medium text-ink-100">Benchmark suite</span>
            <span className="font-mono text-[11.5px] text-ink-500">go run ./examples/benchmark · Apple M-series</span>
          </div>
          <div className="divide-y divide-white/[0.05]">
            {rows.map(([op, t, w]) => (
              <div key={op} className="grid grid-cols-[1fr_auto] sm:grid-cols-[minmax(0,2fr)_minmax(0,3fr)_90px] items-center gap-4 px-6 h-12">
                <span className="text-[13.5px] text-ink-300 truncate">{op}</span>
                <span className="hidden sm:block h-1.5 rounded-full bg-ink-800 overflow-hidden">
                  <span
                    className="block h-full rounded-full bg-gradient-to-r from-brand-400 to-violet-400"
                    style={{ width: `${Math.max(w * 100, 2)}%` }}
                  />
                </span>
                <span className="font-mono text-[13px] text-white text-right tabular-nums">{t}</span>
              </div>
            ))}
          </div>
          <div className="px-6 py-3.5 border-t border-white/[0.06] text-[12.5px] text-ink-500">
            Wall-clock time, lower is better. Reproduce with the{' '}
            <a href={`${GITHUB}/tree/main/examples/benchmark`} className="text-ink-300 underline decoration-ink-600 underline-offset-4 hover:text-white">
              benchmark example
            </a>{' '}
            or load-test a cluster with <code className="font-mono text-ink-300">graphdb-bench</code>.
          </div>
        </Reveal>
      </div>
    </section>
  )
}
