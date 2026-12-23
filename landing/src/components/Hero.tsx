import { ArrowRight, Github, Crown, Circle } from 'lucide-react'
import HeroGraph from './HeroGraph'
import CopyButton from './CopyButton'
import { highlight } from './highlight'
import { GITHUB, GO_GET } from '../site'

const query = `MATCH (a:User {name: "Ada"})-[:FOLLOWS]->(f)-[:CONTRIBUTES]->(r:Repo)
RETURN f.name, r.name
LIMIT 3`

const rows = [
  ['"Linus"', '"golang/go"'],
  ['"Grace"', '"golang/go"'],
  ['"Grace"', '"hashicorp/raft"'],
]

export default function Hero() {
  return (
    <section id="top" className="relative pt-32 sm:pt-40 overflow-hidden">
      {/* Backdrop: grid fading out + aurora */}
      <div aria-hidden="true" className="absolute inset-0 grid-bg [mask-image:radial-gradient(70%_60%_at_50%_0%,black,transparent)]" />
      <div aria-hidden="true" className="absolute -top-40 left-1/2 -translate-x-1/2 w-[1100px] h-[600px] rounded-full opacity-60 blur-3xl bg-[radial-gradient(closest-side,rgba(45,212,240,0.22),transparent),radial-gradient(closest-side_at_70%_60%,rgba(139,92,246,0.22),transparent)]" />

      <div className="relative container-page text-center">
        <a
          href="#benchmarks"
          className="group inline-flex items-center gap-2 h-8 pl-1 pr-3 rounded-full border border-white/10 bg-white/[0.03] text-[13px] text-ink-300 hover:border-white/20 transition-colors"
        >
          <span className="h-6 px-2 inline-flex items-center rounded-full bg-brand-400/15 text-brand-300 font-medium text-[12px]">New</span>
          Benchmarked against Neo4j &amp; Apache AGE
          <ArrowRight className="w-3.5 h-3.5 text-ink-500 group-hover:translate-x-0.5 group-hover:text-ink-200 transition" />
        </a>

        <h1 className="mx-auto mt-7 max-w-4xl text-[44px] leading-[1.02] sm:text-[72px] font-semibold tracking-[-0.045em] text-white">
          The graph database
          <br className="hidden sm:block" /> that ships as a <span className="text-gradient">Go package</span>
        </h1>

        <p className="mx-auto mt-6 max-w-2xl text-[17px] sm:text-[19px] leading-relaxed text-ink-400">
          Embed it with one import, or run it as a fault-tolerant Raft cluster. Rich Cypher, ACID
          transactions, ordered indexes, batched writes, streaming imports and a built-in console — all
          in a single binary with no JVM.
        </p>

        <div id="get-started" className="mt-9 flex flex-col sm:flex-row items-center justify-center gap-3 max-w-full">
          <div className="flex items-center max-w-full min-w-0 h-11 pl-4 pr-1.5 rounded-full border border-white/10 bg-ink-900/80 font-mono text-[12.5px] sm:text-[13.5px] text-ink-200 shadow-[0_0_0_4px_rgba(255,255,255,0.02)]">
            <span className="text-brand-400 mr-2 select-none">$</span>
            <span className="truncate">{GO_GET}</span>
            <CopyButton text={GO_GET} className="ml-2" />
          </div>
          <a href={GITHUB} className="btn-primary h-11 px-5">
            <Github className="w-4 h-4" />
            Star on GitHub
          </a>
        </div>
        <p className="mt-4 text-[13px] text-ink-500">MIT licensed · Go 1.24+ · Pure Go, built on bbolt</p>
      </div>

      {/* Product shot */}
      <div className="relative container-page mt-16 sm:mt-20">
        <div className="relative panel overflow-hidden p-0">
          <div className="flex items-center gap-2 h-10 px-4 border-b border-white/[0.06] bg-ink-925/70">
            <span className="w-2.5 h-2.5 rounded-full bg-ink-700" />
            <span className="w-2.5 h-2.5 rounded-full bg-ink-700" />
            <span className="w-2.5 h-2.5 rounded-full bg-ink-700" />
            <span className="ml-3 font-mono text-[12px] text-ink-500">localhost:7474/query</span>
          </div>

          <div className="relative h-[240px] sm:h-[420px] md:h-[480px] bg-ink-950">
            <div aria-hidden="true" className="absolute inset-0 [background-image:radial-gradient(rgba(255,255,255,0.06)_1px,transparent_1px)] [background-size:20px_20px]" />
            <div className="absolute inset-0 px-2 sm:px-4 pt-2 sm:pt-4">
              <HeroGraph />
            </div>

            {/* Query card */}
            <div className="hidden md:block absolute left-6 top-6 w-[420px] rounded-xl border border-white/10 bg-ink-900/85 backdrop-blur-md shadow-2xl text-left animate-float">
              <div className="flex items-center justify-between px-4 h-10 border-b border-white/[0.06]">
                <span className="inline-flex items-center h-5 px-2 rounded-full border border-violet-400/25 bg-violet-400/10 text-violet-300 font-mono text-[11px]">cypher</span>
                <span className="inline-flex items-center gap-1.5 h-6 px-2.5 rounded-md bg-brand-400 text-ink-950 text-[12px] font-medium">
                  Run <span className="font-mono text-[10px] opacity-70">⌘↵</span>
                </span>
              </div>
              <pre className="px-4 py-3 font-mono text-[12.5px] leading-[1.7] text-ink-200 whitespace-pre-wrap">{highlight(query, 'cypher')}</pre>
              <div className="border-t border-white/[0.06]">
                <div className="grid grid-cols-2 px-4 py-2 font-mono text-[11px] text-ink-500">
                  <span>f.name</span>
                  <span>r.name</span>
                </div>
                {rows.map((r, i) => (
                  <div key={i} className="grid grid-cols-2 px-4 py-1.5 font-mono text-[12px] border-t border-white/[0.04]">
                    <span className="tok-s">{r[0]}</span>
                    <span className="tok-s">{r[1]}</span>
                  </div>
                ))}
              </div>
              <div className="flex items-center gap-3 px-4 h-9 border-t border-white/[0.06] font-mono text-[11px] text-ink-500">
                <span>3 rows</span>
                <span className="text-emerald-300/90">index scan</span>
                <span className="ml-auto">leader read</span>
              </div>
            </div>

            {/* Cluster card */}
            <div className="hidden lg:block absolute right-6 bottom-6 w-[250px] rounded-xl border border-white/10 bg-ink-900/85 backdrop-blur-md shadow-2xl text-left">
              <div className="flex items-center justify-between px-4 h-10 border-b border-white/[0.06]">
                <span className="text-[12.5px] font-medium text-white">Cluster</span>
                <span className="inline-flex items-center gap-1.5 text-[11px] text-emerald-300">
                  <span className="w-1.5 h-1.5 rounded-full bg-emerald-400 animate-pulse" /> healthy
                </span>
              </div>
              {[
                { id: 'node1', role: 'leader' },
                { id: 'node2', role: 'follower' },
                { id: 'node3', role: 'follower' },
              ].map((n) => (
                <div key={n.id} className="flex items-center gap-2.5 px-4 h-9 border-t border-white/[0.04] first:border-t-0">
                  {n.role === 'leader' ? (
                    <Crown className="w-3.5 h-3.5 text-amber-300" />
                  ) : (
                    <Circle className="w-3.5 h-3.5 text-ink-500" />
                  )}
                  <span className="font-mono text-[12px] text-ink-200">{n.id}</span>
                  <span className="ml-auto text-[11px] text-ink-500">{n.role}</span>
                </div>
              ))}
              <div className="px-4 py-2.5 border-t border-white/[0.06]">
                <div className="flex justify-between font-mono text-[10.5px] text-ink-500">
                  <span>replicated to majority</span>
                  <span className="text-ink-300">3 / 3</span>
                </div>
                <div className="mt-1.5 h-1 rounded-full bg-ink-800 overflow-hidden">
                  <div className="h-full w-full rounded-full bg-gradient-to-r from-brand-400 to-violet-400" />
                </div>
              </div>
            </div>
          </div>
        </div>
        {/* glow under the product shot */}
        <div aria-hidden="true" className="absolute -bottom-10 inset-x-20 h-24 bg-brand-400/10 blur-3xl" />
      </div>
    </section>
  )
}
