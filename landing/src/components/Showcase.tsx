import { useState } from 'react'
import { Terminal, Compass, Network, Gauge } from 'lucide-react'
import Reveal from './Reveal'

const views = [
  { id: 'query', icon: Terminal, title: 'Query', desc: 'Cypher editor with table, graph and JSON views.', img: '/console-query.webp' },
  { id: 'explorer', icon: Compass, title: 'Explorer', desc: 'Click through neighborhoods, inspect properties.', img: '/console-explorer.webp' },
  { id: 'cluster', icon: Network, title: 'Cluster', desc: 'Roles, health and replication per node.', img: '/console-cluster.webp' },
  { id: 'metrics', icon: Gauge, title: 'Metrics', desc: 'Live throughput, cache and slow-query charts.', img: '/console-metrics.webp' },
]

export default function Showcase() {
  const [active, setActive] = useState(views[0].id)
  const v = views.find((x) => x.id === active)!

  return (
    <section id="console" className="relative py-28 sm:py-36 border-t border-white/[0.06] overflow-hidden">
      <div className="container-page">
        <Reveal className="max-w-2xl">
          <p className="eyebrow">Built-in console</p>
          <h2 className="h2 mt-4">See your graph. Operate your cluster.</h2>
          <p className="lede mt-5">
            Every server ships a web console on the same port as the API. No separate install, no extra
            credentials to manage.
          </p>
        </Reveal>

        <Reveal delay={80} className="mt-12 grid grid-cols-2 lg:grid-cols-4 gap-2" role="tablist" aria-label="Console views">
          {views.map((x) => (
            <button
              key={x.id}
              role="tab"
              aria-selected={active === x.id}
              onClick={() => setActive(x.id)}
              className={`text-left rounded-xl border px-4 py-3.5 transition-colors ${
                active === x.id ? 'border-brand-400/40 bg-brand-400/[0.06]' : 'border-white/[0.06] hover:border-white/15 bg-white/[0.015]'
              }`}
            >
              <div className="flex items-center gap-2">
                <x.icon className={`w-4 h-4 ${active === x.id ? 'text-brand-300' : 'text-ink-500'}`} strokeWidth={1.75} />
                <span className={`text-[14px] font-medium ${active === x.id ? 'text-white' : 'text-ink-300'}`}>{x.title}</span>
              </div>
              <div className="mt-1 text-[12.5px] text-ink-500 leading-snug">{x.desc}</div>
            </button>
          ))}
        </Reveal>

        <Reveal delay={120} className="relative mt-6">
          <div aria-hidden="true" className="absolute -inset-x-10 -top-10 h-64 bg-[radial-gradient(50%_60%_at_50%_0%,rgba(139,92,246,0.18),transparent)]" />
          <div className="relative panel overflow-hidden p-0">
            <div className="flex items-center gap-2 h-10 px-4 border-b border-white/[0.06] bg-ink-925/70">
              <span className="w-2.5 h-2.5 rounded-full bg-ink-700" />
              <span className="w-2.5 h-2.5 rounded-full bg-ink-700" />
              <span className="w-2.5 h-2.5 rounded-full bg-ink-700" />
              <span className="ml-3 font-mono text-[12px] text-ink-500">localhost:7474/{v.id === 'metrics' ? 'monitoring' : v.id}</span>
            </div>
            <img
              key={v.img}
              src={v.img}
              alt={`GoraphDB console: ${v.title} view`}
              width={2880}
              height={1800}
              loading="lazy"
              className="block w-full h-auto aspect-[16/10] object-cover object-top bg-ink-950"
            />
          </div>
        </Reveal>
      </div>
    </section>
  )
}
