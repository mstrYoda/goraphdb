import { Crown, Terminal, Globe, Code2, Database } from 'lucide-react'
import Reveal from './Reveal'

const stack = [
  ['Cypher', 'parser · planner · plan cache'],
  ['Query engine', 'index-aware scans · traversal · streaming'],
  ['Transactions', 'Begin / Commit / Rollback · MVCC reads'],
  ['Raft FSM', 'majority-committed log · snapshots'],
  ['Storage', 'bbolt B+tree · CRC32-C · MessagePack'],
]

const steps = [
  ['01', 'Write anywhere', 'A client sends a write to any node. Followers forward it to the current leader.'],
  ['02', 'Commit by majority', 'The leader appends one Raft entry per request and acknowledges once a majority stored it.'],
  ['03', 'Apply everywhere', 'Every node applies the entry to its own bbolt file through the same deterministic state machine.'],
]

function Client({ icon: Icon, label }: { icon: typeof Terminal; label: string }) {
  return (
    <div className="flex items-center gap-2.5 h-11 px-3.5 rounded-xl border border-white/[0.08] bg-ink-900/80">
      <Icon className="w-4 h-4 text-ink-400" strokeWidth={1.75} />
      <span className="text-[13px] text-ink-200">{label}</span>
    </div>
  )
}

function NodeBox({ id, leader }: { id: string; leader?: boolean }) {
  return (
    <div
      className={`relative rounded-xl border px-4 py-3 ${
        leader ? 'border-amber-300/30 bg-amber-300/[0.05]' : 'border-white/[0.08] bg-ink-900/80'
      }`}
    >
      <div className="flex items-center gap-2">
        {leader ? <Crown className="w-3.5 h-3.5 text-amber-300" /> : <Database className="w-3.5 h-3.5 text-brand-300" />}
        <span className="font-mono text-[12.5px] text-ink-100">{id}</span>
        <span className={`ml-auto text-[11px] ${leader ? 'text-amber-200' : 'text-ink-500'}`}>{leader ? 'leader' : 'follower'}</span>
      </div>
      <div className="mt-2.5 flex gap-1">
        {Array.from({ length: 12 }).map((_, i) => (
          <span
            key={i}
            className={`h-1.5 flex-1 rounded-sm ${i < (leader ? 12 : id === 'node2' ? 12 : 11) ? 'bg-brand-400/70' : 'bg-ink-700'}`}
          />
        ))}
      </div>
      <div className="mt-1.5 font-mono text-[10px] text-ink-600">raft log</div>
    </div>
  )
}

export default function Architecture() {
  return (
    <section id="architecture" className="relative py-28 sm:py-36 border-t border-white/[0.06] overflow-hidden">
      <div aria-hidden="true" className="absolute inset-0 grid-bg opacity-60 [mask-image:radial-gradient(60%_50%_at_50%_40%,black,transparent)]" />
      <div className="relative container-page">
        <Reveal className="max-w-2xl mx-auto text-center">
          <p className="eyebrow">Architecture</p>
          <h2 className="h2 mt-4">Acknowledged means durable.</h2>
          <p className="lede mt-5">
            Every write travels through a Raft log before it is acknowledged, so a committed write survives
            the loss of any minority of nodes, including the leader.
          </p>
        </Reveal>

        <Reveal delay={100} className="mt-16 panel p-6 sm:p-10">
          <div className="grid lg:grid-cols-[1fr_auto_1.2fr_auto_1.3fr] gap-6 lg:gap-4 items-center [&>*]:min-w-0">
            {/* Clients */}
            <div>
              <div className="font-mono text-[11px] uppercase tracking-[0.14em] text-ink-500 mb-3">Clients</div>
              <div className="space-y-2.5">
                <Client icon={Code2} label="Go SDK / embedded" />
                <Client icon={Globe} label="HTTP · NDJSON" />
                <Client icon={Terminal} label="Web console" />
              </div>
            </div>

            <Flow />

            {/* Cluster */}
            <div>
              <div className="font-mono text-[11px] uppercase tracking-[0.14em] text-ink-500 mb-3">Raft cluster</div>
              <div className="space-y-2.5">
                <NodeBox id="node1" leader />
                <NodeBox id="node2" />
                <NodeBox id="node3" />
              </div>
            </div>

            <Flow />

            {/* Engine stack */}
            <div>
              <div className="font-mono text-[11px] uppercase tracking-[0.14em] text-ink-500 mb-3">Inside every node</div>
              <div className="rounded-xl border border-white/[0.08] overflow-hidden">
                {stack.map(([t, d], i) => (
                  <div
                    key={t}
                    className="flex items-baseline gap-3 px-4 py-3 border-t border-white/[0.06] first:border-t-0"
                    style={{ background: `rgba(45,212,240,${0.015 + i * 0.012})` }}
                  >
                    <span className="text-[13px] font-medium text-ink-100 w-24 sm:w-28 flex-shrink-0">{t}</span>
                    <span className="min-w-0 text-[12px] text-ink-500 truncate">{d}</span>
                  </div>
                ))}
              </div>
            </div>
          </div>
        </Reveal>

        <div className="mt-6 grid md:grid-cols-3 gap-4">
          {steps.map(([n, t, d], i) => (
            <Reveal key={n} delay={i * 80} className="rounded-2xl border border-white/[0.06] bg-white/[0.015] p-6">
              <div className="font-mono text-[12px] text-brand-300">{n}</div>
              <div className="mt-3 text-[15px] font-medium text-white">{t}</div>
              <p className="mt-1.5 text-[14px] leading-relaxed text-ink-500">{d}</p>
            </Reveal>
          ))}
        </div>
      </div>
    </section>
  )
}

function Flow() {
  return (
    <div aria-hidden="true" className="hidden lg:flex items-center justify-center w-14">
      <svg viewBox="0 0 56 12" className="w-14 h-3">
        <defs>
          <linearGradient id="fl" x1="0" y1="0" x2="56" y2="0" gradientUnits="userSpaceOnUse">
            <stop offset="0" stopColor="#2dd4f0" stopOpacity="0.15" />
            <stop offset="1" stopColor="#2dd4f0" />
          </linearGradient>
        </defs>
        <path d="M0,6 L50,6" stroke="url(#fl)" strokeWidth="1.5" strokeDasharray="3 5" className="animate-dash" />
        <path d="M46,2 L52,6 L46,10" fill="none" stroke="#2dd4f0" strokeWidth="1.5" />
      </svg>
    </div>
  )
}
