import { useState } from 'react'
import { ArrowRight } from 'lucide-react'
import Reveal from './Reveal'
import CodeTabs, { type CodeTab } from './CodeTabs'
import { highlight } from './highlight'

const setup: CodeTab[] = [
  {
    id: 'local',
    label: 'Your machine',
    file: 'terminal',
    lang: 'bash',
    code: `go install github.com/mstrYoda/goraphdb/cmd/graphdb-ui@latest

claude mcp add memory -- \\
  graphdb-ui -mcp-stdio -db "$HOME/agent-memory"`,
  },
  {
    id: 'server',
    label: 'Shared server',
    file: 'terminal',
    lang: 'bash',
    code: `# Any node of a cluster, with a read or write token
claude mcp add --transport http memory \\
  https://db.example.com:7474/mcp \\
  --header "Authorization: Bearer $GRAPHDB_TOKEN"`,
  },
  {
    id: 'json',
    label: 'Other apps',
    file: 'mcp.json',
    lang: 'go',
    code: `{
  "mcpServers": {
    "memory": {
      "command": "graphdb-ui",
      "args": ["-mcp-stdio", "-db", "/home/me/agent-memory"]
    }
  }
}`,
  },
]

// Calls and answers as the server gives them, shortened to the shown fields.
const steps = [
  {
    label: 'Remember',
    when: 'Monday',
    says: 'Ada moved billing to Go, by the way.',
    tool: 'remember',
    call: `{"text": "Ada moved billing to Go",
 "about": ["Ada", "Billing"]}`,
    answer: `{"status": "stored"}`,
    lit: ['m2', 'ada', 'billing'],
  },
  {
    label: 'Recall',
    when: 'Friday, new chat',
    says: 'What is billing written in?',
    tool: 'recall',
    call: `{"query": "what is billing written in?"}`,
    answer: `{"text": "Ada moved billing to Go",
 "about": ["Ada", "Billing"]}`,
    lit: ['m2', 'billing'],
  },
  {
    label: 'Query',
    when: 'You, in the console',
    says: 'Everything it knows about Ada',
    tool: 'cypher',
    call: `MATCH (m:Memory)-[:ABOUT]->
      (e:MemoryEntity {name: "Ada"})
RETURN m.text AS memory`,
    answer: `"Ada prefers short stand-ups"
"Ada moved billing to Go"`,
    lit: ['m1', 'm2', 'ada'],
  },
]

const nodes = [
  { id: 'scope', x: 46, y: 75, r: 15, label: 'scope', color: '#a78bfa' },
  { id: 'm1', x: 180, y: 36, r: 13, label: 'short stand-ups', color: '#2dd4f0' },
  { id: 'm2', x: 180, y: 108, r: 13, label: 'billing to Go', color: '#2dd4f0' },
  { id: 'ada', x: 318, y: 36, r: 15, label: 'Ada', color: '#fbbf24' },
  { id: 'billing', x: 318, y: 108, r: 15, label: 'Billing', color: '#fbbf24' },
]
const edges = [
  ['scope', 'm1'],
  ['scope', 'm2'],
  ['m1', 'ada'],
  ['m2', 'ada'],
  ['m2', 'billing'],
]
const at = (id: string) => nodes.find((n) => n.id === id)!

function MemoryGraph({ lit }: { lit: string[] }) {
  return (
    <svg viewBox="0 0 370 150" className="w-full h-auto" role="img" aria-label="Two memories in one scope, linked to the entities Ada and Billing">
      {edges.map(([a, b]) => {
        const on = lit.includes(a) && lit.includes(b)
        return (
          <line
            key={a + b}
            x1={at(a).x} y1={at(a).y} x2={at(b).x} y2={at(b).y}
            stroke={on ? '#2dd4f0' : '#2a2e36'}
            strokeWidth={on ? 1.75 : 1.25}
            className="transition-all duration-300"
          />
        )
      })}
      {nodes.map((n) => (
        <g key={n.id} opacity={lit.includes(n.id) ? 1 : 0.4} className="transition-opacity duration-300">
          <circle cx={n.x} cy={n.y} r={n.r} fill="#0b0d11" />
          <circle cx={n.x} cy={n.y} r={n.r} fill={n.color} fillOpacity=".14" stroke={n.color} strokeWidth="1.5" />
          <circle cx={n.x} cy={n.y} r="4" fill={n.color} />
          <text x={n.x} y={n.y + n.r + 14} textAnchor="middle" fontSize="10.5" className="fill-ink-300 font-mono">{n.label}</text>
        </g>
      ))}
    </svg>
  )
}

function Demo() {
  const [active, setActive] = useState(0)
  const s = steps[active]
  return (
    <div className="panel overflow-hidden">
      <div className="flex items-center gap-1 px-2 h-12 border-b border-white/[0.06] bg-ink-925/60" role="tablist" aria-label="Agent memory, step by step">
        {steps.map((x, i) => (
          <button
            key={x.label}
            role="tab"
            aria-selected={i === active}
            onClick={() => setActive(i)}
            className={`h-8 px-2.5 sm:px-3 rounded-lg text-[13px] font-medium transition-colors ${
              i === active ? 'bg-white/[0.07] text-white' : 'text-ink-400 hover:text-ink-100'
            }`}
          >
            {x.label}
          </button>
        ))}
        <span className="ml-auto pr-2 hidden sm:inline font-mono text-[11.5px] text-ink-500">{s.when}</span>
      </div>

      <div className="px-5 sm:px-6 pt-6 pb-4 border-b border-white/[0.06]">
        <div className="mx-auto max-w-[420px]"><MemoryGraph lit={s.lit} /></div>
      </div>

      <div key={active} className="p-5 sm:p-6 sm:min-h-[272px] animate-[fadein_.25s_ease]">
        <p className="w-fit max-w-full rounded-2xl rounded-bl-md border border-white/[0.07] bg-white/[0.04] px-4 py-2.5 text-[14px] text-ink-100">{s.says}</p>
        <div className="mt-4 font-mono text-[11.5px] text-brand-300">{s.tool}</div>
        <pre className="mt-1.5 overflow-x-auto font-mono text-[12.5px] leading-[1.7] text-ink-200">{highlight(s.call, 'cypher')}</pre>
        <div className="mt-4 font-mono text-[11.5px] text-ink-500">answer</div>
        <pre className="mt-1.5 overflow-x-auto font-mono text-[12.5px] leading-[1.7] text-ink-200">{highlight(s.answer, 'cypher')}</pre>
      </div>
    </div>
  )
}

export default function AgentMemory() {
  return (
    <section id="agents" className="relative py-28 sm:py-36 border-t border-white/[0.06]">
      <div className="container-page grid lg:grid-cols-[minmax(0,1fr)_minmax(0,1fr)] gap-14 items-start">
        <Reveal className="min-w-0">
          <h2 className="h2">
            Give your AI agent a <span className="text-gradient">memory</span>.
          </h2>
          <p className="lede mt-5">
            GoraphDB is a Model Context Protocol server. An agent can store what it learns, find it again in
            the next conversation, and explore your graph with Cypher.
          </p>
          <p className="mt-5 text-[14.5px] leading-relaxed text-ink-400">
            Memories are ordinary nodes and relationships: see them in the console, link them to your own data
            and back them up with everything else. With a read token, an agent cannot change anything.
          </p>
          <div className="mt-9"><CodeTabs tabs={setup} label="Connect an agent" height="" /></div>
          <a href="/docs#ai-agents-mcp" className="mt-7 inline-flex items-center gap-1.5 text-[14.5px] font-medium text-brand-300 hover:text-brand-200 transition-colors">
            Tools and setup in the docs <ArrowRight className="w-3.5 h-3.5" />
          </a>
          <a href="/blog/introducing-goraphdb" className="mt-3 flex w-fit items-center gap-1.5 text-[14.5px] font-medium text-brand-300 hover:text-brand-200 transition-colors">
            Watch an agent use it, and read how it works <ArrowRight className="w-3.5 h-3.5" />
          </a>
        </Reveal>
        <Reveal delay={100} className="min-w-0"><Demo /></Reveal>
      </div>
    </section>
  )
}
