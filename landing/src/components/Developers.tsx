import { useState } from 'react'
import { Check } from 'lucide-react'
import Reveal from './Reveal'
import CopyButton from './CopyButton'
import { highlight } from './highlight'

const tabs = [
  {
    id: 'go',
    label: 'Embedded Go',
    file: 'main.go',
    lang: 'go' as const,
    code: `package main

import (
    "context"
    "fmt"

    graphdb "github.com/mstrYoda/goraphdb"
)

func main() {
    db, _ := graphdb.Open("./my.db", graphdb.DefaultOptions())
    defer db.Close()

    alice, _ := db.AddNode(graphdb.Props{"name": "Alice", "age": 30})
    bob, _ := db.AddNode(graphdb.Props{"name": "Bob", "age": 25})
    db.AddEdge(alice, bob, "follows", graphdb.Props{"since": "2024"})

    res, _ := db.Cypher(context.Background(),
        \`MATCH (a {name: "Alice"})-[:follows]->(b) RETURN b.name\`)
    fmt.Println(res.Rows[0]["b.name"]) // Bob
}`,
  },
  {
    id: 'http',
    label: 'HTTP API',
    file: 'terminal',
    lang: 'bash' as const,
    code: `# Start a server with the console on :7474
go run ./cmd/graphdb-ui -db ./data.db -ui ./ui/dist

# Run Cypher over HTTP
curl -s localhost:7474/api/cypher \\
  -d '{"query": "MATCH (n) WHERE n.age > 25 RETURN n.name"}'

# Stream large results as NDJSON, O(1) memory
curl -s localhost:7474/api/cypher/stream \\
  -d '{"query": "MATCH (n) RETURN n"}'

# Prometheus scrape target
curl -s localhost:7474/metrics`,
  },
  {
    id: 'cluster',
    label: 'Raft cluster',
    file: 'terminal',
    lang: 'bash' as const,
    code: `# Three nodes; every write is committed by a majority
P="node1@127.0.0.1:9001@-@http://127.0.0.1:7474,\\
node2@127.0.0.1:9002@-@http://127.0.0.1:7475,\\
node3@127.0.0.1:9003@-@http://127.0.0.1:7476"

go run ./cmd/graphdb-ui -db ./data1 -addr 127.0.0.1:7474 \\
  -node-id node1 -raft-addr 127.0.0.1:9001 -bootstrap -peers "$P"
# …repeat for node2 and node3

# Grow the cluster later: start empty and join any member
go run ./cmd/graphdb-ui -db ./data4 -addr 127.0.0.1:7477 \\
  -node-id node4 -raft-addr 127.0.0.1:9004 -join http://127.0.0.1:7474`,
  },
]

const points = [
  ['One dependency', 'go get and you have a graph database. No sidecar, no JVM, no cluster to stand up for dev.'],
  ['Same engine everywhere', 'The embedded library, the HTTP server and the Raft cluster run identical code paths.'],
  ['Tunable consistency', 'Pick leader, read-your-writes or stale reads per request with a header.'],
  ['Clients hit any node', 'Followers transparently forward writes to the leader.'],
]

export default function Developers() {
  const [active, setActive] = useState(tabs[0].id)
  const tab = tabs.find((t) => t.id === active)!

  return (
    <section id="developers" className="relative py-28 sm:py-36 border-t border-white/[0.06]">
      <div aria-hidden="true" className="absolute inset-x-0 top-0 h-px bg-gradient-to-r from-transparent via-brand-400/40 to-transparent" />
      <div className="container-page grid lg:grid-cols-[minmax(0,5fr)_minmax(0,7fr)] gap-14 items-start">
        <Reveal>
          <p className="eyebrow">For developers</p>
          <h2 className="h2 mt-4">From <span className="text-gradient">go get</span> to a cluster, without a rewrite.</h2>
          <p className="lede mt-5">
            Start in-process for tests and prototypes. Flip on the HTTP server when other services need
            the graph. Add nodes when you need high availability. Your queries stay the same.
          </p>
          <ul className="mt-9 space-y-5">
            {points.map(([t, d]) => (
              <li key={t} className="flex gap-3.5">
                <span className="mt-0.5 grid place-items-center w-5 h-5 rounded-full bg-brand-400/15 ring-1 ring-brand-400/30 flex-shrink-0">
                  <Check className="w-3 h-3 text-brand-300" strokeWidth={2.5} />
                </span>
                <div>
                  <div className="text-[15px] font-medium text-ink-100">{t}</div>
                  <div className="mt-0.5 text-[14px] text-ink-500 leading-relaxed">{d}</div>
                </div>
              </li>
            ))}
          </ul>
        </Reveal>

        <Reveal delay={100} className="min-w-0">
          <div className="panel overflow-hidden">
            <div className="flex items-center gap-1 px-2 h-12 border-b border-white/[0.06] bg-ink-925/60 overflow-x-auto" role="tablist" aria-label="Code examples">
              {tabs.map((t) => (
                <button
                  key={t.id}
                  role="tab"
                  aria-selected={active === t.id}
                  onClick={() => setActive(t.id)}
                  className={`relative h-8 px-2.5 sm:px-3 whitespace-nowrap rounded-lg text-[13px] font-medium transition-colors ${
                    active === t.id ? 'bg-white/[0.07] text-white' : 'text-ink-400 hover:text-ink-100'
                  }`}
                >
                  {t.label}
                </button>
              ))}
              <div className="ml-auto flex items-center gap-2 pr-1">
                <span className="hidden sm:inline font-mono text-[11.5px] text-ink-600">{tab.file}</span>
                <CopyButton text={tab.code} />
              </div>
            </div>
            <pre key={tab.id} className="p-5 sm:p-6 h-[440px] sm:h-[520px] overflow-auto font-mono text-[12.5px] sm:text-[13px] leading-[1.75] text-ink-200 animate-[fadein_.25s_ease]">
              {highlight(tab.code, tab.lang)}
            </pre>
          </div>
        </Reveal>
      </div>
    </section>
  )
}
