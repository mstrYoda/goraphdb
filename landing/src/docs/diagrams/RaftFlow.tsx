import { useEffect, useRef, useState } from 'react'
import { DiagramFrame, reducedMotion, usePlayer } from './player'

type Id = 'n1' | 'n2' | 'n3'
type Stop = Id | 'client'
type Role = 'leader' | 'follower' | 'candidate' | 'offline'
/** log: entries stored, commit: entries known committed, db: entries applied. */
type NodeState = { role: Role; log: number; commit: number; db: number }
type Kind = 'write' | 'log' | 'ack' | 'vote'
type Step = {
  title: string
  text: string
  nodes: Record<Id, NodeState>
  packets?: { path: Stop[]; kind: Kind }[]
}

const n = (role: Role, log: number, commit = log, db = commit): NodeState => ({ role, log, commit, db })

const scenarios: { id: string; label: string; steps: Step[] }[] = [
  {
    id: 'write',
    label: 'A write',
    steps: [
      {
        title: 'A client writes to any node',
        text: 'Clients do not need to know who the leader is. Here the request reaches n2, a follower.',
        nodes: { n1: n('leader', 4), n2: n('follower', 4), n3: n('follower', 4) },
        packets: [{ path: ['client', 'n2'], kind: 'write' }],
      },
      {
        title: 'The follower forwards it to the leader',
        text: 'n2 passes the request to n1 over HTTP and keeps the client connection open.',
        nodes: { n1: n('leader', 4), n2: n('follower', 4), n3: n('follower', 4) },
        packets: [{ path: ['n2', 'n1'], kind: 'write' }],
      },
      {
        title: 'The leader logs and replicates one command',
        text: 'The leader turns the request into a single command, entry 5, and sends it to the Raft log of every node. It is not committed yet.',
        nodes: { n1: n('leader', 5, 4), n2: n('follower', 4), n3: n('follower', 4) },
        packets: [
          { path: ['n1', 'n2'], kind: 'log' },
          { path: ['n1', 'n3'], kind: 'log' },
        ],
      },
      {
        title: 'A majority stored it: committed',
        text: 'Followers confirm once the entry is in their log. Two of three copies are enough, so the leader never waits for the slowest node.',
        nodes: { n1: n('leader', 5, 5, 4), n2: n('follower', 5, 4), n3: n('follower', 5, 4) },
        packets: [
          { path: ['n2', 'n1'], kind: 'ack' },
          { path: ['n3', 'n1'], kind: 'ack' },
        ],
      },
      {
        title: 'Every node applies it to its own graph',
        text: 'The same entries in the same order give every node the same data. The entry number is saved in the same bbolt transaction, so nothing is applied twice after a crash.',
        nodes: { n1: n('leader', 5), n2: n('follower', 5), n3: n('follower', 5) },
      },
      {
        title: 'The client gets its answer',
        text: 'The leader replies once it applied the entry itself. The X-Graphdb-Index header tells the client which entry holds its write.',
        nodes: { n1: n('leader', 5), n2: n('follower', 5), n3: n('follower', 5) },
        packets: [{ path: ['n1', 'n2', 'client'], kind: 'ack' }],
      },
    ],
  },
  {
    id: 'follower-down',
    label: 'A follower is down',
    steps: [
      {
        title: 'n3 is offline, writes continue',
        text: 'Two of three nodes are still a majority. This time the client talks to the leader directly.',
        nodes: { n1: n('leader', 5), n2: n('follower', 5), n3: n('offline', 5) },
        packets: [{ path: ['client', 'n1'], kind: 'write' }],
      },
      {
        title: 'The entry goes to the nodes that are up',
        text: 'n2 receives entry 6. The leader keeps retrying n3 in the background.',
        nodes: { n1: n('leader', 6, 5), n2: n('follower', 5), n3: n('offline', 5) },
        packets: [{ path: ['n1', 'n2'], kind: 'log' }],
      },
      {
        title: 'n1 and n2 have it: committed',
        text: 'The leader applies the entry and answers the client. With only one node left there would be no majority, and writes would stop instead of being lost.',
        nodes: { n1: n('leader', 6), n2: n('follower', 6), n3: n('offline', 5) },
        packets: [{ path: ['n1', 'client'], kind: 'ack' }],
      },
      {
        title: 'n3 comes back and catches up',
        text: 'The leader sends the entries it missed. A node that is too far behind gets a snapshot of the database first, then the rest of the log.',
        nodes: { n1: n('leader', 6), n2: n('follower', 6), n3: n('follower', 5) },
        packets: [{ path: ['n1', 'n3'], kind: 'log' }],
      },
      {
        title: 'All three nodes match again',
        text: 'No manual repair: n3 applied entry 6 and holds the same graph as the others.',
        nodes: { n1: n('leader', 6), n2: n('follower', 6), n3: n('follower', 6) },
      },
    ],
  },
  {
    id: 'leader-fails',
    label: 'The leader fails',
    steps: [
      {
        title: 'Entry 5 is acknowledged',
        text: 'n1 and n2 stored it, which is a majority, so the client has its answer. n3 is a moment behind.',
        nodes: { n1: n('leader', 5), n2: n('follower', 5), n3: n('follower', 4) },
        packets: [{ path: ['n1', 'client'], kind: 'ack' }],
      },
      {
        title: 'The leader crashes',
        text: 'Heartbeats from n1 stop. The other two notice that they have no leader.',
        nodes: { n1: n('offline', 5), n2: n('follower', 5), n3: n('follower', 4) },
      },
      {
        title: 'n2 asks for votes',
        text: 'A node only votes for a candidate whose log is at least as complete as its own. n3 lacks entry 5, so it cannot win; n2 can.',
        nodes: { n1: n('offline', 5), n2: n('candidate', 5), n3: n('follower', 4) },
        packets: [{ path: ['n2', 'n3'], kind: 'vote' }],
      },
      {
        title: 'n2 leads, and entry 5 is still there',
        text: 'With two of three votes n2 becomes the leader. It brings n3 up to date, so the acknowledged write survived the crash.',
        nodes: { n1: n('offline', 5), n2: n('leader', 5), n3: n('follower', 4) },
        packets: [{ path: ['n2', 'n3'], kind: 'log' }],
      },
      {
        title: 'Writes continue',
        text: 'The client writes to n2, and n2 with n3 is a majority again.',
        nodes: { n1: n('offline', 5), n2: n('leader', 6, 5), n3: n('follower', 5) },
        packets: [
          { path: ['client', 'n2'], kind: 'write' },
          { path: ['n2', 'n3'], kind: 'log' },
        ],
      },
      {
        title: 'n1 returns as a follower',
        text: 'It accepts the new leader, receives entry 6 and is part of the cluster again.',
        nodes: { n1: n('follower', 5), n2: n('leader', 6), n3: n('follower', 6) },
        packets: [{ path: ['n2', 'n1'], kind: 'log' }],
      },
    ],
  },
]

const kinds: Record<Kind, { color: string; label: string }> = {
  write: { color: '#a78bfa', label: 'client write' },
  log: { color: '#fbbf24', label: 'log entry' },
  ack: { color: '#34d399', label: 'confirmation' },
  vote: { color: '#f0abfc', label: 'vote request' },
}

const roles: Record<Role, { stroke: string; fill: string; text: string }> = {
  leader: { stroke: '#fbbf24', fill: '#fbbf24', text: '#fde68a' },
  follower: { stroke: '#2dd4f0', fill: '#2dd4f0', text: '#67e3f9' },
  candidate: { stroke: '#f0abfc', fill: '#f0abfc', text: '#f5d0fe' },
  offline: { stroke: '#363a43', fill: '#131519', text: '#7a808d' },
}

const SLOTS = [3, 4, 5, 6]

type Box = { x: number; y: number; w: number; h: number }
type Layout = { w: number; h: number; at: Record<Stop, Box> }

// x and y are the box centres.
const wide: Layout = {
  w: 720,
  h: 400,
  at: {
    client: { x: 92, y: 88, w: 112, h: 52 },
    n1: { x: 400, y: 88, w: 208, h: 124 },
    n2: { x: 176, y: 306, w: 208, h: 124 },
    n3: { x: 594, y: 306, w: 208, h: 124 },
  },
}
const narrow: Layout = {
  w: 350,
  h: 384,
  at: {
    client: { x: 47, y: 82, w: 76, h: 46 },
    n1: { x: 272, y: 82, w: 148, h: 122 },
    n2: { x: 78, y: 300, w: 148, h: 122 },
    n3: { x: 272, y: 300, w: 148, h: 122 },
  },
}

/** Where the straight line from a to b leaves box a. */
function edge(a: Box, b: Box) {
  const dx = b.x - a.x
  const dy = b.y - a.y
  const k = Math.min(dx ? a.w / 2 / Math.abs(dx) : Infinity, dy ? a.h / 2 / Math.abs(dy) : Infinity)
  return [a.x + dx * k, a.y + dy * k]
}

/** Client and n2 are stacked, so their line is drawn vertically. */
function ends(l: Layout, from: Stop, to: Stop) {
  const a = l.at[from]
  const b = l.at[to]
  if ((from === 'client' && to === 'n2') || (from === 'n2' && to === 'client')) {
    const x = l.at.client.x
    return [edge({ ...a, x }, { ...b, x }), edge({ ...b, x }, { ...a, x })]
  }
  return [edge(a, b), edge(b, a)]
}

const line = (l: Layout, from: Stop, to: Stop) => {
  const [[x1, y1], [x2, y2]] = ends(l, from, to)
  return `M${x1},${y1} L${x2},${y2}`
}

const links: [Stop, Stop][] = [
  ['client', 'n1'],
  ['client', 'n2'],
  ['n1', 'n2'],
  ['n1', 'n3'],
  ['n2', 'n3'],
]

function NodeCard({ id, box, s }: { id: Id; box: Box; s: NodeState }) {
  const r = roles[s.role]
  const off = s.role === 'offline'
  const x = box.x - box.w / 2
  const y = box.y - box.h / 2
  const gap = 5
  const cell = (box.w - 28 - gap * (SLOTS.length - 1)) / SLOTS.length
  return (
    <g style={{ opacity: off ? 0.55 : 1, transition: 'opacity .4s' }}>
      <rect x={x} y={y} width={box.w} height={box.h} rx="14" fill="#0e1013" />
      <rect
        x={x}
        y={y}
        width={box.w}
        height={box.h}
        rx="14"
        fill={r.fill}
        fillOpacity=".05"
        stroke={r.stroke}
        strokeOpacity={off ? 1 : 0.45}
        strokeDasharray={off ? '4 4' : undefined}
        style={{ transition: 'stroke .4s, fill .4s' }}
      />
      <circle cx={x + 19} cy={y + 21} r="4" fill={off ? '#5b616d' : r.stroke} />
      <text x={x + 30} y={y + 25.5} fontSize="13" fill="#eceef2" className="font-mono">{id}</text>
      <text x={x + box.w - 14} y={y + 25.5} fontSize="12" textAnchor="end" fill={r.text}>{s.role}</text>

      <text x={x + 14} y={y + 49} fontSize="10.5" fill="#7a808d" className="font-mono">raft log</text>
      {SLOTS.map((e, i) => {
        const stored = e <= s.log
        const committed = e <= s.commit
        const cx = x + 14 + i * (cell + gap)
        return (
          <g key={e}>
            <rect
              x={cx}
              y={y + 56}
              width={cell}
              height="24"
              rx="6"
              fill={!stored ? 'transparent' : committed ? '#2dd4f0' : '#fbbf24'}
              fillOpacity={committed ? 0.18 : 0.14}
              stroke={!stored ? '#23262d' : committed ? '#2dd4f0' : '#fbbf24'}
              strokeOpacity={stored ? 0.7 : 1}
              strokeDasharray={stored && !committed ? '3 3' : undefined}
              style={{ transition: 'fill .4s, stroke .4s' }}
            />
            {stored && (
              <text x={cx + cell / 2} y={y + 72} fontSize="11.5" textAnchor="middle" fill={committed ? '#a5f0fc' : '#fde68a'} className="font-mono">
                {e}
              </text>
            )}
          </g>
        )
      })}

      <text x={x + 14} y={y + 105} fontSize="10.5" fill="#7a808d" className="font-mono">graph</text>
      <text x={x + box.w - 14} y={y + 105} fontSize="11.5" textAnchor="end" fill={off ? '#7a808d' : '#6ee7b7'} className="font-mono">
        applied to {s.db}
      </text>
    </g>
  )
}

export default function RaftFlow() {
  const [active, setActive] = useState(scenarios[0].id)
  const { steps } = scenarios.find((s) => s.id === active)!
  const player = usePlayer(steps.length, 5200)
  const s = steps[Math.min(player.step, steps.length - 1)]
  const still = reducedMotion()

  // Text must stay readable on phones, so the drawing has two layouts.
  const box = useRef<HTMLDivElement>(null)
  const [small, setSmall] = useState(() => window.innerWidth < 620)
  useEffect(() => {
    const el = box.current
    if (!el) return
    const ro = new ResizeObserver(([e]) => setSmall(e.contentRect.width < 560))
    ro.observe(el)
    return () => ro.disconnect()
  }, [])
  const l = small ? narrow : wide
  const c = l.at.client
  const used = [...new Set(steps.flatMap((x) => x.packets ?? []).map((p) => p.kind))]

  return (
    <DiagramFrame
      label="How a write is replicated in a three node cluster"
      scenarios={scenarios}
      active={active}
      onScenario={(id) => {
        setActive(id)
        player.restart()
      }}
      player={player}
      steps={steps}
    >
      <div ref={box} className="relative p-2 sm:p-4">
        <div aria-hidden="true" className="absolute inset-0 [background-image:radial-gradient(rgba(255,255,255,0.05)_1px,transparent_1px)] [background-size:20px_20px]" />
        <svg viewBox={`0 0 ${l.w} ${l.h}`} className="relative block w-full h-auto" aria-hidden="true">
          {links.map(([a, b]) => (
            <path key={a + b} d={line(l, a, b)} stroke="#23262d" strokeWidth="1.5" />
          ))}

          {s.packets?.map((p) => {
            const color = kinds[p.kind].color
            const hops = p.path.slice(1).map((to, i) => [p.path[i], to] as [Stop, Stop])
            return hops.map(([a, b], i) => {
              const d = line(l, a, b)
              const [, [ex, ey]] = ends(l, a, b)
              return (
                <g key={`${active}-${player.step}-${small}-${a}-${b}`}>
                  <path d={d} stroke={color} strokeOpacity=".55" strokeWidth="1.5" strokeDasharray="4 6" className={still ? '' : 'animate-dash'} />
                  {still ? (
                    <circle cx={ex} cy={ey} r="4.5" fill={color} />
                  ) : (
                    [0, 0.7].map((delay) => (
                      <circle key={delay} r="4.5" fill={color} opacity="0">
                        <animateMotion dur="1.4s" begin={`${delay + i * 0.35}s`} repeatCount="indefinite" path={d} />
                        <animate attributeName="opacity" values="0;1;1;0" keyTimes="0;.12;.85;1" dur="1.4s" begin={`${delay + i * 0.35}s`} repeatCount="indefinite" />
                      </circle>
                    ))
                  )}
                </g>
              )
            })
          })}

          <rect x={c.x - c.w / 2} y={c.y - c.h / 2} width={c.w} height={c.h} rx="12" fill="#131519" stroke="#a78bfa" strokeOpacity=".45" />
          <text x={c.x} y={c.y + 4.5} fontSize="13" textAnchor="middle" fill="#eceef2">Client</text>

          {(['n1', 'n2', 'n3'] as Id[]).map((id) => (
            <NodeCard key={id} id={id} box={l.at[id]} s={s.nodes[id]} />
          ))}
        </svg>

        <div className="relative mt-3 flex flex-wrap gap-x-4 gap-y-1.5 px-1 text-[12px] text-ink-500">
          {used.map((k) => (
            <span key={k} className="inline-flex items-center gap-1.5">
              <span className="w-2 h-2 rounded-full" style={{ background: kinds[k].color }} /> {kinds[k].label}
            </span>
          ))}
          <span className="inline-flex items-center gap-1.5">
            <span className="w-3 h-2.5 rounded-[3px] border border-dashed border-amber-400" /> stored, not committed
          </span>
          <span className="inline-flex items-center gap-1.5">
            <span className="w-3 h-2.5 rounded-[3px] border border-brand-400 bg-brand-400/20" /> committed
          </span>
        </div>
      </div>
    </DiagramFrame>
  )
}
