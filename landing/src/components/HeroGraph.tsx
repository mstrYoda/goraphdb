// Decorative, animated graph used as the hero "product shot" backdrop.
// Pure SVG + SMIL so it costs nothing at runtime and degrades to static.

type N = { id: string; x: number; y: number; r: number; kind: 'user' | 'repo' | 'org'; label?: string }

const nodes: N[] = [
  { id: 'ada', x: 560, y: 210, r: 15, kind: 'user', label: 'Ada' },
  { id: 'lin', x: 700, y: 120, r: 11, kind: 'user', label: 'Linus' },
  { id: 'grace', x: 735, y: 285, r: 12, kind: 'user', label: 'Grace' },
  { id: 'ken', x: 420, y: 120, r: 10, kind: 'user', label: 'Ken' },
  { id: 'rob', x: 400, y: 300, r: 11, kind: 'user', label: 'Rob' },
  { id: 'go', x: 880, y: 190, r: 18, kind: 'repo', label: 'golang/go' },
  { id: 'bolt', x: 255, y: 210, r: 14, kind: 'repo', label: 'etcd-io/bbolt' },
  { id: 'raft', x: 610, y: 380, r: 13, kind: 'repo', label: 'hashicorp/raft' },
  { id: 'org1', x: 1010, y: 90, r: 9, kind: 'org' },
  { id: 'org2', x: 1020, y: 320, r: 8, kind: 'org' },
  { id: 'o3', x: 120, y: 110, r: 7, kind: 'org' },
  { id: 'o4', x: 110, y: 330, r: 8, kind: 'org' },
  { id: 'u5', x: 860, y: 400, r: 7, kind: 'user' },
  { id: 'u6', x: 300, y: 405, r: 7, kind: 'user' },
  { id: 'u7', x: 830, y: 40, r: 6, kind: 'user' },
  { id: 'u8', x: 270, y: 40, r: 6, kind: 'user' },
]

const edges: [string, string][] = [
  ['ada', 'lin'], ['ada', 'grace'], ['ada', 'ken'], ['ada', 'rob'], ['lin', 'go'], ['grace', 'go'],
  ['ken', 'bolt'], ['rob', 'bolt'], ['grace', 'raft'], ['ada', 'raft'], ['go', 'org1'], ['go', 'org2'],
  ['bolt', 'o3'], ['bolt', 'o4'], ['raft', 'u5'], ['raft', 'u6'], ['lin', 'u7'], ['ken', 'u8'], ['grace', 'u5'],
  ['rob', 'u6'], ['lin', 'org1'],
]

// The "query result" path that is highlighted and animated.
const hot = new Set(['ada>lin', 'lin>go', 'ada>grace', 'grace>go'])

const color = { user: '#2dd4f0', repo: '#a78bfa', org: '#5b616d' }

export default function HeroGraph() {
  const by = Object.fromEntries(nodes.map((n) => [n.id, n]))
  return (
    <svg viewBox="0 0 1120 450" className="w-full h-full" role="img" aria-label="Animated property graph">
      <defs>
        <linearGradient id="hot" x1="0" x2="1">
          <stop offset="0" stopColor="#2dd4f0" />
          <stop offset="1" stopColor="#a78bfa" />
        </linearGradient>
        <radialGradient id="halo">
          <stop offset="0" stopColor="#2dd4f0" stopOpacity=".35" />
          <stop offset="1" stopColor="#2dd4f0" stopOpacity="0" />
        </radialGradient>
        <filter id="blur"><feGaussianBlur stdDeviation="6" /></filter>
      </defs>

      {/* edges */}
      {edges.map(([a, b]) => {
        const A = by[a], B = by[b]
        const isHot = hot.has(`${a}>${b}`)
        const d = `M${A.x},${A.y} L${B.x},${B.y}`
        return (
          <g key={a + b}>
            <path d={d} stroke={isHot ? 'url(#hot)' : '#2a2e36'} strokeWidth={isHot ? 1.75 : 1} fill="none" />
            {isHot && (
              <path d={d} stroke="url(#hot)" strokeWidth="1.75" fill="none" strokeDasharray="4 16" className="animate-dash" opacity=".9" />
            )}
            {isHot && (
              <circle r="2.6" fill="#e0fbff">
                <animateMotion dur={`${2.2 + (A.x % 7) / 5}s`} repeatCount="indefinite" path={d} />
              </circle>
            )}
          </g>
        )
      })}

      {/* nodes */}
      {nodes.map((n) => {
        const c = color[n.kind]
        const isRoot = n.id === 'ada'
        return (
          <g key={n.id}>
            {isRoot && <circle cx={n.x} cy={n.y} r={n.r * 3.2} fill="url(#halo)" />}
            {isRoot && (
              <circle cx={n.x} cy={n.y} r={n.r + 6} fill="none" stroke="#2dd4f0" strokeOpacity=".5">
                <animate attributeName="r" values={`${n.r + 4};${n.r + 14};${n.r + 4}`} dur="3s" repeatCount="indefinite" />
                <animate attributeName="stroke-opacity" values=".5;0;.5" dur="3s" repeatCount="indefinite" />
              </circle>
            )}
            <circle cx={n.x} cy={n.y} r={n.r} fill={c} fillOpacity={n.kind === 'org' ? 0.12 : 0.16} stroke={c} strokeOpacity={n.kind === 'org' ? 0.5 : 0.9} strokeWidth="1.5" />
            <circle cx={n.x} cy={n.y} r={n.r * 0.32} fill={c} opacity={n.kind === 'org' ? 0.5 : 1} />
            {n.label && (
              <text x={n.x} y={n.y + n.r + 16} textAnchor="middle" className="fill-ink-300 font-mono" fontSize="11">
                {n.label}
              </text>
            )}
          </g>
        )
      })}
    </svg>
  )
}
