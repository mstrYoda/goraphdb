import { useEffect, useState } from 'react'
import { NavLink } from 'react-router-dom'
import {
  LayoutDashboard,
  Terminal,
  Database,
  Compass,
  Gauge,
  Timer,
  Network,
  BookOpen,
  Github,
} from 'lucide-react'
import Logo from './Logo'
import { api } from '../api/client'
import type { ClusterStatusResponse } from '../types'

const groups = [
  {
    label: 'Develop',
    links: [
      { to: '/query', icon: Terminal, label: 'Query' },
      { to: '/explorer', icon: Compass, label: 'Explorer' },
      { to: '/indexes', icon: Database, label: 'Indexes' },
    ],
  },
  {
    label: 'Operate',
    links: [
      { to: '/dashboard', icon: LayoutDashboard, label: 'Overview' },
      { to: '/cluster', icon: Network, label: 'Cluster' },
      { to: '/monitoring', icon: Gauge, label: 'Metrics' },
      { to: '/slow-queries', icon: Timer, label: 'Slow queries' },
    ],
  },
]

function useNodeStatus() {
  const [status, setStatus] = useState<ClusterStatusResponse | null>(null)
  const [online, setOnline] = useState<boolean | null>(null)

  useEffect(() => {
    let alive = true
    const tick = async () => {
      try {
        const s = await api.getClusterStatus()
        if (!alive) return
        setStatus(s)
        setOnline(true)
      } catch {
        if (alive) setOnline(false)
      }
    }
    tick()
    const t = setInterval(tick, 10_000)
    return () => {
      alive = false
      clearInterval(t)
    }
  }, [])

  return { status, online }
}

export default function Sidebar() {
  const { status, online } = useNodeStatus()

  const role = status?.role || status?.db_role || (status?.mode === 'standalone' ? 'standalone' : '')
  const dot =
    online === null ? 'bg-slate-600' : online ? 'bg-emerald-400' : 'bg-red-400'

  return (
    <aside className="w-60 flex-shrink-0 flex flex-col bg-slate-925 border-r border-slate-800/80">
      {/* Brand */}
      <div className="h-14 flex items-center gap-2.5 px-4 border-b border-slate-800/80">
        <Logo size={26} />
        <div className="leading-tight">
          <div className="text-[14px] font-semibold tracking-tight text-white">GoraphDB</div>
          <div className="text-[11px] text-slate-500">Console</div>
        </div>
      </div>

      {/* Navigation */}
      <nav className="flex-1 overflow-y-auto px-2.5 py-4 space-y-6" aria-label="Primary">
        {groups.map((g) => (
          <div key={g.label}>
            <div className="eyebrow px-2.5 mb-1.5">{g.label}</div>
            <div className="space-y-0.5">
              {g.links.map((link) => (
                <NavLink
                  key={link.to}
                  to={link.to}
                  className={({ isActive }) =>
                    `group relative flex items-center gap-2.5 h-8 px-2.5 rounded-lg text-[13px] transition-colors ${
                      isActive
                        ? 'bg-slate-800/80 text-white'
                        : 'text-slate-400 hover:text-slate-100 hover:bg-slate-850'
                    }`
                  }
                >
                  {({ isActive }) => (
                    <>
                      {isActive && (
                        <span className="absolute -left-2.5 top-1.5 bottom-1.5 w-0.5 rounded-r bg-blue-400" />
                      )}
                      <link.icon
                        className={`w-4 h-4 ${isActive ? 'text-blue-300' : 'text-slate-500 group-hover:text-slate-300'}`}
                        strokeWidth={1.75}
                      />
                      {link.label}
                    </>
                  )}
                </NavLink>
              ))}
            </div>
          </div>
        ))}
      </nav>

      {/* Resources */}
      <div className="px-2.5 pb-2 space-y-0.5">
        <a
          href="https://github.com/mstrYoda/goraphdb#readme"
          target="_blank"
          rel="noreferrer"
          className="flex items-center gap-2.5 h-8 px-2.5 rounded-lg text-[13px] text-slate-400 hover:text-slate-100 hover:bg-slate-850 transition-colors"
        >
          <BookOpen className="w-4 h-4 text-slate-500" strokeWidth={1.75} />
          Documentation
        </a>
        <a
          href="https://github.com/mstrYoda/goraphdb"
          target="_blank"
          rel="noreferrer"
          className="flex items-center gap-2.5 h-8 px-2.5 rounded-lg text-[13px] text-slate-400 hover:text-slate-100 hover:bg-slate-850 transition-colors"
        >
          <Github className="w-4 h-4 text-slate-500" strokeWidth={1.75} />
          GitHub
        </a>
      </div>

      {/* Connection status */}
      <div className="m-2.5 mt-1 p-3 rounded-xl border border-slate-800 bg-slate-900/60">
        <div className="flex items-center gap-2">
          <span className="relative flex w-2 h-2">
            {online && <span className="absolute inset-0 rounded-full bg-emerald-400/60 animate-ping" />}
            <span className={`relative w-2 h-2 rounded-full ${dot}`} />
          </span>
          <span className="text-[12px] font-medium text-slate-200">
            {online === null ? 'Connecting…' : online ? 'Connected' : 'Unreachable'}
          </span>
          {role && (
            <span className="ml-auto badge border-slate-700 text-slate-400 capitalize">{role}</span>
          )}
        </div>
        <div className="mt-1.5 font-mono text-[11px] text-slate-500 truncate">
          {status?.node_id || status?.http_addr || window.location.host}
        </div>
      </div>
    </aside>
  )
}
