import { NavLink } from 'react-router-dom'
import { BookOpen, LogOut, Search } from 'lucide-react'
import { groups } from '../nav'
import { useSession } from '../session'
import { mod } from './Layout'
import Logo from './Logo'

export default function Sidebar({ open, onSearch }: { open: boolean; onSearch: () => void }) {
  const { status, online, who, signOut } = useSession()
  return (
    <aside className={`w-60 flex-shrink-0 flex flex-col bg-slate-925 border-r border-slate-800/80 max-lg:fixed max-lg:inset-y-0 max-lg:left-0 max-lg:z-40 transition-transform duration-200 ${open ? '' : 'max-lg:-translate-x-full max-lg:invisible'}`}>
      <div className="h-14 flex items-center gap-2.5 px-4 border-b border-slate-800/80 flex-shrink-0">
        <Logo size={26} />
        <div className="leading-tight">
          <div className="text-[14px] font-semibold tracking-tight text-white">GoraphDB</div>
          <div className="text-[11px] text-slate-500">Console</div>
        </div>
      </div>

      <div className="px-2.5 pt-3">
        <button onClick={onSearch} className="flex items-center gap-2 w-full h-8 px-2.5 rounded-lg border border-slate-800 bg-slate-900/60 text-[13px] text-slate-500 hover:text-slate-300 hover:border-slate-700 transition-colors">
          <Search className="w-3.5 h-3.5" /> Search
          <span className="ml-auto kbd">{mod} K</span>
        </button>
      </div>

      <nav className="flex-1 overflow-y-auto px-2.5 py-4 space-y-5" aria-label="Primary">
        {groups.map((g) => (
          <div key={g.label}>
            <div className="eyebrow px-2.5 mb-1.5">{g.label}</div>
            <div className="space-y-0.5">
              {g.links.map((link) => (
                <NavLink key={link.to} to={link.to} className={({ isActive }) => `group relative flex items-center gap-2.5 h-8 max-lg:h-10 px-2.5 rounded-lg text-[13px] transition-colors ${isActive ? 'bg-slate-800/80 text-white' : 'text-slate-400 hover:text-slate-100 hover:bg-slate-850'}`}>
                  {({ isActive }) => (
                    <>
                      {isActive && <span className="absolute -left-2.5 top-1.5 bottom-1.5 w-0.5 rounded-r bg-blue-400" />}
                      <link.icon className={`w-4 h-4 ${isActive ? 'text-blue-300' : 'text-slate-500 group-hover:text-slate-300'}`} strokeWidth={1.75} />
                      {link.label}
                    </>
                  )}
                </NavLink>
              ))}
            </div>
          </div>
        ))}
      </nav>

      <div className="px-2.5 pb-2">
        <a href="https://goraphdb.com/docs" target="_blank" rel="noreferrer" className="flex items-center gap-2.5 h-8 px-2.5 rounded-lg text-[13px] text-slate-400 hover:text-slate-100 hover:bg-slate-850 transition-colors">
          <BookOpen className="w-4 h-4 text-slate-500" strokeWidth={1.75} /> Documentation
        </a>
      </div>

      <div className="m-2.5 mt-0 p-3 rounded-xl border border-slate-800 bg-slate-900/60">
        <div className="flex items-center gap-2">
          <span className={`w-2 h-2 rounded-full ${online === null ? 'bg-slate-600' : online ? 'bg-emerald-400' : 'bg-red-400'}`} />
          <span className="text-[12px] font-medium text-slate-200" role="status">{online === null ? 'Connecting…' : online ? 'Connected' : 'Unreachable'}</span>
          {status && <span className="ml-auto badge border-slate-700 text-slate-400 capitalize">{status.mode === 'standalone' ? 'standalone' : status.role}</span>}
        </div>
        <div className="mt-1.5 font-mono text-[11px] text-slate-500 truncate">{status?.node_id || window.location.host}</div>
        {who.auth && (
          <div className="mt-2.5 pt-2.5 border-t border-slate-800 flex items-center gap-2">
            <div className="min-w-0 text-[12px]">
              <div className="text-slate-200 truncate">{who.name}</div>
              <div className="text-[11px] text-slate-500 capitalize">{who.role} access</div>
            </div>
            <button onClick={signOut} className="icon-btn ml-auto w-7 h-7" aria-label="Sign out" title="Sign out"><LogOut className="w-3.5 h-3.5" /></button>
          </div>
        )}
      </div>
    </aside>
  )
}
