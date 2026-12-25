import { useEffect, useState, type ReactNode } from 'react'
import { useLocation } from 'react-router-dom'
import { Menu, Search } from 'lucide-react'
import CommandPalette from './CommandPalette'
import Logo from './Logo'
import Sidebar from './Sidebar'
import { PageBoundary } from './ui'

export const mod = /Mac|iPhone|iPad/.test(navigator.platform) ? '⌘' : 'Ctrl'

export default function Layout({ children }: { children: ReactNode }) {
  const { pathname } = useLocation()
  const [menu, setMenu] = useState(false)
  const [palette, setPalette] = useState(false)

  useEffect(() => setMenu(false), [pathname])
  useEffect(() => {
    const key = (e: KeyboardEvent) => {
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === 'k') {
        e.preventDefault()
        setPalette((p) => !p)
      } else if (e.key === 'Escape') setMenu(false)
    }
    window.addEventListener('keydown', key)
    return () => window.removeEventListener('keydown', key)
  }, [])

  return (
    <div className="flex h-dvh bg-slate-950 text-slate-200">
      <a href="#main" className="sr-only focus:not-sr-only focus:fixed focus:z-50 focus:top-3 focus:left-3 btn-accent">Skip to content</a>
      {menu && <div className="fixed inset-0 z-30 bg-black/60 lg:hidden" onClick={() => setMenu(false)} aria-hidden />}
      <Sidebar open={menu} onSearch={() => { setMenu(false); setPalette(true) }} />
      <div className="flex-1 min-w-0 flex flex-col">
        <div className="lg:hidden flex items-center gap-2 h-14 px-3 border-b border-slate-800/80 bg-slate-925 flex-shrink-0">
          <button className="icon-btn w-10 h-10" onClick={() => setMenu(true)} aria-label="Open menu" aria-expanded={menu}><Menu className="w-5 h-5" /></button>
          <Logo size={22} />
          <span className="text-sm font-semibold text-white">GoraphDB</span>
          <button className="icon-btn w-10 h-10 ml-auto" onClick={() => setPalette(true)} aria-label="Search"><Search className="w-4 h-4" /></button>
        </div>
        <main id="main" tabIndex={-1} className="relative flex-1 min-h-0 overflow-auto outline-none">
          <div aria-hidden className="pointer-events-none absolute inset-x-0 top-0 h-64 bg-[radial-gradient(60%_100%_at_50%_0%,rgba(45,212,240,0.06),transparent)]" />
          <div key={pathname} className="relative p-4 sm:p-6 min-h-full animate-fade-up"><PageBoundary>{children}</PageBoundary></div>
        </main>
      </div>
      {palette && <CommandPalette onClose={() => setPalette(false)} />}
    </div>
  )
}
