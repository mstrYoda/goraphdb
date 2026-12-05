import type { ReactNode } from 'react'
import { useLocation } from 'react-router-dom'
import Sidebar from './Sidebar'

export default function Layout({ children }: { children: ReactNode }) {
  const { pathname } = useLocation()
  return (
    <div className="flex h-screen bg-slate-950 text-slate-200">
      <Sidebar />
      <main className="relative flex-1 overflow-auto">
        {/* Soft brand glow at the top of every page */}
        <div
          aria-hidden="true"
          className="pointer-events-none absolute inset-x-0 top-0 h-64 bg-[radial-gradient(60%_100%_at_50%_0%,rgba(45,212,240,0.06),transparent)]"
        />
        <div key={pathname} className="relative p-6 animate-fade-up">
          {children}
        </div>
      </main>
    </div>
  )
}
