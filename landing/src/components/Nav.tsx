import { useEffect, useState } from 'react'
import { Github, Menu, X, ArrowRight } from 'lucide-react'
import Logo from './Logo'
import { GITHUB } from '../site'

const links = [
  { href: '/#features', label: 'Features' },
  { href: '/#agents', label: 'AI memory' },
  { href: '/#developers', label: 'Developers' },
  { href: '/#architecture', label: 'Architecture' },
  { href: '/#console', label: 'Console' },
  { href: '/#benchmarks', label: 'Benchmarks' },
]

export default function Nav() {
  const [scrolled, setScrolled] = useState(false)
  const [open, setOpen] = useState(false)

  useEffect(() => {
    const on = () => setScrolled(window.scrollY > 8)
    on()
    window.addEventListener('scroll', on, { passive: true })
    return () => window.removeEventListener('scroll', on)
  }, [])

  return (
    <header
      className={`fixed inset-x-0 top-0 z-50 transition-colors duration-200 ${
        scrolled || open ? 'bg-ink-950/75 backdrop-blur-xl border-b border-white/[0.06]' : 'border-b border-transparent'
      }`}
    >
      <nav className="container-page flex h-16 items-center gap-5 xl:gap-8" aria-label="Main">
        <a href="/" className="flex items-center gap-2.5" aria-label="GoraphDB home">
          <Logo size={26} />
          <span className="text-[15px] font-semibold tracking-tight text-white">GoraphDB</span>
        </a>

        <div className="hidden lg:flex items-center gap-1">
          {links.map((l) => (
            <a key={l.href} href={l.href} className="px-2 xl:px-3 py-2 whitespace-nowrap text-sm text-ink-400 hover:text-white transition-colors">
              {l.label}
            </a>
          ))}
        </div>

        <div className="ml-auto hidden lg:flex items-center gap-2">
          <a href="/docs" className="px-2 xl:px-3 py-2 whitespace-nowrap text-sm text-ink-400 hover:text-white transition-colors">
            Docs
          </a>
          <a href="/blog" className="px-2 xl:px-3 py-2 whitespace-nowrap text-sm text-ink-400 hover:text-white transition-colors">
            Blog
          </a>
          <a href={GITHUB} className="btn-secondary h-9 px-3.5" aria-label="GoraphDB on GitHub">
            <Github className="w-4 h-4" />
            <span className="hidden xl:inline">GitHub</span>
          </a>
          <a href="/#get-started" className="btn-primary h-9 px-4 whitespace-nowrap">
            Get started <ArrowRight className="w-3.5 h-3.5" />
          </a>
        </div>

        <button
          className="ml-auto lg:hidden grid place-items-center w-10 h-10 rounded-lg text-ink-300 hover:bg-white/5"
          onClick={() => setOpen(!open)}
          aria-expanded={open}
          aria-label="Toggle menu"
        >
          {open ? <X className="w-5 h-5" /> : <Menu className="w-5 h-5" />}
        </button>
      </nav>

      {open && (
        <div className="lg:hidden container-page pb-5">
          <div className="flex flex-col">
            {[...links, { href: '/docs', label: 'Docs' }, { href: '/blog', label: 'Blog' }].map((l) => (
              <a key={l.href} href={l.href} onClick={() => setOpen(false)} className="py-3 text-[15px] text-ink-300 border-b border-white/5">
                {l.label}
              </a>
            ))}
          </div>
          <div className="mt-4 flex gap-2">
            <a href={GITHUB} className="btn-secondary flex-1">GitHub</a>
            <a href="/#get-started" onClick={() => setOpen(false)} className="btn-primary flex-1">Get started</a>
          </div>
        </div>
      )}
    </header>
  )
}
