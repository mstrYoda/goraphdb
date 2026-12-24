import { useEffect, useLayoutEffect, useMemo, useRef, useState, type ComponentType } from 'react'
import { createPortal } from 'react-dom'
import { Github, Pencil } from 'lucide-react'
import Nav from '../components/Nav'
import Footer from '../components/Footer'
import { renderDocs, type TocItem } from './render'
import { GITHUB } from '../site'
import RaftFlow from './diagrams/RaftFlow'
import LayerMap from './diagrams/LayerMap'

// Interactive versions of the README's text drawings, by marker name.
const diagrams: Record<string, ComponentType> = { 'raft-flow': RaftFlow, 'layer-map': LayerMap }

function groupToc(toc: TocItem[]) {
  const groups: { item: TocItem; children: TocItem[] }[] = []
  for (const t of toc) {
    if (t.depth === 2) groups.push({ item: t, children: [] })
    else if (groups.length) groups[groups.length - 1].children.push(t)
  }
  return groups
}

export default function Docs() {
  const { html, toc } = useMemo(renderDocs, [])
  const groups = useMemo(() => groupToc(toc), [toc])
  const [active, setActive] = useState<string>(toc[0]?.id ?? '')
  const ref = useRef<HTMLElement>(null)
  const content = useMemo(() => ({ __html: html }), [html])
  const [slots, setSlots] = useState<HTMLElement[]>([])

  useLayoutEffect(() => {
    setSlots([...(ref.current?.querySelectorAll<HTMLElement>('[data-diagram]') ?? [])])
  }, [html])

  // Scroll-spy: highlight the heading closest to the top of the viewport.
  useEffect(() => {
    const els = toc.map((t) => document.getElementById(t.id)).filter(Boolean) as HTMLElement[]
    const onScroll = () => {
      let cur = els[0]?.id
      for (const el of els) {
        if (el.getBoundingClientRect().top < 120) cur = el.id
        else break
      }
      if (cur) setActive(cur)
    }
    onScroll()
    window.addEventListener('scroll', onScroll, { passive: true })
    return () => window.removeEventListener('scroll', onScroll)
  }, [toc])

  // Honour a #hash on first load (content renders after the browser tried).
  useEffect(() => {
    if (!location.hash) return
    const go = () => document.getElementById(decodeURIComponent(location.hash.slice(1)))?.scrollIntoView()
    go()
    document.fonts?.ready.then(go)
  }, [])

  // Copy buttons on code blocks.
  useEffect(() => {
    const root = ref.current
    if (!root) return
    const onClick = async (e: MouseEvent) => {
      const btn = (e.target as HTMLElement).closest('[data-copy]') as HTMLButtonElement | null
      if (!btn) return
      const code = btn.closest('.code')?.querySelector('code')?.textContent ?? ''
      try {
        await navigator.clipboard.writeText(code)
        btn.textContent = 'Copied'
        setTimeout(() => (btn.textContent = 'Copy'), 1500)
      } catch {
        /* clipboard unavailable */
      }
    }
    root.addEventListener('click', onClick)
    return () => root.removeEventListener('click', onClick)
  }, [])

  const activeGroup = groups.find((g) => g.item.id === active || g.children.some((c) => c.id === active))?.item.id

  return (
    <>
      <Nav />
      <div className="relative pt-16">
        <div aria-hidden="true" className="absolute inset-x-0 top-0 h-80 grid-bg [mask-image:radial-gradient(60%_100%_at_50%_0%,black,transparent)]" />
        <div className="relative container-page grid lg:grid-cols-[240px_minmax(0,1fr)] gap-12">
          {/* Sidebar */}
          <aside className="hidden lg:block">
            <nav aria-label="Documentation" className="sticky top-24 max-h-[calc(100vh-7rem)] overflow-y-auto pb-10 pr-2">
              <div className="font-mono text-[11px] uppercase tracking-[0.14em] text-ink-500 mb-3">On this page</div>
              <ul className="space-y-0.5">
                {groups.map((g) => (
                  <li key={g.item.id}>
                    <a
                      href={`#${g.item.id}`}
                      className={`block py-1.5 text-[13.5px] transition-colors ${
                        activeGroup === g.item.id ? 'text-white font-medium' : 'text-ink-400 hover:text-ink-100'
                      }`}
                    >
                      {g.item.text}
                    </a>
                    {activeGroup === g.item.id && g.children.length > 0 && (
                      <ul className="mb-2 ml-0.5 border-l border-white/[0.08]">
                        {g.children.map((c) => (
                          <li key={c.id}>
                            <a
                              href={`#${c.id}`}
                              className={`-ml-px block border-l py-1 pl-3 text-[12.5px] transition-colors ${
                                active === c.id
                                  ? 'border-brand-400 text-brand-200'
                                  : 'border-transparent text-ink-500 hover:text-ink-200'
                              }`}
                            >
                              {c.text}
                            </a>
                          </li>
                        ))}
                      </ul>
                    )}
                  </li>
                ))}
              </ul>
            </nav>
          </aside>

          {/* Content */}
          <main className="min-w-0 pt-12 pb-24">
            <header className="pb-10 mb-2 border-b border-white/[0.06]">
              <p className="eyebrow">Documentation</p>
              <h1 className="mt-4 text-[40px] sm:text-[52px] leading-[1.05] font-semibold tracking-[-0.04em] text-white">
                GoraphDB docs
              </h1>
              <p className="mt-4 max-w-2xl text-[17px] leading-relaxed text-ink-400">
                Everything from <code className="font-mono text-[0.9em] text-brand-200">go get</code> to a
                production Raft cluster: the Go API, Cypher, vector search, transactions, indexes, replication, the HTTP API
                and the management console.
              </p>
              <div className="mt-6 flex flex-wrap gap-2">
                <a href={GITHUB} className="btn-secondary h-9 px-3.5">
                  <Github className="w-4 h-4" /> View on GitHub
                </a>
                <a href={`${GITHUB}/edit/main/README.md`} className="btn-secondary h-9 px-3.5">
                  <Pencil className="w-3.5 h-3.5" /> Edit this page
                </a>
              </div>

              {/* Mobile table of contents */}
              <details className="lg:hidden mt-8 rounded-xl border border-white/[0.08] bg-white/[0.02]">
                <summary className="cursor-pointer px-4 py-3 text-[14px] text-ink-200">On this page</summary>
                <ul className="px-4 pb-3">
                  {groups.map((g) => (
                    <li key={g.item.id}>
                      <a href={`#${g.item.id}`} className="block py-1.5 text-[14px] text-ink-400 hover:text-white">
                        {g.item.text}
                      </a>
                    </li>
                  ))}
                </ul>
              </details>
            </header>

            <article ref={ref} className="doc max-w-3xl" dangerouslySetInnerHTML={content} />
            {slots.map((el) => {
              const Diagram = diagrams[el.dataset.diagram!]
              return Diagram && createPortal(<Diagram />, el, el.dataset.diagram)
            })}
          </main>
        </div>
      </div>
      <Footer />
    </>
  )
}
