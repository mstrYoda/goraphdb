import { useEffect, useMemo, useRef, useState } from 'react'
import { useNavigate } from 'react-router-dom'
import { CornerDownLeft, FileCode2, Hash, LogOut, Search, Tag, type LucideIcon } from 'lucide-react'
import { api } from '../api/client'
import { count } from '../lib/format'
import { useStored } from '../lib/hooks'
import { groups } from '../nav'
import { useSession } from '../session'
import type { Schema } from '../types'

export interface Saved {
  name: string
  query: string
  params: string
}

interface Item {
  group: string
  icon: LucideIcon
  title: string
  hint?: string
  words?: string
  run: () => void
}

export default function CommandPalette({ onClose }: { onClose: () => void }) {
  const go = useNavigate()
  const { who, signOut } = useSession()
  const [q, setQ] = useState('')
  const [sel, setSel] = useState(0)
  const [schema, setSchema] = useState<Schema | null>(null)
  const [saved] = useStored<Saved[]>('goraphdb.saved', [])
  const dialog = useRef<HTMLDialogElement>(null)
  const list = useRef<HTMLDivElement>(null)

  useEffect(() => {
    dialog.current!.showModal()
    api.schema().then(setSchema, () => {})
  }, [])

  const items = useMemo(() => {
    const all: Item[] = []
    const id = q.trim().replace(/^#/, '')
    if (/^\d{1,15}$/.test(id)) all.push({ group: 'Go to', icon: Hash, title: `Node ${id}`, hint: 'Explorer', words: q, run: () => go(`/explorer?node=${id}`) })
    for (const g of groups) for (const l of g.links) all.push({ group: 'Pages', icon: l.icon, title: l.label, words: l.words, run: () => go(l.to) })
    for (const s of saved) all.push({ group: 'Saved queries', icon: FileCode2, title: s.name, hint: s.query.replace(/\s+/g, ' ').slice(0, 60), run: () => go('/query', { state: { query: s.query, params: s.params } }) })
    for (const l of schema?.labels ?? []) all.push({ group: 'Labels', icon: Tag, title: l.name, hint: `${count(l.count)}${l.at_least ? '+' : ''} nodes`, run: () => go(`/explorer?label=${encodeURIComponent(l.name)}`) })
    if (who.auth) all.push({ group: 'Session', icon: LogOut, title: 'Sign out', run: signOut })
    const words = q.toLowerCase().split(/\s+/).filter(Boolean)
    return all.filter((i) => words.every((w) => `${i.title} ${i.words ?? ''} ${i.group}`.toLowerCase().includes(w))).slice(0, 40)
  }, [q, schema, saved, go, who, signOut])

  useEffect(() => setSel(0), [q])
  useEffect(() => {
    list.current?.querySelector('[aria-selected=true]')?.scrollIntoView({ block: 'nearest' })
  }, [sel, items])
  const pick = (i?: Item) => {
    if (!i) return
    onClose()
    i.run()
  }

  return (
    <dialog ref={dialog} aria-label="Search" onCancel={(e) => { e.preventDefault(); onClose() }} onMouseDown={(e) => e.target === dialog.current && onClose()} className="mt-[12vh] mb-auto mx-auto w-[calc(100%-32px)] max-w-xl bg-transparent p-0 text-slate-200 backdrop:bg-black/60 backdrop:backdrop-blur-[2px]">
      <div className="border border-slate-700 rounded-xl bg-slate-900 shadow-2xl overflow-hidden">
        <div className="flex items-center gap-3 px-4 border-b border-slate-800">
          <Search className="w-4 h-4 text-slate-500" />
          <input
            autoFocus
            role="combobox"
            aria-expanded
            aria-controls="palette-list"
            aria-activedescendant={items[sel] ? `palette-${sel}` : undefined}
            aria-label="Search pages, labels, saved queries or a node id"
            placeholder="Pages, labels, saved queries, node id…"
            value={q}
            onChange={(e) => setQ(e.target.value)}
            onKeyDown={(e) => {
              if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
                e.preventDefault()
                if (items.length) setSel((sel + (e.key === 'ArrowDown' ? 1 : items.length - 1)) % items.length)
              } else if (e.key === 'Enter') {
                e.preventDefault()
                pick(items[sel])
              }
            }}
            className="flex-1 h-12 bg-transparent text-sm text-white placeholder:text-slate-500 outline-none focus-visible:ring-0 focus-visible:ring-offset-0"
          />
          <span className="kbd">esc</span>
        </div>
        <div ref={list} id="palette-list" role="listbox" className="max-h-[50vh] overflow-auto p-1.5">
          {items.length === 0 && <p className="px-3 py-6 text-center text-sm text-slate-500">Nothing found</p>}
          {items.map((it, i) => (
            <div key={it.group + it.title + i}>
              {(i === 0 || items[i - 1].group !== it.group) && <div className="eyebrow px-2.5 pt-2.5 pb-1">{it.group}</div>}
              <div id={`palette-${i}`} role="option" aria-selected={i === sel} onMouseMove={() => setSel(i)} onClick={() => pick(it)} className={`flex items-center gap-3 px-2.5 h-9 rounded-lg text-[13px] cursor-pointer ${i === sel ? 'bg-slate-800 text-white' : 'text-slate-300'}`}>
                <it.icon className="w-4 h-4 text-slate-500 flex-shrink-0" strokeWidth={1.75} />
                <span className="truncate">{it.title}</span>
                {it.hint && <span className="ml-auto text-xs text-slate-500 truncate">{it.hint}</span>}
                {i === sel && <CornerDownLeft className={`w-3.5 h-3.5 text-slate-500 flex-shrink-0 ${it.hint ? '' : 'ml-auto'}`} />}
              </div>
            </div>
          ))}
        </div>
      </div>
    </dialog>
  )
}
