import { useState } from 'react'
import CopyButton from './CopyButton'
import { highlight, type Lang } from './highlight'

export type CodeTab = { id: string; label: string; file: string; lang: Lang; code: string }

/** Code panel with one tab per example. */
export default function CodeTabs({
  tabs,
  label,
  height = 'h-[440px] sm:h-[520px]',
}: {
  tabs: CodeTab[]
  label: string
  height?: string
}) {
  const [active, setActive] = useState(tabs[0].id)
  const tab = tabs.find((t) => t.id === active)!

  return (
    <div className="panel overflow-hidden">
      <div className="flex items-center gap-1 px-2 h-12 border-b border-white/[0.06] bg-ink-925/60 overflow-x-auto" role="tablist" aria-label={label}>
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
      <pre key={tab.id} className={`p-5 sm:p-6 ${height} overflow-auto font-mono text-[12.5px] sm:text-[13px] leading-[1.75] text-ink-200 animate-[fadein_.25s_ease]`}>
        {highlight(tab.code, tab.lang)}
      </pre>
    </div>
  )
}
