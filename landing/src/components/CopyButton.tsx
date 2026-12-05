import { useState } from 'react'
import { Check, Copy } from 'lucide-react'

export default function CopyButton({ text, className = '' }: { text: string; className?: string }) {
  const [done, setDone] = useState(false)
  return (
    <button
      type="button"
      onClick={async () => {
        try {
          await navigator.clipboard.writeText(text)
          setDone(true)
          setTimeout(() => setDone(false), 1600)
        } catch {
          /* clipboard unavailable */
        }
      }}
      className={`grid place-items-center w-8 h-8 rounded-lg text-ink-400 hover:text-white hover:bg-white/[0.06] transition-colors ${className}`}
      aria-label={done ? 'Copied' : 'Copy to clipboard'}
    >
      {done ? <Check className="w-4 h-4 text-emerald-400" /> : <Copy className="w-4 h-4" />}
      <span className="sr-only" aria-live="polite">{done ? 'Copied' : ''}</span>
    </button>
  )
}
