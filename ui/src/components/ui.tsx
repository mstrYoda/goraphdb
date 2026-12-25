import { Component, createContext, useCallback, useContext, useEffect, useId, useRef, useState, type ReactNode } from 'react'
import { AlertCircle, CheckCircle2, Lock, X, type LucideIcon } from 'lucide-react'
import type { ApiError } from '../api/client'

export function PageHeader({ title, sub, children }: { title: string; sub?: ReactNode; children?: ReactNode }) {
  return (
    <header className="mb-6 flex flex-wrap items-end justify-between gap-3">
      <div className="min-w-0">
        <h1 className="page-title">{title}</h1>
        {sub && <p className="page-subtitle">{sub}</p>}
      </div>
      {children && <div className="flex flex-wrap items-center gap-2">{children}</div>}
    </header>
  )
}

export function Section({ title, icon: Icon, right, children, className = '' }: { title: ReactNode; icon?: LucideIcon; right?: ReactNode; children: ReactNode; className?: string }) {
  return (
    <section className={`card min-w-0 ${className}`}>
      <div className="card-header gap-3">
        <h2 className="card-title flex items-center gap-2 min-w-0">
          {Icon && <Icon className="w-3.5 h-3.5 text-slate-400 flex-shrink-0" />}
          <span className="truncate">{title}</span>
        </h2>
        {right}
      </div>
      {children}
    </section>
  )
}

export function ErrorBox({ title, error }: { title?: string; error: string }) {
  return (
    <div role="alert" className="flex items-start gap-2.5 rounded-xl border border-red-500/25 bg-red-500/[0.07] px-4 py-3">
      <AlertCircle className="w-4 h-4 mt-0.5 text-red-400 flex-shrink-0" />
      <div className="min-w-0">
        {title && <p className="text-[13px] font-medium text-red-300">{title}</p>}
        <p className="font-mono text-[12px] text-red-300/90 break-words whitespace-pre-wrap">{error}</p>
      </div>
    </div>
  )
}

/** Keeps a failure on one page from taking the console down. */
export class PageBoundary extends Component<{ children: ReactNode }, { error?: Error }> {
  state: { error?: Error } = {}
  static getDerivedStateFromError(error: Error) {
    return { error }
  }
  render() {
    if (!this.state.error) return this.props.children
    return (
      <div className="max-w-xl space-y-3">
        <ErrorBox title="This page failed" error={this.state.error.message} />
        <button className="btn-secondary" onClick={() => window.location.reload()}>Reload</button>
      </div>
    )
  }
}

export function Empty({ icon: Icon, title, children }: { icon: LucideIcon; title: string; children?: ReactNode }) {
  return (
    <div className="grid place-items-center py-12 px-6 text-center">
      <div>
        <div className="mx-auto grid place-items-center w-10 h-10 rounded-xl border border-slate-800 bg-slate-900">
          <Icon className="w-4 h-4 text-slate-400" />
        </div>
        <p className="mt-3 text-sm font-medium text-slate-200">{title}</p>
        {children && <div className="mt-1 text-xs text-slate-500 max-w-sm mx-auto">{children}</div>}
      </div>
    </div>
  )
}

/** What a page shows instead of data: loading, no permission, or the error. */
export function Fallback({ error, loading, what }: { error: ApiError | null; loading: boolean; what: string }) {
  if (error?.status === 403)
    return (
      <Empty icon={Lock} title={`Your token cannot see ${what}`}>
        Sign in with a token that has a higher role. {error.message}
      </Empty>
    )
  if (error) return <div className="p-4"><ErrorBox title={`Could not load ${what}`} error={error.message} /></div>
  if (loading) return <div className="p-4 space-y-2" aria-busy="true">{[0, 1, 2].map((i) => <div key={i} className="h-8 rounded-lg bg-slate-850 animate-pulse" />)}</div>
  return null
}

export function Tabs<T extends string>({ value, onChange, tabs, label }: { value: T; onChange: (v: T) => void; tabs: { id: T; name: ReactNode; disabled?: boolean }[]; label: string }) {
  return (
    <div className="segmented" role="tablist" aria-label={label}>
      {tabs.map((t) => (
        <button key={t.id} role="tab" aria-selected={value === t.id} data-active={value === t.id} disabled={t.disabled} onClick={() => onChange(t.id)} className="disabled:opacity-40 whitespace-nowrap">
          {t.name}
        </button>
      ))}
    </div>
  )
}

/** A modal dialog or, with `side`, a panel at the right. */
export function Dialog({ title, onClose, children, side, wide }: { title: ReactNode; onClose: () => void; children: ReactNode; side?: boolean; wide?: boolean }) {
  const ref = useRef<HTMLDialogElement>(null)
  const id = useId()
  useEffect(() => {
    const d = ref.current!
    if (!d.open) d.showModal()
    // The browser would focus the close button.
    const body = d.querySelector('[data-body]')!
    ;(body.querySelector<HTMLElement>('input, select, textarea') ?? body.querySelector<HTMLElement>('button'))?.focus()
    return () => d.close()
  }, [])
  return (
    <dialog
      ref={ref}
      aria-labelledby={id}
      onCancel={(e) => {
        e.preventDefault()
        onClose()
      }}
      onMouseDown={(e) => e.target === ref.current && onClose()}
      className={`backdrop:bg-black/60 backdrop:backdrop-blur-[2px] bg-transparent p-0 text-slate-200 ${
        side ? 'ml-auto mr-0 my-0 h-dvh max-h-none w-full max-w-xl' : `m-auto w-[calc(100%-32px)] ${wide ? 'max-w-2xl' : 'max-w-md'}`
      }`}
    >
      <div className={`flex flex-col bg-slate-900 border-slate-800 shadow-2xl animate-fade-up ${side ? 'h-full border-l' : 'border rounded-xl max-h-[85dvh]'}`}>
        <div className="flex items-center justify-between gap-3 h-12 px-4 border-b border-slate-800 flex-shrink-0">
          <h2 id={id} className="text-sm font-medium text-white truncate">{title}</h2>
          <button className="icon-btn -mr-1.5" onClick={onClose} aria-label="Close"><X className="w-4 h-4" /></button>
        </div>
        <div data-body className="p-4 overflow-auto min-h-0 flex-1">{children}</div>
      </div>
    </dialog>
  )
}

interface Ask {
  title: string
  body: ReactNode
  action: string
  danger?: boolean
  /** Typing this text enables the button. */
  type?: string
}
interface Ctx {
  confirm: (a: Ask) => Promise<boolean>
  toast: (text: string, bad?: boolean) => void
}
const Feedback = createContext<Ctx>(null!)
export const useFeedback = () => useContext(Feedback)

export function FeedbackProvider({ children }: { children: ReactNode }) {
  const [ask, setAsk] = useState<(Ask & { done: (ok: boolean) => void }) | null>(null)
  const [typed, setTyped] = useState('')
  const [toasts, setToasts] = useState<{ id: number; text: string; bad?: boolean }[]>([])
  const next = useRef(0)
  const confirm = useCallback((a: Ask) => new Promise<boolean>((done) => {
    setTyped('')
    setAsk({ ...a, done })
  }), [])
  const toast = useCallback((text: string, bad?: boolean) => {
    const id = ++next.current
    setToasts((t) => [...t.slice(-3), { id, text, bad }])
    setTimeout(() => setToasts((t) => t.filter((x) => x.id !== id)), bad ? 8000 : 4000)
  }, [])
  const finish = (ok: boolean) => {
    ask?.done(ok)
    setAsk(null)
  }
  return (
    <Feedback.Provider value={{ confirm, toast }}>
      {children}
      {ask && (
        <Dialog title={ask.title} onClose={() => finish(false)}>
          <form onSubmit={(e) => { e.preventDefault(); finish(true) }}>
            <div className="text-[13px] leading-relaxed text-slate-300">{ask.body}</div>
            {ask.type && (
              <label className="block mt-4 text-xs text-slate-400">
                Type <span className="font-mono text-slate-200">{ask.type}</span> to confirm
                <input autoFocus className="input mt-1.5 font-mono" value={typed} onChange={(e) => setTyped(e.target.value)} />
              </label>
            )}
            <div className="mt-5 flex justify-end gap-2">
              <button type="button" className="btn-secondary" onClick={() => finish(false)}>Cancel</button>
              <button autoFocus={!ask.type} disabled={!!ask.type && typed !== ask.type} className={ask.danger ? 'btn bg-red-500 text-white hover:bg-red-400' : 'btn-accent'}>{ask.action}</button>
            </div>
          </form>
        </Dialog>
      )}
      <div className="fixed bottom-4 right-4 z-50 space-y-2 w-[min(360px,calc(100vw-32px))]" aria-live="polite">
        {toasts.map((t) => (
          <div key={t.id} className="flex items-start gap-2.5 px-3.5 py-3 rounded-xl border border-slate-700 bg-slate-850 shadow-2xl text-[13px] animate-fade-up">
            {t.bad ? <AlertCircle className="w-4 h-4 mt-0.5 text-red-400 flex-shrink-0" /> : <CheckCircle2 className="w-4 h-4 mt-0.5 text-emerald-400 flex-shrink-0" />}
            <span className="min-w-0 break-words">{t.text}</span>
          </div>
        ))}
      </div>
    </Feedback.Provider>
  )
}

/** Runs an action, reports the outcome as a toast, and returns whether it worked. */
export function useAction() {
  const { toast } = useFeedback()
  const [busy, setBusy] = useState(false)
  const run = useCallback(async (f: () => Promise<unknown>, ok: string | ((r: any) => string)) => {
    setBusy(true)
    try {
      const r = await f()
      toast(typeof ok === 'string' ? ok : ok(r))
      return true
    } catch (e) {
      toast((e as Error).message, true)
      return false
    } finally {
      setBusy(false)
    }
  }, [toast])
  return { busy, run }
}
