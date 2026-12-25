import { createContext, useCallback, useContext, useEffect, useMemo, useState, type FormEvent, type ReactNode } from 'react'
import { KeyRound, Loader2, ServerOff } from 'lucide-react'
import { api, session, type ApiError } from './api/client'
import Logo from './components/Logo'
import { usePoll, useStored } from './lib/hooks'
import type { NodeStatus, Role, WhoAmI } from './types'

const RANK: Record<Role, number> = { read: 0, write: 1, admin: 2 }

interface Ctx {
  who: WhoAmI
  can: (r: Role) => boolean
  signOut: () => void
  status: NodeStatus | null
  online: boolean | null
  /** Member whose monitoring data is shown; undefined = the connected one. */
  node?: string
  setNode: (id?: string) => void
  members: string[]
}
const SessionContext = createContext<Ctx>(null!)
export const useSession = () => useContext(SessionContext)

/** Shows the console once the server accepts the visitor. */
export function SessionGate({ children }: { children: ReactNode }) {
  const [who, setWho] = useState<WhoAmI | null>(null)
  const [state, setState] = useState<'loading' | 'login' | 'offline' | 'in'>('loading')
  const [message, setMessage] = useState('')

  const check = useCallback(async () => {
    try {
      setWho(await api.whoami())
      setState('in')
      setMessage('')
    } catch (e) {
      const { status, message } = e as ApiError
      if (status === 401) {
        setMessage(session.hasToken() ? 'The server does not accept this token.' : '')
        session.set('')
        setState('login')
      } else {
        setMessage(message)
        setState('offline')
      }
    }
  }, [])

  useEffect(() => {
    session.onRefused(() => {
      session.set('')
      setMessage('The token is no longer valid. Sign in again.')
      setState('login')
    })
    check()
  }, [check])

  if (state === 'in' && who)
    return (
      <Connected who={who} signOut={() => { session.set(''); setMessage(''); setState('login') }}>
        {children}
      </Connected>
    )
  return (
    <main className="relative min-h-dvh grid place-items-center bg-slate-950 text-slate-200 p-5">
      <div aria-hidden className="pointer-events-none absolute inset-x-0 top-0 h-80 bg-[radial-gradient(50%_100%_at_50%_0%,rgba(45,212,240,0.10),transparent)]" />
      <div className="relative w-full max-w-sm">
        <div className="flex flex-col items-center text-center mb-6">
          <Logo size={44} />
          <h1 className="mt-4 text-xl font-semibold tracking-tight text-white">GoraphDB Console</h1>
        </div>
        {state === 'loading' && <Loader2 className="w-5 h-5 mx-auto animate-spin text-slate-500" aria-label="Connecting" />}
        {state === 'offline' && (
          <div className="card p-5 text-center">
            <ServerOff className="w-5 h-5 mx-auto text-red-400" />
            <p className="mt-2 text-sm text-slate-300">{message}</p>
            <button className="btn-secondary mt-4" onClick={() => { setState('loading'); check() }}>Try again</button>
          </div>
        )}
        {state === 'login' && <Login message={message} onToken={(t) => { session.set(t); return check() }} />}
      </div>
    </main>
  )
}

function Login({ message, onToken }: { message: string; onToken: (t: string) => Promise<void> }) {
  const [t, setT] = useState('')
  const [busy, setBusy] = useState(false)
  const submit = async (e: FormEvent) => {
    e.preventDefault()
    setBusy(true)
    await onToken(t.trim())
    setBusy(false)
  }
  return (
    <form onSubmit={submit} className="card p-5">
      <label htmlFor="token" className="text-[13px] font-medium text-slate-200">Access token</label>
      <input id="token" name="token" type="password" autoComplete="off" autoFocus spellCheck={false} className="input mt-2 font-mono" placeholder="gdb_…" value={t} onChange={(e) => setT(e.target.value)} aria-describedby="token-note" aria-invalid={!!message} />
      {message && <p role="alert" className="mt-2 text-xs text-red-300">{message}</p>}
      <button disabled={!t.trim() || busy} className="btn-accent w-full mt-4 h-9">
        {busy ? <Loader2 className="w-4 h-4 animate-spin" /> : <KeyRound className="w-4 h-4" />} Sign in
      </button>
      <p id="token-note" className="mt-4 text-xs leading-relaxed text-slate-500">
        The token stays in this browser tab and is forgotten when you close it. Create one on the server with{' '}
        <code className="text-slate-300">graphdb-ui -new-token me:admin</code>.
      </p>
      {window.location.protocol === 'http:' && !/^(localhost|127\.|\[::1)/.test(window.location.hostname) && (
        <p className="mt-3 text-xs text-amber-300">This connection is not encrypted. Others on the network could read the token.</p>
      )}
    </form>
  )
}

function Connected({ who, signOut, children }: { who: WhoAmI; signOut: () => void; children: ReactNode }) {
  const status = usePoll(api.status, 10_000)
  const clustered = status.data?.mode === 'cluster'
  const nodes = usePoll(async () => (clustered ? (await api.clusterNodes()).nodes.map((n) => n.node_id).sort() : []), clustered ? 30_000 : 0, [clustered])
  const [node, setNode] = useStored<string | null>('goraphdb.node', null, sessionStorage)
  const members = nodes.data ?? []
  const self = status.data?.node_id
  const chosen = node && node !== self && members.includes(node) ? node : undefined
  const value = useMemo<Ctx>(
    () => ({
      who,
      can: (r) => RANK[who.role] >= RANK[r],
      signOut,
      status: status.data,
      online: status.loading ? null : !status.error,
      node: chosen,
      setNode: (id) => setNode(id ?? null),
      members,
    }),
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [who, status.data, status.loading, status.error, chosen, members.join()],
  )
  return <SessionContext.Provider value={value}>{children}</SessionContext.Provider>
}

/** Chooses the cluster member whose data a monitoring page shows. */
export function NodePicker() {
  const { members, node, setNode, status } = useSession()
  if (members.length < 2) return null
  const self = status?.node_id
  return (
    <label className="inline-flex items-center gap-2 text-xs text-slate-500">
      Node
      <select className="input h-8 w-auto py-0 pr-7 font-mono text-xs" value={node ?? self ?? ''} onChange={(e) => setNode(e.target.value === self ? undefined : e.target.value)}>
        {members.map((m) => (
          <option key={m} value={m}>{m}{m === status?.leader_id ? ' (leader)' : ''}</option>
        ))}
      </select>
    </label>
  )
}
