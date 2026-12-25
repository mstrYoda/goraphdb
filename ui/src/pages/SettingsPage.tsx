import { useEffect, useState, type FormEvent } from 'react'
import { Archive, Download, HardDrive, Info, KeyRound, LogOut, ShieldAlert, SlidersHorizontal } from 'lucide-react'
import { api } from '../api/client'
import { mod } from '../components/Layout'
import { Fallback, PageHeader, Section, useAction, useFeedback } from '../components/ui'
import { ago, bytes, compact, duration } from '../lib/format'
import { usePoll } from '../lib/hooks'
import { NodePicker, useSession } from '../session'

const ROLES = { read: 'can run queries that only read', write: 'can also change data, indexes and constraints', admin: 'can also see query texts, stop queries, and manage the server and cluster' }

export default function SettingsPage() {
  const { who, can, signOut, node, status } = useSession()
  const { run, busy } = useAction()
  const { confirm } = useFeedback()
  const s = usePoll(() => api.settings(node), 0, [node])
  const m = usePoll(() => api.metrics(node), 10_000, [node])
  const [slow, setSlow] = useState('')
  const [level, setLevel] = useState('')
  useEffect(() => {
    if (s.data) { setSlow(String(s.data.slow_query_ms)); setLevel(s.data.log_level ?? '') }
  }, [s.data])
  const admin = can('admin')
  const target = node ?? status?.node_id ?? 'this server'

  const save = async (e: FormEvent) => {
    e.preventDefault()
    if (await run(() => api.changeSettings({ slow_query_ms: Number(slow), ...(level ? { log_level: level } : {}) }, node), `Settings of ${target} changed`)) s.refresh()
  }
  const compactNow = async () => {
    if (await confirm({ title: 'Compact the database file?', action: 'Compact', body: <>The file of {target} is rewritten without its unused space. Reads continue; writes wait until it is done. It needs up to {bytes(m.data?.storage.file_bytes)} of free disk space meanwhile.</> }))
      if (await run(() => api.compact(node), (r) => `Gave ${bytes(r.reclaimed_bytes)} back in ${(r.elapsed_ms / 1000).toFixed(1)} s`)) m.refresh()
  }

  return (
    <div className="max-w-3xl mx-auto space-y-4">
      <PageHeader title="Settings"><NodePicker /></PageHeader>

      <Section title="Access" icon={who.auth ? KeyRound : ShieldAlert} right={who.auth && <button className="btn-secondary h-8" onClick={signOut}><LogOut className="w-3.5 h-3.5" /> Sign out</button>}>
        <div className="p-4 text-[13px] leading-relaxed text-slate-300">
          {who.auth ? <>You are signed in as <b className="text-white">{who.name}</b>. This token has the <b className="text-white">{who.role}</b> role: it {ROLES[who.role]}.</> : (
            <>
              <p>This server runs without tokens: everyone who can reach it has full access. To change that, create a token, add the line it prints to a token file, and start the server with it:</p>
              <pre className="mt-3 rounded-lg border border-slate-800 bg-slate-925 p-3 font-mono text-[12px] text-slate-200 overflow-x-auto">{'graphdb-ui -new-token me:admin\ngraphdb-ui -auth-file tokens.json -tls-cert server.crt -tls-key server.key …'}</pre>
            </>
          )}
        </div>
      </Section>

      <Section title="Logging" icon={SlidersHorizontal}>
        {!s.data ? <Fallback error={s.error} loading={s.loading} what="settings" /> : (
          <form onSubmit={save} className="p-4 space-y-4">
            <div className="grid sm:grid-cols-2 gap-4">
              <label className="text-xs text-slate-400">Slow-query threshold, in milliseconds
                <input type="number" min={0} max={3600000} step="any" required disabled={!admin} className="input mt-1.5 disabled:opacity-60" value={slow} onChange={(e) => setSlow(e.target.value)} />
                <span className="block mt-1.5 text-slate-500">0 turns the slow-query log off.</span>
              </label>
              {s.data.log_level && (
                <label className="text-xs text-slate-400">Log level
                  <select disabled={!admin} className="input mt-1.5 disabled:opacity-60" value={level} onChange={(e) => setLevel(e.target.value)}>
                    {['debug', 'info', 'warn', 'error'].map((l) => <option key={l}>{l}</option>)}
                  </select>
                  <span className="block mt-1.5 text-slate-500">debug logs every request.</span>
                </label>
              )}
            </div>
            <div className="flex flex-wrap items-center gap-3">
              <button className="btn-accent" disabled={!admin || busy}>Apply</button>
              <p className="text-xs text-slate-500">{admin ? `Applies to ${target} until it restarts. Use -slow-query-ms and -log-level to keep it.` : 'Only an admin token can change these.'}</p>
            </div>
          </form>
        )}
      </Section>

      <Section title="Storage" icon={HardDrive}>
        {!m.data ? <Fallback error={m.error} loading={m.loading} what="storage" /> : (
          <div className="p-4">
            <dl className="grid grid-cols-2 sm:grid-cols-4 gap-4">
              {([['Database file', bytes(m.data.storage.file_bytes)], ['Page log', bytes(m.data.storage.log_bytes)], ['Unused inside', bytes(m.data.storage.free_bytes)], ['Open reads', compact(m.data.storage.open_reads)]] as const).map(([k, v]) => <div key={k}><dt className="text-[11px] text-slate-500">{k}</dt><dd className="text-lg text-white">{v}</dd></div>)}
            </dl>
            <div className="mt-4 flex flex-wrap items-center gap-3">
              <button className="btn-secondary" disabled={!admin || busy} onClick={compactNow}>Compact</button>
              <p className="text-xs text-slate-500 flex-1 min-w-[200px]">New data reuses unused space, so this is only worth it after deleting a lot.</p>
            </div>
          </div>
        )}
      </Section>

      {admin && <Backups node={node} />}

      <Section title="About" icon={Info}>
        <dl className="p-4 grid grid-cols-[100px_minmax(0,1fr)] sm:grid-cols-[130px_minmax(0,1fr)] gap-y-2 [&_dd]:break-words text-[13px]">
          <dt className="text-slate-500">Version</dt><dd className="font-mono text-slate-200">{m.data?.process.version ?? '—'}</dd>
          <dt className="text-slate-500">Built with</dt><dd className="font-mono text-slate-200">{m.data?.process.go_version ?? '—'}</dd>
          <dt className="text-slate-500">Prometheus</dt><dd className="font-mono text-slate-200">{window.location.origin}/metrics</dd>
          <dt className="text-slate-500">Shortcuts</dt><dd className="text-slate-300"><span className="kbd">{mod} K</span> search · <span className="kbd">{mod} ↵</span> run the query</dd>
        </dl>
      </Section>
    </div>
  )
}

function Backups({ node }: { node?: string }) {
  const { status } = useSession()
  const { run, busy } = useAction()
  const b = usePoll(() => api.backups(node), 5_000, [node])
  const d = b.data
  const [downloading, setDownloading] = useState(false)
  const save = async () => {
    setDownloading(true)
    await run(() => api.downloadBackup(node), (n) => (n < 0 ? 'No backup saved' : `Saved a backup of ${bytes(n)}`))
    setDownloading(false)
  }
  return (
    <Section title="Backups" icon={Archive}>
      <div className="p-4 space-y-4">
        <div className="flex flex-wrap items-center gap-3">
          <button className="btn-secondary" disabled={busy || d?.running} onClick={save}><Download className="w-3.5 h-3.5" /> {downloading ? 'Downloading…' : 'Download backup'}</button>
          {d?.enabled && <button className="btn-secondary" disabled={busy || d.running} onClick={async () => { await run(() => api.makeBackup(node), 'Backup started'); b.refresh() }}>{d.running ? 'Backing up…' : 'Back up now'}</button>}
          <p className="text-xs text-slate-500 flex-1 min-w-[200px]">Holds all data{status?.mode === 'cluster' && !node ? ' of the cluster' : ''}. Reads and writes continue meanwhile.</p>
        </div>
        {!d ? <Fallback error={b.error} loading={b.loading} what="backups" /> : d.enabled ? (
          <>
            {d.last_error && <p role="alert" className="text-[13px] text-red-300 break-words">The last backup failed: {d.last_error}</p>}
            <p className="text-[13px] text-slate-300 break-words">
              {d.every_ms ? `Every ${duration(d.every_ms / 1000)}` : 'Only on request'}{d.keep ? `, the last ${d.keep} are kept` : ''}, in <span className="font-mono text-[12px]">{d.dir}</span>
            </p>
            {d.files.length === 0 ? <p className="text-xs text-slate-500">No backups yet.</p> : (
              <ul className="rounded-lg border border-slate-800 divide-y divide-slate-800 max-h-56 overflow-auto">
                {d.files.map((f) => (
                  <li key={f.name} className="flex flex-wrap items-baseline gap-x-3 px-3 py-2 text-[12px]">
                    <span className="font-mono text-slate-200 break-all">{f.name}</span>
                    <span className="ml-auto text-slate-500 tabular-nums">{bytes(f.bytes)} · {ago(f.created_at)}</span>
                  </li>
                ))}
              </ul>
            )}
          </>
        ) : <p className="text-xs text-slate-500">To make them automatically, start the server with <span className="font-mono text-slate-300">-backup-dir /backups -backup-every 24h</span>.</p>}
        <p className="text-xs text-slate-500">To restore, stop using this database and create a new one: <span className="font-mono text-slate-300">graphdb-ui -restore FILE -db NEW-DIRECTORY</span></p>
      </div>
    </Section>
  )
}
