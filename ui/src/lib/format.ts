export function bytes(n: number | undefined | null): string {
  if (n === undefined || n === null) return '—'
  if (n < 1024) return `${Math.round(n)} B`
  const units = ['KB', 'MB', 'GB', 'TB', 'PB']
  let i = -1
  do {
    n /= 1024
    i++
  } while (n >= 1023.95 && i < units.length - 1)
  return `${n < 10 ? n.toFixed(1) : n.toFixed(0)} ${units[i]}`
}

export function count(n: number | undefined | null): string {
  return n === undefined || n === null ? '—' : Math.round(n).toLocaleString('en-US')
}

/** Short form for tiles and axes: 950, 12.9K, 4.2M. */
export function compact(n: number | undefined | null): string {
  if (n === undefined || n === null) return '—'
  const a = Math.abs(n)
  if (a === 0) return '0'
  if (a < 0.01) return '<0.01'
  if (a < 10) return String(+n.toFixed(2))
  if (a < 100) return String(+n.toFixed(1))
  if (a < 10_000) return Math.round(n).toLocaleString('en-US')
  for (const [u, d] of [['T', 1e12], ['B', 1e9], ['M', 1e6], ['K', 1e3]] as const) {
    if (a >= d * 0.99995) return `${+(n / d).toFixed(1)}${u}`
  }
  return String(n)
}

export function ms(n: number | undefined | null): string {
  if (n === undefined || n === null || n < 0) return '—'
  if (n === 0) return '0 ms'
  if (n < 1) return `${n < 0.1 ? n.toFixed(3) : n.toFixed(2)} ms`
  if (n < 1000) return `${n < 10 ? n.toFixed(2) : n < 100 ? n.toFixed(1) : n.toFixed(0)} ms`
  if (n < 60_000) return `${(n / 1000).toFixed(n < 10_000 ? 2 : 1)} s`
  return duration(n / 1000)
}

export function duration(s: number | undefined | null): string {
  if (s === undefined || s === null) return '—'
  s = Math.floor(s)
  const d = Math.floor(s / 86400)
  const h = Math.floor((s % 86400) / 3600)
  const m = Math.floor((s % 3600) / 60)
  if (d) return `${d}d ${h}h`
  if (h) return `${h}h ${m}m`
  if (m) return `${m}m ${s % 60}s`
  return `${s}s`
}

export const percent = (r: number | undefined | null) => (r === undefined || r === null ? '—' : `${(r * 100).toFixed(r >= 0.9995 || r < 0.0005 ? 0 : 1)}%`)

export function ago(t: string | number | Date): string {
  const s = Math.max(0, (Date.now() - new Date(t).getTime()) / 1000)
  if (s < 5) return 'just now'
  if (s < 60) return `${Math.floor(s)}s ago`
  if (s < 3600) return `${Math.floor(s / 60)}m ago`
  if (s < 86400) return `${Math.floor(s / 3600)}h ago`
  return `${Math.floor(s / 86400)}d ago`
}

export const clock = (t: number, seconds = false) =>
  new Date(t).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', ...(seconds ? { second: '2-digit' } : {}) })
