import { useEffect, useId, useMemo, useRef, useState, useSyncExternalStore } from 'react'
import { ChartLine, Table2 } from 'lucide-react'
import { clock } from '../lib/format'

/** Series colors in fixed order, checked for color-blind separation on slate-900. */
export const SERIES = ['#0a93b4', '#9b6bf7', '#c98500', '#e0598b']

export interface Line {
  name: string
  values: number[] // negative = no data
  color?: string
}

// All charts of a page show the crosshair at the same time.
let hoverAt: number | null = null
const listeners = new Set<() => void>()
const setHover = (t: number | null) => {
  if (t !== hoverAt) {
    hoverAt = t
    listeners.forEach((f) => f())
  }
}
const useHover = () => useSyncExternalStore((f) => (listeners.add(f), () => listeners.delete(f)), () => hoverAt)

export function niceTicks(max: number, n = 3): number[] {
  if (!(max > 0)) return [0, 1]
  const raw = max / n
  const p = 10 ** Math.floor(Math.log10(raw))
  const step = [1, 2, 2.5, 5, 10].find((s) => s * p >= raw)! * p
  const out = [0]
  while (out[out.length - 1] < max * 0.9999) out.push(+(out.length * step).toPrecision(12))
  return out
}

export function nearest(t: number[], at: number): number {
  let lo = 0
  let hi = t.length - 1
  while (lo < hi) {
    const mid = (lo + hi) >> 1
    if (t[mid] < at) lo = mid + 1
    else hi = mid
  }
  return lo > 0 && at - t[lo - 1] < t[lo] - at ? lo - 1 : lo
}

/** The part of the time range that has data, at least two minutes of it. */
export function fit(t: number[], range: number): { from: number; to: number } {
  const to = t[t.length - 1] ?? Date.now()
  return { to, from: Math.max(to - range, Math.min(t[0] ?? to, to - 120_000)) }
}

interface Props {
  title: string
  note?: string
  t: number[]
  interval: number
  lines: Line[]
  format: (v: number) => string
  from: number
  to: number
  max?: number
}

const H = 150
const PAD = { l: 52, r: 10, t: 8, b: 20 }

/** A time series chart with a shared crosshair and a table view. */
export default function Chart({ title, note, t, interval, lines, format, from, to, max }: Props) {
  const box = useRef<HTMLDivElement>(null)
  const [w, setW] = useState(400)
  const [table, setTable] = useState(false)
  const hover = useHover()
  const id = useId()

  useEffect(() => {
    if (!box.current) return
    const o = new ResizeObserver(([e]) => setW(Math.max(200, Math.floor(e.contentRect.width))))
    o.observe(box.current)
    return () => o.disconnect()
  }, [table])

  const { ticks, paths, x, y } = useMemo(() => {
    let top = 0
    for (const l of lines) l.values.forEach((v, i) => t[i] >= from && v > top && (top = v))
    const ticks = max !== undefined ? [0, max / 2, max] : niceTicks(top)
    const hi = ticks[ticks.length - 1]
    const x = (ts: number) => PAD.l + ((ts - from) / (to - from)) * (w - PAD.l - PAD.r)
    const y = (v: number) => H - PAD.b - (v / hi) * (H - PAD.t - PAD.b)
    const paths = lines.map((l) => {
      const runs: string[][] = []
      let run: string[] | null = null
      let prev = 0
      l.values.forEach((v, i) => {
        if (t[i] < from || t[i] > to) return
        if (v < 0 || t[i] - prev > interval * 2.5) run = null // no data, or the server was down
        if (v < 0) return
        if (!run) runs.push((run = []))
        run.push(`${x(t[i]).toFixed(1)},${y(v).toFixed(1)}`)
        prev = t[i]
      })
      const base = H - PAD.b
      return {
        line: runs.map((r) => (r.length === 1 ? `M${r[0]}h0.1` : `M${r.join('L')}`)).join(''),
        area: runs.map((r) => `M${r[0].split(',')[0]},${base}L${r.join('L')}L${r[r.length - 1].split(',')[0]},${base}Z`).join(''),
      }
    })
    return { ticks, paths, x, y }
  }, [t, lines, w, from, to, interval, max])

  const color = (i: number) => lines[i].color ?? SERIES[i]
  const show = (v: number | undefined) => (v === undefined || v < 0 ? 'no data' : format(v))
  const i = hover !== null && t.length ? nearest(t, hover) : -1
  const active = i >= 0 && Math.abs(t[i] - hover!) <= interval * 1.5 && t[i] >= from
  const latest = t.length - 1
  const move = (px: number) => {
    const ts = from + ((px - PAD.l) / (w - PAD.l - PAD.r)) * (to - from)
    if (t.length) setHover(t[nearest(t, Math.min(to, Math.max(from, ts)))])
  }
  const span = to - from
  const xt = [0.02, 0.34, 0.66, 0.98].map((f) => from + f * span)

  return (
    <figure className="card p-4 min-w-0 m-0" aria-labelledby={id}>
      <figcaption className="flex items-start justify-between gap-2">
        <div className="min-w-0">
          <div id={id} className="text-[13px] font-medium text-slate-200">{title}</div>
          <div className="text-[11px] text-slate-500 tabular-nums">{active ? clock(t[i], true) : note}</div>
        </div>
        <button className="icon-btn w-7 h-7 -mt-1 -mr-1.5" onClick={() => setTable(!table)} aria-pressed={table} aria-label={table ? `Show ${title} as a chart` : `Show ${title} as a table`} title={table ? 'Chart' : 'Table'}>
          {table ? <ChartLine className="w-3.5 h-3.5" /> : <Table2 className="w-3.5 h-3.5" />}
        </button>
      </figcaption>

      <div className="mt-2 flex flex-wrap gap-x-4 gap-y-1 text-[11px] min-h-[16px]">
        {lines.map((l, k) => (
          <span key={l.name} className="inline-flex items-center gap-1.5">
            <span className="w-3 h-0.5 rounded" style={{ background: color(k) }} />
            <span className="font-medium text-slate-100 tabular-nums">{show(l.values[active ? i : latest])}</span>
            {lines.length > 1 && <span className="text-slate-400">{l.name}</span>}
          </span>
        ))}
      </div>

      {table ? (
        <div className="mt-2 h-[150px] overflow-auto">
          <table className="w-full text-[11px] tabular-nums">
            <thead><tr className="text-left text-slate-500"><th className="font-normal py-1">Time</th>{lines.map((l) => <th key={l.name} className="font-normal py-1 text-right">{lines.length > 1 ? l.name : title}</th>)}</tr></thead>
            <tbody>
              {t.map((ts, k) => k).filter((k) => t[k] >= from).slice(-200).reverse().map((k) => (
                <tr key={t[k]} className="border-t border-slate-800/60"><td className="py-1 text-slate-400">{clock(t[k], true)}</td>{lines.map((l) => <td key={l.name} className="py-1 text-right text-slate-200">{show(l.values[k])}</td>)}</tr>
              ))}
            </tbody>
          </table>
        </div>
      ) : (
        <div ref={box} className="mt-1 relative">
          <svg
            width={w}
            height={H}
            role="img"
            tabIndex={0}
            aria-label={`${title}. Latest: ${lines.map((l) => `${l.name} ${show(l.values[latest])}`).join(', ')}. Use the arrow keys to read earlier values.`}
            className="block rounded touch-pan-y"
            onPointerMove={(e) => move(e.clientX - e.currentTarget.getBoundingClientRect().left)}
            onPointerLeave={() => setHover(null)}
            onBlur={() => setHover(null)}
            onKeyDown={(e) => {
              const d = e.key === 'ArrowLeft' ? -1 : e.key === 'ArrowRight' ? 1 : 0
              if (!d || !t.length) return
              e.preventDefault()
              setHover(t[Math.min(latest, Math.max(0, (active ? i : latest) + d))])
            }}
          >
            {ticks.map((v) => (
              <g key={v}>
                <line x1={PAD.l} x2={w - PAD.r} y1={y(v)} y2={y(v)} stroke="#23262d" />
                <text x={PAD.l - 8} y={y(v) + 3.5} textAnchor="end" fontSize="10" fill="#7a808d" className="tabular-nums">{format(v)}</text>
              </g>
            ))}
            {xt.map((ts, k) => (
              <text key={k} x={x(ts)} y={H - 5} textAnchor={k === 0 ? 'start' : k === 3 ? 'end' : 'middle'} fontSize="10" fill="#7a808d">{clock(ts)}</text>
            ))}
            {paths.map((p, k) => (
              <g key={k}>
                {lines.length === 1 && <path d={p.area} fill={color(k)} opacity="0.1" />}
                <path d={p.line} fill="none" stroke={color(k)} strokeWidth="2" strokeLinejoin="round" strokeLinecap="round" />
              </g>
            ))}
            {active && (
              <g pointerEvents="none">
                <line x1={x(t[i])} x2={x(t[i])} y1={PAD.t} y2={H - PAD.b} stroke="#7a808d" />
                {lines.map((l, k) => l.values[i] >= 0 && <circle key={k} cx={x(t[i])} cy={y(l.values[i])} r="4" fill={color(k)} stroke="#131519" strokeWidth="2" />)}
              </g>
            )}
          </svg>
          {!t.some((ts) => ts >= from) && <div className="absolute inset-0 grid place-items-center text-xs text-slate-500">Collecting data…</div>}
        </div>
      )}
    </figure>
  )
}

export function Sparkline({ values }: { values: number[] }) {
  const v = values.slice(-60).map((x) => Math.max(0, x))
  if (v.length < 2) return <svg width="100%" height="28" aria-hidden="true" />
  const top = Math.max(...v) || 1
  const pts = v.map((x, i) => `${((i / (v.length - 1)) * 100).toFixed(1)},${(26 - (x / top) * 23).toFixed(1)}`).join(' ')
  return (
    <svg width="100%" height="28" viewBox="0 0 100 28" preserveAspectRatio="none" aria-hidden="true">
      <polyline points={pts} fill="none" stroke={SERIES[0]} strokeWidth="1.5" vectorEffect="non-scaling-stroke" strokeLinejoin="round" />
    </svg>
  )
}
