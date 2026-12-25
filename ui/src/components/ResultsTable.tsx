import { useEffect, useMemo, useState } from 'react'
import { ArrowDown, ArrowUp } from 'lucide-react'
import { Dialog } from './ui'

const text = (v: unknown) => (v === null || v === undefined ? 'null' : typeof v === 'object' ? JSON.stringify(v) : String(v))

function Cell({ v }: { v: any }) {
  if (v === null || v === undefined) return <span className="text-slate-500 italic">null</span>
  if (typeof v === 'number') return <span className="text-amber-200 tabular-nums">{v}</span>
  if (typeof v === 'boolean') return <span className="text-violet-300">{String(v)}</span>
  if (typeof v === 'object') return <span className="text-slate-400">{JSON.stringify(v).slice(0, 300)}</span>
  return <span className="text-slate-200">{v.slice(0, 300)}</span>
}

function compare(a: any, b: any): number {
  if (a === b) return 0
  if (a === null || a === undefined) return 1
  if (b === null || b === undefined) return -1
  return typeof a === 'number' && typeof b === 'number' ? a - b : text(a).localeCompare(text(b))
}

const STEP = 200

export default function ResultsTable({ columns, rows }: { columns: string[]; rows: Record<string, any>[] }) {
  const [sort, setSort] = useState<{ col: string; dir: 1 | -1 } | null>(null)
  const [shown, setShown] = useState(STEP)
  const [cell, setCell] = useState<{ col: string; v: any } | null>(null)
  useEffect(() => { setSort(null); setShown(STEP) }, [rows])
  const sorted = useMemo(() => (sort ? [...rows].sort((a, b) => sort.dir * compare(a[sort.col], b[sort.col])) : rows), [rows, sort])

  return (
    <div className="card overflow-auto h-full">
      <table className="w-full text-sm border-separate border-spacing-0">
        <thead>
          <tr>
            <th className="sticky top-0 z-10 w-12 px-3 py-2 text-right font-mono text-[11px] font-normal text-slate-500 bg-slate-900 border-b border-slate-800">#</th>
            {columns.map((col) => (
              <th key={col} aria-sort={sort?.col === col ? (sort.dir === 1 ? 'ascending' : 'descending') : undefined} className="sticky top-0 z-10 px-4 py-2 text-left font-mono text-[12px] font-medium text-slate-300 bg-slate-900 border-b border-slate-800 whitespace-nowrap">
                <button className="inline-flex items-center gap-1 hover:text-white" onClick={() => setSort(sort?.col !== col ? { col, dir: 1 } : sort.dir === 1 ? { col, dir: -1 } : null)}>
                  {col}
                  {sort?.col === col && (sort.dir === 1 ? <ArrowUp className="w-3 h-3" /> : <ArrowDown className="w-3 h-3" />)}
                </button>
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {sorted.slice(0, shown).map((row, i) => (
            <tr key={i} className="group">
              <td className="px-3 py-1.5 text-right font-mono text-[11px] text-slate-500 border-b border-slate-800/60 group-hover:bg-slate-850/60">{i + 1}</td>
              {columns.map((col) => {
                const long = text(row[col]).length > 40
                return (
                  <td key={col} className="px-4 py-1.5 font-mono text-[12px] max-w-xs truncate border-b border-slate-800/60 group-hover:bg-slate-850/60">
                    {long ? <button className="block w-full truncate text-left hover:underline underline-offset-4 decoration-slate-600" title="Show the whole value" onClick={() => setCell({ col, v: row[col] })}><Cell v={row[col]} /></button> : <Cell v={row[col]} />}
                  </td>
                )
              })}
            </tr>
          ))}
        </tbody>
      </table>
      {shown < sorted.length && (
        <div className="sticky left-0 p-3 text-center"><button className="btn-secondary" onClick={() => setShown(shown + 5 * STEP)}>Show more ({sorted.length - shown} left)</button></div>
      )}
      {cell && (
        <Dialog side title={<span className="font-mono">{cell.col}</span>} onClose={() => setCell(null)}>
          <pre className="font-mono text-[12px] leading-relaxed text-slate-200 whitespace-pre-wrap break-words">{typeof cell.v === 'object' ? JSON.stringify(cell.v, null, 2) : String(cell.v)}</pre>
        </Dialog>
      )}
    </div>
  )
}
