interface Props {
  columns: string[]
  rows: Record<string, any>[]
}

function formatValue(v: any): string {
  if (v === null || v === undefined) return 'null'
  if (typeof v === 'object') return JSON.stringify(v)
  return String(v)
}

function Cell({ v }: { v: any }) {
  if (v === null || v === undefined) return <span className="text-slate-600 italic">null</span>
  if (typeof v === 'number') return <span className="text-amber-200 tabular-nums">{v}</span>
  if (typeof v === 'boolean') return <span className="text-violet-300">{String(v)}</span>
  if (typeof v === 'object') return <span className="text-slate-400">{JSON.stringify(v)}</span>
  return <span className="text-slate-200">{String(v)}</span>
}

export default function ResultsTable({ columns, rows }: Props) {
  if (!columns || columns.length === 0) return null

  return (
    <div className="card overflow-auto max-h-full">
      <table className="w-full text-sm border-separate border-spacing-0">
        <thead>
          <tr>
            <th className="sticky top-0 z-10 w-12 px-3 py-2 text-right font-mono text-[11px] font-normal text-slate-600 bg-slate-900 border-b border-slate-800">
              #
            </th>
            {columns.map((col) => (
              <th
                key={col}
                className="sticky top-0 z-10 px-4 py-2 text-left font-mono text-[12px] font-medium text-slate-300 bg-slate-900 border-b border-slate-800 whitespace-nowrap"
              >
                {col}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {rows.map((row, i) => (
            <tr key={i} className="group">
              <td className="px-3 py-1.5 text-right font-mono text-[11px] text-slate-600 border-b border-slate-800/60 group-hover:bg-slate-850/60">
                {i + 1}
              </td>
              {columns.map((col) => (
                <td
                  key={col}
                  className="px-4 py-1.5 font-mono text-[12px] max-w-xs truncate border-b border-slate-800/60 group-hover:bg-slate-850/60"
                  title={formatValue(row[col])}
                >
                  <Cell v={row[col]} />
                </td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  )
}
