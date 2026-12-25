import { count, ms } from '../lib/format'
import type { CypherResponse, PlanNode } from '../types'

const HINT: Record<string, string> = {
  AllNodesScan: 'Reads every node of the graph',
  NodeByLabelScan: 'Reads every node with the label',
  NodeIndexSeek: 'Looks the nodes up in an index',
  'Expand(All)': 'Follows relationships',
  VarLengthExpand: 'Follows paths of several steps',
}

export default function Plan({ plan }: { plan: NonNullable<CypherResponse['plan']> }) {
  const all: PlanNode[] = []
  const walk = (n: PlanNode) => { all.push(n); n.children?.forEach(walk) }
  walk(plan.root)
  const scans = all.some((n) => /Scan$/.test(n.operator)) && all.some((n) => n.operator === 'Filter')
  return (
    <div className="card h-full overflow-auto p-5">
      <p className="text-xs text-slate-500 mb-4">{plan.profile ? 'The query ran. Numbers appear on the steps that were measured.' : 'The query did not run. Row counts are estimates.'} Read it from the bottom up.</p>
      <Step n={plan.root} profile={plan.profile} />
      {scans && <p className="mt-5 max-w-xl rounded-lg border border-slate-800 bg-slate-925 p-3 text-xs leading-relaxed text-slate-300">It scans nodes and filters them afterwards. If the filter keeps only a few, an index on that property avoids the scan. You can create one on the Schema page.</p>}
    </div>
  )
}

function Step({ n, profile }: { n: PlanNode; profile: boolean }) {
  const scan = n.operator === 'AllNodesScan'
  return (
    <div>
      <div className={`inline-block max-w-full rounded-lg border px-3.5 py-2.5 bg-slate-925 ${scan ? 'border-amber-400/40' : 'border-slate-800'}`}>
        <div className="flex flex-wrap items-baseline gap-x-3 gap-y-1">
          <span className="text-[13px] font-medium text-white">{n.operator}</span>
          {n.details && <code className="text-[12px] text-slate-400 break-all">{n.details}</code>}
        </div>
        <div className="mt-1 flex flex-wrap gap-x-3 text-[11px] text-slate-500 tabular-nums">
          {profile ? (n.rows > 0 || n.elapsed_ms > 0) && <span>{count(n.rows)} {n.rows === 1 ? 'row' : 'rows'}</span> : n.est_rows > 0 && <span>about {count(n.est_rows)} rows</span>}
          {profile && n.elapsed_ms > 0 && <span>{ms(n.elapsed_ms)}</span>}
          {HINT[n.operator] && <span className={scan ? 'text-amber-300' : ''}>{HINT[n.operator]}</span>}
        </div>
      </div>
      {n.children?.map((c, i) => <div key={i} className="ml-5 pl-5 pt-3 border-l border-slate-700"><Step n={c} profile={profile} /></div>)}
    </div>
  )
}
