import type { LucideIcon } from 'lucide-react'

interface Props {
  title: string
  value: string | number
  subtitle?: string
  icon: LucideIcon
  color?: 'blue' | 'green' | 'purple' | 'amber'
}

const palette = {
  blue: 'text-blue-300 bg-blue-400/10 ring-blue-400/20',
  green: 'text-emerald-300 bg-emerald-400/10 ring-emerald-400/20',
  purple: 'text-violet-300 bg-violet-400/10 ring-violet-400/20',
  amber: 'text-amber-300 bg-amber-400/10 ring-amber-400/20',
}

export default function StatsCard({ title, value, subtitle, icon: Icon, color = 'blue' }: Props) {
  return (
    <div className="card p-4 transition-colors hover:border-slate-700">
      <div className="flex items-center justify-between">
        <p className="eyebrow">{title}</p>
        <div className={`grid place-items-center w-7 h-7 rounded-lg ring-1 ring-inset ${palette[color]}`}>
          <Icon className="w-3.5 h-3.5" strokeWidth={2} />
        </div>
      </div>
      <p className="mt-3 text-[26px] leading-none font-semibold tracking-tight text-white tabular-nums">
        {value}
      </p>
      {subtitle && <p className="text-xs text-slate-500 mt-2">{subtitle}</p>}
    </div>
  )
}
