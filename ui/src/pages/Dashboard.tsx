import { useState, useEffect } from 'react'
import { Link } from 'react-router-dom'
import { CircleDot, GitBranch, HardDrive, Layers, Database, Crown, Users, Server, WifiOff, Terminal, Compass, ArrowUpRight, ChevronRight } from 'lucide-react'
import StatsCard from '../components/StatsCard'
import { api } from '../api/client'
import type { GraphStats, ClusterStatusResponse } from '../types'

export default function Dashboard() {
  const [stats, setStats] = useState<GraphStats | null>(null)
  const [indexes, setIndexes] = useState<string[]>([])
  const [cluster, setCluster] = useState<ClusterStatusResponse | null>(null)
  const [error, setError] = useState('')
  const [loading, setLoading] = useState(true)

  useEffect(() => {
    Promise.all([api.getStats(), api.listIndexes(), api.getClusterStatus()])
      .then(([s, idx, cl]) => {
        setStats(s)
        setIndexes(idx.indexes ?? [])
        setCluster(cl)
      })
      .catch((e) => setError(e.message))
      .finally(() => setLoading(false))
  }, [])

  if (loading) {
    return (
      <div>
        <div className="h-7 w-40 rounded-md bg-slate-850 animate-pulse" />
        <div className="mt-6 grid grid-cols-1 md:grid-cols-2 xl:grid-cols-4 gap-4">
          {[0, 1, 2, 3].map((i) => (
            <div key={i} className="card h-[108px] animate-pulse" />
          ))}
        </div>
      </div>
    )
  }

  if (error) {
    return (
      <div role="alert" className="rounded-xl border border-red-500/25 bg-red-500/[0.07] p-4 text-red-300 text-sm">
        Failed to load stats: {error}
      </div>
    )
  }

  const diskMB = stats ? (stats.disk_size_bytes / 1024 / 1024).toFixed(1) : '0'

  const actions = [
    { to: '/query', icon: Terminal, title: 'Query editor', desc: 'Run Cypher with live graph visualization' },
    { to: '/indexes', icon: Database, title: 'Indexes', desc: 'Create, drop and rebuild property indexes' },
    { to: '/explorer', icon: Compass, title: 'Explorer', desc: 'Browse nodes and walk their neighborhoods' },
  ]

  return (
    <div className="max-w-6xl">
      <header className="mb-6">
        <h1 className="page-title">Overview</h1>
        <p className="page-subtitle">Storage, schema and replication state for this node.</p>
      </header>

      {/* Cluster status banner */}
      {cluster && (
        <Link
          to="/cluster"
          className="group mb-6 flex items-center gap-3 px-4 h-12 rounded-xl border border-slate-800 bg-slate-900/70 hover:border-slate-700 transition-colors"
        >
          {cluster.mode === 'standalone' ? (
            <>
              <Server className="w-4 h-4 text-violet-300" />
              <span className="text-sm text-slate-300">Standalone mode</span>
              <span className="text-xs text-slate-500">single node, no replication</span>
            </>
          ) : (
            <>
              {cluster.role === 'leader' ? (
                <Crown className="w-4 h-4 text-amber-300" />
              ) : (
                <Users className="w-4 h-4 text-blue-300" />
              )}
              <span className="font-mono text-[13px] text-white">{cluster.node_id}</span>
              <span
                className={`badge capitalize ${
                  cluster.role === 'leader'
                    ? 'bg-amber-400/10 text-amber-300 border-amber-400/25'
                    : 'bg-blue-400/10 text-blue-300 border-blue-400/25'
                }`}
              >
                {cluster.role}
              </span>
              {cluster.leader_id && cluster.role !== 'leader' && (
                <span className="text-xs text-slate-500">
                  leader <span className="font-mono text-slate-300">{cluster.leader_id}</span>
                </span>
              )}
              {!cluster.leader_id && cluster.mode === 'cluster' && (
                <span className="flex items-center gap-1 text-xs text-amber-300">
                  <WifiOff className="w-3 h-3" />
                  No leader elected
                </span>
              )}
            </>
          )}
          <span className="ml-auto flex items-center gap-0.5 text-xs text-slate-500 group-hover:text-slate-300 transition-colors">
            View cluster <ChevronRight className="w-3.5 h-3.5" />
          </span>
        </Link>
      )}

      {/* Stats cards */}
      <div className="grid grid-cols-1 md:grid-cols-2 xl:grid-cols-4 gap-4 mb-6">
        <StatsCard title="Nodes" value={stats?.node_count.toLocaleString() ?? '0'} icon={CircleDot} color="blue" />
        <StatsCard title="Relationships" value={stats?.edge_count.toLocaleString() ?? '0'} icon={GitBranch} color="green" />
        <StatsCard title="Shards" value={stats?.shard_count ?? 0} icon={Layers} color="purple" />
        <StatsCard title="Disk size" value={`${diskMB} MB`} icon={HardDrive} color="amber" />
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-3 gap-4 items-start">
        {/* Active indexes */}
        <section className="card lg:col-span-2">
          <div className="card-header">
            <h2 className="card-title flex items-center gap-2">
              <Database className="w-3.5 h-3.5 text-slate-400" /> Active indexes
            </h2>
            <span className="font-mono text-[11px] text-slate-500">{indexes.length}</span>
          </div>
          <div className="p-4">
            {indexes.length === 0 ? (
              <p className="text-slate-500 text-sm">
                No indexes yet.{' '}
                <Link to="/indexes" className="text-blue-300 hover:text-blue-200 underline-offset-4 hover:underline">
                  Create one
                </Link>{' '}
                to speed up property lookups.
              </p>
            ) : (
              <div className="flex flex-wrap gap-2">
                {indexes.map((idx) => (
                  <span
                    key={idx}
                    className="inline-flex items-center gap-1.5 h-7 px-2.5 bg-slate-850 text-slate-200 text-xs font-mono rounded-lg border border-slate-800"
                  >
                    <span className="w-1.5 h-1.5 rounded-full bg-emerald-400" />
                    {idx}
                  </span>
                ))}
              </div>
            )}
          </div>
        </section>

        {/* Quick actions */}
        <section className="card">
          <div className="card-header">
            <h2 className="card-title">Jump to</h2>
          </div>
          <div className="p-1.5">
            {actions.map((a) => (
              <Link
                key={a.to}
                to={a.to}
                className="group flex items-center gap-3 px-2.5 py-2.5 rounded-lg hover:bg-slate-850 transition-colors"
              >
                <span className="grid place-items-center w-8 h-8 rounded-lg border border-slate-800 bg-slate-925">
                  <a.icon className="w-4 h-4 text-slate-400 group-hover:text-blue-300 transition-colors" strokeWidth={1.75} />
                </span>
                <span className="min-w-0">
                  <span className="block text-[13px] font-medium text-slate-100">{a.title}</span>
                  <span className="block text-xs text-slate-500 truncate">{a.desc}</span>
                </span>
                <ArrowUpRight className="ml-auto w-3.5 h-3.5 text-slate-600 group-hover:text-slate-300 transition-colors" />
              </Link>
            ))}
          </div>
        </section>
      </div>
    </div>
  )
}
