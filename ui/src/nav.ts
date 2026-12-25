import { Activity, Compass, Gauge, LayoutDashboard, Network, Settings, Shapes, Terminal } from 'lucide-react'

export const groups = [
  { label: 'Operate', links: [
    { to: '/dashboard', icon: LayoutDashboard, label: 'Overview', words: 'home health' },
    { to: '/queries', icon: Activity, label: 'Queries', words: 'performance statistics running slow stop kill' },
    { to: '/monitoring', icon: Gauge, label: 'Metrics', words: 'charts latency cpu memory' },
    { to: '/cluster', icon: Network, label: 'Cluster', words: 'raft leader nodes members' },
  ] },
  { label: 'Data', links: [
    { to: '/query', icon: Terminal, label: 'Editor', words: 'cypher query run' },
    { to: '/explorer', icon: Compass, label: 'Explorer', words: 'browse nodes graph' },
    { to: '/schema', icon: Shapes, label: 'Schema', words: 'labels indexes constraints vectors' },
  ] },
  { label: 'Server', links: [
    { to: '/settings', icon: Settings, label: 'Settings', words: 'token security compact storage log level' },
  ] },
]
