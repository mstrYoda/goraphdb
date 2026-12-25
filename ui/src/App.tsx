import { lazy, Suspense } from 'react'
import { Navigate, Route, Routes } from 'react-router-dom'
import Layout from './components/Layout'
import { FeedbackProvider } from './components/ui'
import { SessionGate } from './session'

const Overview = lazy(() => import('./pages/Overview'))
const QueriesPage = lazy(() => import('./pages/QueriesPage'))
const MetricsPage = lazy(() => import('./pages/MetricsPage'))
const ClusterPage = lazy(() => import('./pages/ClusterPage'))
const EditorPage = lazy(() => import('./pages/EditorPage'))
const ExplorerPage = lazy(() => import('./pages/ExplorerPage'))
const SchemaPage = lazy(() => import('./pages/SchemaPage'))
const SettingsPage = lazy(() => import('./pages/SettingsPage'))

export default function App() {
  return (
    <SessionGate>
      <FeedbackProvider>
        <Layout>
          <Suspense fallback={<div className="h-7 w-40 rounded-md bg-slate-850 animate-pulse" />}>
            <Routes>
              <Route path="/dashboard" element={<Overview />} />
              <Route path="/queries" element={<QueriesPage />} />
              <Route path="/monitoring" element={<MetricsPage />} />
              <Route path="/cluster" element={<ClusterPage />} />
              <Route path="/query" element={<EditorPage />} />
              <Route path="/explorer" element={<ExplorerPage />} />
              <Route path="/schema" element={<SchemaPage />} />
              <Route path="/settings" element={<SettingsPage />} />
              <Route path="/indexes" element={<Navigate to="/schema?tab=indexes" replace />} />
              <Route path="/slow-queries" element={<Navigate to="/queries?tab=slow" replace />} />
              <Route path="*" element={<Navigate to="/dashboard" replace />} />
            </Routes>
          </Suspense>
        </Layout>
      </FeedbackProvider>
    </SessionGate>
  )
}
