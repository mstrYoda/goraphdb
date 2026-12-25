import { useCallback, useEffect, useRef, useState } from 'react'
import { ApiError, api } from '../api/client'
import type { HistoryResponse } from '../types'

/** Loads now and every `every` ms while the page is visible (0 = once). Keeps the last data on errors. */
export function usePoll<T>(load: () => Promise<T>, every: number, deps: unknown[] = []) {
  const [data, setData] = useState<T | null>(null)
  const [error, setError] = useState<ApiError | null>(null)
  const [loading, setLoading] = useState(true)
  const fn = useRef(load)
  fn.current = load
  const run = useRef(0)

  const refresh = useCallback(async () => {
    const mine = run.current
    try {
      const d = await fn.current()
      if (mine !== run.current) return
      setData(d)
      setError(null)
    } catch (e) {
      if (mine === run.current) setError(e as ApiError)
    } finally {
      if (mine === run.current) setLoading(false)
    }
  }, [])

  useEffect(() => {
    run.current++
    setData(null)
    setError(null)
    setLoading(true)
    let timer = 0
    let alive = true
    const tick = async () => {
      if (!document.hidden) await refresh()
      if (alive && every > 0) timer = window.setTimeout(tick, every)
    }
    tick()
    const wake = () => {
      if (!document.hidden && every > 0) {
        clearTimeout(timer)
        tick()
      }
    }
    document.addEventListener('visibilitychange', wake)
    return () => {
      alive = false
      run.current++
      clearTimeout(timer)
      document.removeEventListener('visibilitychange', wake)
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [every, refresh, ...deps])

  return { data, error, loading, refresh }
}

/** Metrics history that only fetches points it does not have yet. */
export function useHistory(range: 'hour' | 'day', node?: string) {
  const kept = useRef<HistoryResponse | null>(null)
  const key = `${range}/${node ?? ''}`
  const keptKey = useRef(key)
  return usePoll<HistoryResponse>(
    async () => {
      if (keptKey.current !== key) {
        kept.current = null
        keptKey.current = key
      }
      const old = kept.current
      const add = await api.history(range, old?.t.length ? old.t[old.t.length - 1] : 0, node)
      if (keptKey.current !== key) return add
      kept.current = mergeHistory(old, add, range === 'hour' ? 720 : 1440)
      return kept.current
    },
    range === 'hour' ? 5000 : 30_000,
    [key],
  )
}

export function mergeHistory(old: HistoryResponse | null, add: HistoryResponse, max: number): HistoryResponse {
  if (!old) return add
  if (!add.t.length) return old
  const series: Record<string, number[]> = {}
  for (const k of Object.keys(add.series)) series[k] = [...(old.series[k] ?? old.t.map(() => 0)), ...add.series[k]].slice(-max)
  return { interval_ms: add.interval_ms, t: [...old.t, ...add.t].slice(-max), series }
}

export function useStored<T>(key: string, initial: T, store: Storage = localStorage) {
  const [v, setV] = useState<T>(() => {
    try {
      const s = store.getItem(key)
      return s === null ? initial : JSON.parse(s)
    } catch {
      return initial
    }
  })
  useEffect(() => {
    try {
      store.setItem(key, JSON.stringify(v))
    } catch {
      /* full or blocked: keep it in memory */
    }
  }, [key, v, store])
  return [v, setV] as const
}
