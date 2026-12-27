import { useCallback, useEffect, useMemo, useState } from 'react'
import { api, APIError } from '@/api/client'
import { previewChannel, recognizedField, trustedSource } from '@/lib/source-links'
import type { Adapter } from '@/types/api'

export type SourceObservation = {
  state: 'offline' | 'live'
  active_recording?: { id: string; confidence: 'broadcast' | 'channel' }
  active_check_unavailable?: boolean
  channel_id?: string
  channel_name?: string
  category?: string
  title?: string
  started_at?: string
  access?: 'public' | 'age_restricted'
}
type Target = { key: string }
type Result = { target: Target; sequence: number; observation?: SourceObservation; error?: string }

// Public channel IDs only. Do not expose input secrets, signed URLs or resource
// scopes to speculative checks. Never store a result in a cross-account cache.
export function useSourcePreview(adapter: Adapter | undefined, value: unknown, manual = false) {
  const id = adapter?.status.id ?? ''
  const field = recognizedField(id)
  const channel = typeof value === 'string' ? previewChannel(id, value) : undefined
  const enabled = Boolean(adapter && channel && field && adapter.status.state === 'ready' &&
    adapter.descriptor?.id === id && adapter.descriptor.capabilities?.includes('watch') &&
    adapter.descriptor.input_schema.fields.some(item => item.key === field && item.control === 'text'))
  const automatic = Boolean(enabled && !manual && adapter && trustedSource(adapter))
  const key = enabled ? JSON.stringify([id, channel, adapter?.status.generation, adapter?.descriptor?.version, automatic]) : ''
  // An explicit click belongs only to the current, uninterrupted selection.
  // A→B→A must not reuse A's previous permission or display its old result.
  const target = useMemo(() => key ? { key } : undefined, [key])
  const [requested, setRequested] = useState<{ target?: Target; sequence: number }>({ sequence: 0 })
  const request = useCallback(() => setRequested(last => ({ target, sequence: last.sequence + 1 })), [target])
  const [result, setResult] = useState<Result>()
  const active = target && (automatic || requested.target === target) ? target : undefined
  const sequence = requested.sequence
  useEffect(() => {
    if (!active || !field || !channel) return
    const controller = new AbortController()
    let retry: number | undefined
    const check = async (allowRetry: boolean) => {
      try {
        const observation = await api<SourceObservation>('/api/adapters/' + encodeURIComponent(id) + '/preview', {
          method: 'POST', body: { input: { [field]: channel } }, signal: controller.signal, cache: 'no-store',
        })
        if (!controller.signal.aborted) setResult({ target: active, sequence, observation })
      } catch (error) {
        if (controller.signal.aborted) return
        if (allowRetry && error instanceof APIError && error.errorCode === 'source_busy') {
          retry = window.setTimeout(() => void check(false), 1000)
          return
        }
        const code = error instanceof APIError && error.errorCode?.startsWith('source_') ? error.errorCode.slice(7) : 'unavailable'
        setResult({ target: active, sequence, error: code })
      }
    }
    const timer = window.setTimeout(() => void check(true), automatic ? 450 : 0)
    return () => { controller.abort(); clearTimeout(timer); clearTimeout(retry) }
  }, [channel, field, id, active, sequence, automatic])
  const current = result && result.target === active && result.sequence === sequence ? result : undefined
  return { enabled, request, loading: Boolean(active && !current), observation: current?.observation, error: current?.error, adapterId: id, channel }
}
