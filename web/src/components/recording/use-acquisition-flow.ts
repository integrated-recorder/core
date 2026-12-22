import { useEffect, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { recordingsAPI } from '@/api'
import type { AcquisitionFlowSnapshot } from '@/types/api'

type FlowState = { data?: AcquisitionFlowSnapshot; isError: boolean; id: string }
const limit = 96

// A new connection always begins with a full page. Revision numbers are
// engine-local and must not carry over a reconnect or generation change.
export function useAcquisitionFlow(recordingId: string, active: boolean) {
  const streaming = active && typeof EventSource !== 'undefined'
  const [state, setState] = useState<FlowState>({ id: recordingId, isError: false })
  const head = useQuery({
    queryKey: ['recording', recordingId, 'acquisition-flow', 'head'],
    queryFn: () => recordingsAPI.acquisitionFlow(recordingId, 0, limit),
    enabled: Boolean(recordingId) && !streaming,
    staleTime: 0,
  })

  useEffect(() => {
    if (!streaming || !recordingId) return
    let source: EventSource | undefined
    let retry: number | undefined
    let delay = 500
    function disconnect() {
      window.clearTimeout(retry)
      source?.close()
      source = undefined
    }
    function connect() {
      disconnect()
      if (document.hidden) return
      const stream = new EventSource(`/api/recordings/${encodeURIComponent(recordingId)}/acquisition-flow?limit=${limit}&stream=1`)
      source = stream
      let current: AcquisitionFlowSnapshot | undefined
      function restart() {
        if (source !== stream) return
        disconnect()
        setState(old => ({ id: recordingId, data: old.id === recordingId ? old.data : undefined, isError: true }))
        retry = window.setTimeout(connect, delay)
        delay = Math.min(15000, delay * 2)
      }
      stream.onopen = () => { current = undefined }
      stream.onmessage = event => {
        if (source !== stream) return
        let next: AcquisitionFlowSnapshot
        try { next = JSON.parse(event.data) } catch { restart(); return }
        if (!next || next.recording_id !== recordingId || !Array.isArray(next.actors)) { restart(); return }
        const full = Array.isArray(next.segments)
        if (current && full && current.flow_epoch !== next.flow_epoch) current = undefined
        if (current && next.flow_revision && next.flow_revision <= (current.flow_revision ?? 0)) return
        if (full) {
          current = next
        } else if (current && current.state_revision === next.state_revision) {
          current = { ...current, actors: next.actors, flow_revision: next.flow_revision }
        } else {
          restart()
          return
        }
        delay = 500
        setState({ id: recordingId, data: current, isError: false })
      }
      stream.onerror = () => {
        if (source !== stream) return
        // Normal server rotation uses EventSource's own reconnect path.
        if (stream.readyState === EventSource.CLOSED) restart()
      }
    }
    connect()
    document.addEventListener('visibilitychange', connect)
    return () => {
      document.removeEventListener('visibilitychange', connect)
      disconnect()
    }
  }, [recordingId, streaming])
  if (!streaming) return head
  return state.id === recordingId ? state : { data: undefined, isError: false }
}
