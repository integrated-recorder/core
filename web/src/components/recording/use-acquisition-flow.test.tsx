import { act, renderHook } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { afterEach, expect, it, vi } from 'vitest'
import { recordingsAPI } from '@/api'
import { useAcquisitionFlow } from './use-acquisition-flow'

class Source {
  static CLOSED = 2
  static latest: Source
  readyState = 1
  close = vi.fn()
  onopen = () => {}
  onmessage = (_event: {data: string}) => { void _event }
  onerror = () => {}
  constructor(public url: string) { Source.latest = this }
  open() { act(() => this.onopen()) }
  send(data: object) { act(() => this.onmessage({ data: JSON.stringify({ recording_id: 'demo', actors: [], ...data }) })) }
}
afterEach(() => { vi.useRealTimers(); vi.unstubAllGlobals(); vi.restoreAllMocks() })
it('retains the media page on progress, rejects stale revisions and resynchronizes after reconnect', () => {
  vi.useFakeTimers()
  vi.stubGlobal('EventSource', Source)
  const fetch = vi.spyOn(recordingsAPI, 'acquisitionFlow')
  const client = new QueryClient()
  const hook = renderHook(() => useAcquisitionFlow('demo', true), {
    wrapper: ({children}) => <QueryClientProvider client={client}>{children}</QueryClientProvider>,
  })
  const source = Source.latest
  expect(source.url).toContain('stream=1')
  source.open()
  source.send({segments: [], flow_revision: 9, state_revision: 9})
  const page = hook.result.current.data?.segments
  source.send({actors: [{received_bytes: 34}], flow_revision: 10, state_revision: 9})
  expect(hook.result.current.data?.segments).toBe(page)
  source.send({flow_revision: 8, state_revision: 9})
  expect(hook.result.current.data?.actors[0]?.received_bytes).toBe(34)
  source.send({flow_revision: 11, state_revision: 11})
  expect(source.close).toHaveBeenCalled()
  act(() => vi.advanceTimersByTime(550))
  Source.latest.send({segments: [], flow_revision: 1, state_revision: 1})
  source.send({segments: [], flow_revision: 20, state_revision: 20})
  expect(hook.result.current.data?.flow_revision).toBe(1)
  Source.latest.send({segments: [{ordinal: 5}], flow_epoch: 'replacement', flow_revision: 1, state_revision: 1})
  expect(hook.result.current.data?.segments).toEqual([{ordinal: 5}])
  expect(fetch).not.toHaveBeenCalled()
  hook.unmount()
  expect(Source.latest.close).toHaveBeenCalled()
})

it('shows a released worker on the first live page, then suppresses recent workers in a reconnect baseline', () => {
  vi.useFakeTimers()
  vi.stubGlobal('EventSource', Source)
  const client = new QueryClient()
  const hook = renderHook(() => useAcquisitionFlow('demo', true), {
    wrapper: ({children}) => <QueryClientProvider client={client}>{children}</QueryClientProvider>,
  })
  const recent = { actor_id: 'released-1', node_id: 'local', node_label: 'Local', worker_id: 'W1', acquisition_class: 'live',
    track_id: 'main', source_epoch: 2, discontinuity_sequence: 1, sequence: 11, presentation_ordinal: 47 }
  const segment = {track_id:'main',source_epoch:2,discontinuity_sequence:1,sequence:11,presentation_ordinal:47,state:'present',observed:true}
  Source.latest.open()
  Source.latest.send({segments: [segment], flow_revision: 20, state_revision: 20, recent_workers: [recent]})
  expect(hook.result.current.data?.recent_workers).toEqual([recent])

  Source.latest.readyState = Source.CLOSED
  act(() => Source.latest.onerror())
  act(() => vi.advanceTimersByTime(550))
  const reconnect = Source.latest
  reconnect.open()
  reconnect.send({segments: [segment], flow_revision: 21, state_revision: 20, recent_workers: [recent]})
  expect(hook.result.current.data?.recent_workers).toEqual([])
  reconnect.send({actors: [], flow_revision: 22, state_revision: 20, recent_workers: [recent]})
  expect(hook.result.current.data?.recent_workers).toEqual([])
  reconnect.send({segments: [{...segment,sequence:12,presentation_ordinal:48}], flow_revision: 23, state_revision: 21,
    recent_workers: [{...recent, actor_id:'released-2',sequence:12,presentation_ordinal:48}]})
  expect(hook.result.current.data?.recent_workers?.map(worker => worker.actor_id)).toEqual(['released-2'])
  hook.unmount()
})

it('shows recent workers after the initial live connection but suppresses a reconnect baseline', () => {
  vi.useFakeTimers()
  vi.stubGlobal('EventSource', Source)
  const client = new QueryClient()
  const hook = renderHook(() => useAcquisitionFlow('demo', true), {
    wrapper: ({children}) => <QueryClientProvider client={client}>{children}</QueryClientProvider>,
  })
  const recent = { actor_id: 'released-1', node_id: 'local', node_label: 'Local', worker_id: 'W1', acquisition_class: 'live',
    track_id: 'main', source_epoch: 2, discontinuity_sequence: 1, sequence: 11, presentation_ordinal: 47 }
  Source.latest.open()
  Source.latest.send({segments: [{track_id:'main',source_epoch:2,discontinuity_sequence:1,sequence:11,presentation_ordinal:47,state:'present',observed:true}],
    flow_revision: 20, state_revision: 20, recent_workers: [recent]})
  expect(hook.result.current.data?.recent_workers).toEqual([recent])

  Source.latest.readyState = Source.CLOSED
  act(() => Source.latest.onerror())
  act(() => vi.advanceTimersByTime(550))
  const reconnect = Source.latest
  reconnect.open()
  reconnect.send({segments: [{track_id:'main',source_epoch:2,discontinuity_sequence:1,sequence:11,presentation_ordinal:47,state:'present',observed:true}],
    flow_revision: 21, state_revision: 20, recent_workers: [recent]})
  expect(hook.result.current.data?.recent_workers).toEqual([])
  reconnect.send({actors: [], flow_revision: 22, state_revision: 20, recent_workers: [recent]})
  expect(hook.result.current.data?.recent_workers).toEqual([])
  reconnect.send({segments: [{track_id:'main',source_epoch:2,discontinuity_sequence:1,sequence:12,presentation_ordinal:48,state:'present',observed:true}],
    flow_revision: 23, state_revision: 21, recent_workers: [{...recent, actor_id:'released-2',sequence:12,presentation_ordinal:48}]})
  expect(hook.result.current.data?.recent_workers?.map(worker => worker.actor_id)).toEqual(['released-2'])
  hook.unmount()
})
