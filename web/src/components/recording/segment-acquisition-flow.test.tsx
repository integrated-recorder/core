import { act, fireEvent, render, screen } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import type { AcquisitionFlowSnapshot } from '@/types/api'
import { SegmentAcquisitionFlow } from './segment-acquisition-flow'

const state = vi.hoisted(() => ({ data: undefined as AcquisitionFlowSnapshot | undefined }))
vi.mock('./use-acquisition-flow', () => ({ useAcquisitionFlow: () => ({ data: state.data, isError: false }) }))
vi.mock('@/i18n/provider', () => ({ useI18n: () => ({ locale: 'en-US', t: (key: string, values?: Record<string, string | number>) => key + (values ? JSON.stringify(values) : '') }) }))

function snapshot(count: number): AcquisitionFlowSnapshot {
  return {
    recording_id: 'test', capture_state: 'recording', live: true, archive_revision: 1, timeline_revision: 1,
    first_ordinal: 1, total_ordinals: count, start_ordinal: 1, has_older: false,
    segments: Array.from({ length: count }, (_, i) => ({
      track_id: 'main', source_epoch: 0, discontinuity_sequence: 0, sequence: i+1,
      presentation_ordinal: i+1, observed: true, state: i % 3 === 0 ? 'present' : i % 3 === 1 ? 'pending' : 'unresolved',
    })),
    actors: [], counts: { present: 15, pending: 7, unresolved: 2, fetching: 1 },
  }
}
afterEach(() => { vi.useRealTimers(); vi.restoreAllMocks() })

describe('segment acquisition flow', () => {
  it('limits live cells to the newest 96 and uses server counts', () => {
    state.data = snapshot(120)
    render(<SegmentAcquisitionFlow recordingId="test" active />)
    const cells = screen.getAllByTestId('flow-segment')
    expect(cells).toHaveLength(96)
    expect(cells[0]).toHaveAttribute('data-ordinal', '25')
    expect(cells[95]).toHaveAttribute('data-ordinal', '120')
    expect(screen.getByText('15')).toBeInTheDocument()
  })

  it('fills fetching cells using actual byte counts and omits recovery markers', () => {
    state.data = snapshot(3)
    state.data.segments[0]!.recovered = true
    state.data.actors = [{ actor_id: 'attempt1', node_id: 'n', node_label: 'Node', worker_id: 'W1',
      acquisition_class: 'live', track_id: 'main', source_epoch: 0, discontinuity_sequence: 0, sequence: 2,
      presentation_ordinal: 2, state: 'fetching', received_bytes: 25, total_bytes: 100 }]
    render(<SegmentAcquisitionFlow recordingId="test" active />)
    expect(screen.getByTestId('flow-worker-ring-W1')).toHaveAttribute('data-presentation-ordinal', '2')
    expect(screen.getAllByTestId('flow-segment')[1]).toHaveStyle({ '--fraction': '0.25' })
    fireEvent.click(screen.getAllByTestId('flow-segment')[0]!)
    expect(screen.getByRole('status').textContent).not.toMatch(/recovered/i)
  })

  it('keeps unknown byte totals indeterminate and exposes received bytes to assistive technology', () => {
    state.data = snapshot(2)
    state.data.actors = [{ actor_id: 'attempt-unknown', node_id: 'n', node_label: 'Node', worker_id: 'W1',
      acquisition_class: 'live', track_id: 'main', source_epoch: 0, discontinuity_sequence: 0, sequence: 2,
      presentation_ordinal: 2, state: 'fetching', received_bytes: 8192 }]
    render(<SegmentAcquisitionFlow recordingId="test" active />)
    const cell = screen.getAllByTestId('flow-segment')[1]!
    expect(cell).toHaveAttribute('data-progress', 'unknown')
    expect(cell).toHaveClass('sf-busy')
    const expectedBytes = new Intl.NumberFormat('en-US', { style: 'unit', unit: 'byte', unitDisplay: 'short', maximumFractionDigits: 0 }).format(8192)
    expect(cell).toHaveAttribute('aria-description', expectedBytes)
  })

  it('shows recently released workers as separate fading traces without active progress', () => {
    state.data = snapshot(1)
    state.data.counts = { present: 1, pending: 0, unresolved: 0, fetching: 0 }
    state.data.recent_workers = [{ actor_id: 'released-1', node_id: 'local', node_label: 'Local', worker_id: 'W1',
      acquisition_class: 'live', track_id: 'main', source_epoch: 0, discontinuity_sequence: 0, sequence: 1, presentation_ordinal: 1 }]
    render(<SegmentAcquisitionFlow recordingId="test" active />)
    const ring = screen.getByTestId('flow-worker-ring-W1')
    expect(ring).toHaveClass('sf-recent')
    expect(ring).toHaveAttribute('data-recently-released', 'true')
    expect(ring.textContent).toContain('detail.flow.recentlyActiveWorker')
    expect(screen.getAllByTestId('flow-segment')[0]).toHaveClass('sf-present')
    expect(screen.getAllByTestId('flow-segment')[0]).not.toHaveAttribute('data-progress')
    expect(document.querySelector('.sf-count-fetching')).toHaveTextContent('0')
  })

  it('briefly marks a canonical transition to present so fast finishes remain visible', () => {
    state.data = snapshot(1)
    state.data.segments[0]!.state = 'pending'
    const view = render(<SegmentAcquisitionFlow recordingId="test" active />)
    expect(screen.getAllByTestId('flow-segment')[0]).not.toHaveClass('sf-complete')
    state.data = snapshot(1)
    state.data.segments[0]!.state = 'present'
    view.rerender(<SegmentAcquisitionFlow recordingId="test" active />)
    expect(screen.getAllByTestId('flow-segment')[0]).toHaveClass('sf-complete')
  })

  it('starts with a fresh baseline when the same coordinate belongs to a different recording', () => {
    state.data = snapshot(1)
    state.data.segments[0]!.state = 'pending'
    const view = render(<SegmentAcquisitionFlow recordingId="test" active />)
    state.data = { ...snapshot(1), recording_id: 'next' }
    view.rerender(<SegmentAcquisitionFlow recordingId="next" active />)
    expect(screen.getByTestId('flow-segment')).not.toHaveClass('sf-complete')
  })

  it('expires earlier completion markers even if more cells finish before the animation ends', () => {
    vi.useFakeTimers()
    state.data = snapshot(3)
    const view = render(<SegmentAcquisitionFlow recordingId="test" active />)
    const mark = (index: number) => {
      state.data = { ...state.data!, segments: state.data!.segments.map((s, i) => i === index ? { ...s, state: 'present' } : s) }
      view.rerender(<SegmentAcquisitionFlow recordingId="test" active />)
    }
    mark(1)
    act(() => vi.advanceTimersByTime(180))
    mark(2)
    act(() => vi.advanceTimersByTime(100))
    expect(screen.getAllByTestId('flow-segment')[1]).not.toHaveClass('sf-complete')
    expect(screen.getAllByTestId('flow-segment')[2]).toHaveClass('sf-complete')
    act(() => vi.advanceTimersByTime(180))
    expect(screen.getAllByTestId('flow-segment')[2]).not.toHaveClass('sf-complete')
  })

  it('keeps simultaneous actors on one segment from exactly covering each other', () => {
    state.data = snapshot(1)
    state.data.segments[0]!.state = 'pending'
    const actor = (worker_id: string, actor_id: string) => ({ actor_id, node_id: 'n', node_label: 'Node', worker_id,
      acquisition_class: 'live' as const, track_id: 'main', source_epoch: 0, discontinuity_sequence: 0, sequence: 1,
      presentation_ordinal: 1, state: 'fetching' as const, received_bytes: 10 })
    state.data.actors = [actor('W1', 'a1'), actor('W2', 'a2')]
    render(<SegmentAcquisitionFlow recordingId="test" active />)
    expect(screen.getByTestId('flow-worker-ring-W1')).toHaveStyle({ left: '1px' })
    expect(screen.getByTestId('flow-worker-ring-W2')).toHaveStyle({ left: '5px' })
  })

  it('keeps an in-flight DVR inspection visible over an already saved cell', () => {
    state.data = snapshot(1)
    state.data.actors = [{ actor_id: 'dvr-1', node_id: 'n', node_label: 'Node', worker_id: 'D1',
      acquisition_class: 'historical', track_id: 'main', source_epoch: 0, discontinuity_sequence: 0, sequence: 1,
      presentation_ordinal: 1, state: 'fetching', received_bytes: 4096 }]
    render(<SegmentAcquisitionFlow recordingId="test" active />)
    const cell = screen.getAllByTestId('flow-segment')[0]!
    expect(cell).toHaveClass('sf-present')
    expect(cell).not.toHaveAttribute('data-progress')
    expect(screen.getByTestId('flow-worker-ring-D1')).toHaveClass('sf-worker-historical')
    expect(screen.getByTestId('flow-worker-ring-D1').textContent).toContain('detail.flow.historicalWorker')
  })

  it('clips live and DVR brackets to their matching contiguous cells', () => {
    const rect = (left: number, right: number) => ({ left, right, top: 0, bottom: 100, width: right - left, height: 100, x: left, y: 0, toJSON: () => ({}) }) as DOMRect
    vi.spyOn(HTMLElement.prototype, 'getBoundingClientRect').mockImplementation(function (this: HTMLElement) {
      if (this.classList.contains('sf-cells')) return rect(16, 136)
      return rect(0, 500)
    })
    state.data = snapshot(5)
    state.data.segments[2]!.track_id = 'other'
    state.data.windows = [{ id: 'dvr', kind: 'historical', label: 'DVR', track_id: 'main',
      source_epoch: 0, discontinuity_sequence: 0, first_sequence: 2, last_sequence: 4,
      segment_count: 3, observed_at: '2026-01-01T00:00:00Z' }]
    render(<SegmentAcquisitionFlow recordingId="test" active />)
    const brackets = screen.getAllByTestId('flow-live-window')
    expect(brackets).toHaveLength(2)
    expect(brackets[0]).toHaveStyle({ left: '44px', width: '20px' })
    expect(brackets[1]).toHaveStyle({ left: '88px', width: '20px' })
    expect(brackets[0]).toHaveClass('sf-window-other', 'sf-start')
    expect(brackets[1]).toHaveClass('sf-window-other', 'sf-end')
  })

  it('pins the viewed cells and buffers a bounded number of new segments until returning', () => {
    vi.useFakeTimers()
    state.data = snapshot(100)
    const view = render(<SegmentAcquisitionFlow recordingId="test" active />)
    const scroll = screen.getByTestId('flow-scroll')
    fireEvent.pointerDown(scroll, { pointerType: 'touch' })
    fireEvent.pointerUp(scroll, { pointerType: 'touch' })
    state.data = snapshot(250)
    view.rerender(<SegmentAcquisitionFlow recordingId="test" active />)
    expect(screen.getAllByTestId('flow-segment')[0]).toHaveAttribute('data-ordinal', '5')
    expect(screen.getAllByTestId('flow-segment')).toHaveLength(138)
    act(() => { vi.advanceTimersByTime(5100) })
    act(() => { vi.advanceTimersByTime(1500) })
    expect(screen.getAllByTestId('flow-segment')[0]).toHaveAttribute('data-ordinal', '155')
  })

  it('resets the return delay when browsing continues', () => {
    vi.useFakeTimers()
    state.data = snapshot(3)
    render(<SegmentAcquisitionFlow recordingId="test" active />)
    const scroll = screen.getByTestId('flow-scroll')
    fireEvent.wheel(scroll, { deltaX: 1 })
    act(() => { vi.advanceTimersByTime(4000) })
    fireEvent.wheel(scroll, { deltaX: 1 })
    act(() => { vi.advanceTimersByTime(4000) })
    expect(screen.getByText(/detail.flow.browsing/)).toBeInTheDocument()
  })
})
