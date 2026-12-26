import { describe, expect, it, vi } from 'vitest'
import { render, screen } from '@testing-library/react'
import { createElement, type AnchorHTMLAttributes, type ReactNode } from 'react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { RecordingListIdentity, RecordingTitle } from './list-identity'
import type { Adapter, RecordingListItem } from '@/types/api'

vi.mock('@tanstack/react-router', () => ({
  Link: ({ to, params, children, ...props }: { to: string; params: { recordingId: string }; children: ReactNode } & AnchorHTMLAttributes<HTMLAnchorElement>) => createElement('a', { ...props, href: `${to}/${params.recordingId}` }, children),
}))

const realListWireShape: RecordingListItem = {
  id: 'rec-1', title: 'Concert', adapter_id: 'owncast', adapter_name: 'Owncast', state: 'stopped',
  resource_type: 'channel', resource_id: 'demo', tags: ['important'], created_at: '2026-09-27T00:00:00Z',
  started_at: '2026-09-27T00:00:00Z', duration_seconds: 123, archive_size_bytes: 1234,
  media_payload_size_bytes: 1000, manifest_size_bytes: 100, init_payload_size_bytes: 134,
  segment_count: 4, init_segment_count: 1, manifest_snapshot_count: 3, gap_count: 0,
  gap_segment_count: 0, gap_duration_seconds: null, integrity: 'verified',
}

describe('recording list flat API contract', () => {
  it('renders adapter_name and top-level resource metadata from the list DTO', () => {
    render(<QueryClientProvider client={new QueryClient()}><RecordingListIdentity item={realListWireShape} /></QueryClientProvider>)
    expect(screen.getByText('Owncast')).toBeTruthy()
    expect(screen.getByText('channel / demo')).toBeTruthy()
  })

  it('uses the streamer channel name when legacy resource fields are empty', () => {
    render(<QueryClientProvider client={new QueryClient()}><RecordingListIdentity item={{ ...realListWireShape, resource_type: undefined, resource_id: undefined, source: { channel_key: 'a'.repeat(64), channel_id: 'demo', channel_name: 'Streamer display name' } }} /></QueryClientProvider>)
    expect(screen.getByText('Streamer display name')).toBeTruthy()
    expect(screen.queryByText('—')).toBeNull()
  })

  it('keeps a compact two-line title and exposes the full recording ID to assistive technology', () => {
    const queryClient = new QueryClient()
    const recordingId = 'rec_1234567890abcdef0123456789abcdef'
    render(<QueryClientProvider client={queryClient}><RecordingTitle compact recordingId={recordingId} title="User selected a long recording title that should wrap to two lines" adapter={{ status: { id: 'owncast' } } as Adapter} /></QueryClientProvider>)
    const link = screen.getByRole('link', { name: `User selected a long recording title that should wrap to two lines, ${recordingId}` })
    expect(link.getAttribute('style')).toContain('-webkit-line-clamp: 2')
    expect(link).toHaveAttribute('title', `User selected a long recording title that should wrap to two lines · ${recordingId}`)
    expect(screen.getByText(recordingId)).toHaveAttribute('aria-label', recordingId)
  })
})
