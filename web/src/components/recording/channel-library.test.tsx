import { afterEach, describe, expect, it, vi } from 'vitest'
import { fireEvent, render, screen, waitFor } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { channelsAPI } from '@/api/channels'
import { ChannelLibrary } from './channel-library'

const channel = (key: string, name: string) => ({ channel_key: key.repeat(64), channel_id: `id-${key}`, channel_name: name, adapter_id: 'soop', recording_count: 1, broadcast_count: 1, media_payload_size_bytes: 100, last_started_at: '2026-12-25T12:00:00Z' })
const list = vi.spyOn(channelsAPI, 'list')
afterEach(() => { list.mockReset() })

function renderLibrary(onSelect = vi.fn(), activeKey?: string) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  render(<QueryClientProvider client={client}><ChannelLibrary activeKey={activeKey} onSelect={onSelect} /></QueryClientProvider>)
  return onSelect
}

describe('channel library compact browsing', () => {
  it('keeps the channel list keyboard-scrollable, pages without losing the first page, and uses singular labels', async () => {
    const first = channel('a', 'Same name')
    const second = channel('b', 'Same name')
    list.mockResolvedValueOnce({ items: [first], total: 2, unclassified_count: 4, next_cursor: 'next' })
    list.mockResolvedValueOnce({ items: [second], total: 2, unclassified_count: 4 })
    const onSelect = renderLibrary()
    const region = await screen.findByRole('region', { name: '채널 목록' })
    expect(region.getAttribute('tabindex')).toBe('0')
    expect(region.className).toContain('max-h-40')
    expect(await screen.findByText('녹화 1개')).toBeTruthy()
    expect(screen.getByText('방송 1개')).toBeTruthy()
    fireEvent.click(screen.getByRole('button', { name: '채널 더 보기' }))
    await waitFor(() => expect(list).toHaveBeenCalledTimes(2))
    await screen.findByText(/id-b/)
    expect(screen.getByText(/id-a/)).toBeTruthy()
    fireEvent.click(screen.getByRole('button', { name: /Same name.*id-b/ }))
    expect(onSelect).toHaveBeenCalledWith(second)
  })

  it('shows the legacy-safe fallback if the channel endpoint is unavailable', async () => {
    list.mockRejectedValue(new Error('not found'))
    renderLibrary()
    await waitFor(() => expect(screen.getByRole('status')).toHaveTextContent('채널 목록을 사용할 수 없습니다'))
    expect(screen.getByRole('button', { name: /모든 채널/ })).toBeTruthy()
  })

  it('keeps the active channel and its counts visible while omitting zero-value labels', async () => {
    const selected = { ...channel('c', 'Active streamer'), recording_count: 2, broadcast_count: 0, channel_key: 'c'.repeat(64) }
    list.mockResolvedValue({ items: [selected], total: 1, unclassified_count: 0 })
    renderLibrary(vi.fn(), selected.channel_key)
    expect((await screen.findAllByText('Active streamer')).length).toBe(2)
    expect(screen.getAllByText('녹화 2개')).toHaveLength(2)
    expect(screen.queryByText('방송 0개')).toBeNull()
    expect(screen.queryByText(/채널 정보가 없는 기존 녹화/)).toBeNull()
    expect(screen.getByRole('button', { name: /Active streamer/ })).toHaveAttribute('aria-pressed', 'true')
  })
})

it('shows compact selectable channel chips with searchable navigation', async () => {
  const first = channel('a', 'Streamer')
  list.mockResolvedValue({ items: [first], total: 1, unclassified_count: 0 })
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  const onSelect = vi.fn()
  render(<QueryClientProvider client={client}><ChannelLibrary compact onSelect={onSelect} /></QueryClientProvider>)
  const chip = await screen.findByRole('button', { name: /Streamer/ })
  fireEvent.click(chip)
  expect(onSelect).toHaveBeenCalledWith(first)
  expect(screen.getByText('스트리머 채널')).toBeTruthy()
})
