import type { ReactNode } from 'react'
import { afterEach, expect, it, vi } from 'vitest'
import { render, screen, fireEvent, waitFor } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { recordingsAPI } from '@/api'
import { DraftContext } from '@/lib/source-draft'
import type { Adapter, RecordingListItem } from '@/types/api'
import { BroadcastGroups } from './broadcast-groups'

const navigate = vi.fn()
const permissions = new Set<string>()
vi.mock('@/hooks/use-permissions', () => ({ usePermissions: () => ({ can: (key: string) => permissions.has(key) }) }))
vi.mock('@tanstack/react-router', () => ({
  useNavigate: () => navigate,
  Link: ({ children, params }: { children: ReactNode; params: {watchId:string} }) => <a href={'/watches/' + params.watchId}>{children}</a>,
}))
const channel = 'f'.repeat(64)
const broadcast = '4'.repeat(64)
const watch = '1'.repeat(32)
const id = 'a'.repeat(32)
const adapter = { status: { id: 'chzzk', state: 'ready' }, descriptor: { id: 'chzzk', capabilities: ['watch'], input_schema: { fields: [{ key: 'channel', control: 'text' }] } } } as Adapter
const list = vi.spyOn(recordingsAPI, 'list')
const item = (record: string, group?: string, key = channel) => ({
  id: record, adapter_id: 'chzzk', watch_id: watch, started_at: '2026-12-26T00:00:00Z', title: 'Private custom label',
  source: { channel_key: key, channel_id: id, broadcast_key: group, title: 'Live <script>title</script>', category: 'Music' },
} as RecordingListItem)
function renderGroups(adapters = [adapter]) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  const setDraft = vi.fn()
  const onSelect = vi.fn()
  render(<QueryClientProvider client={client}><DraftContext.Provider value={{ setDraft }}>
    <BroadcastGroups adapters={adapters} channelKey={channel} onSelect={onSelect} onClear={vi.fn()} />
  </DraftContext.Provider></QueryClientProvider>)
  return { setDraft, onSelect }
}
afterEach(() => { list.mockReset(); permissions.clear(); navigate.mockReset() })
it('keeps paging when first recordings lack broadcast IDs and ignores duplicates or mismatched channels', async () => {
  list.mockResolvedValueOnce({ items: [item('1')], total: 3, next_cursor: 'next' })
  list.mockResolvedValueOnce({ items: [item('2', broadcast), item('2', broadcast), item('3', broadcast), item('4', broadcast, 'wrong')], total: 3, total_is_partial: true })
  const { onSelect } = renderGroups()
  fireEvent.click(await screen.findByRole('button', { name: '방송 더 불러오기' }))
  const selected = await screen.findByRole('button', { name: /Live <script>title/ })
  expect(selected).toHaveTextContent('현재 조회 2개')
  expect(selected.querySelector('script')).toBeNull()
  expect(screen.queryByText(/Private custom label/)).toBeNull()
  expect(screen.getByRole('status')).toHaveTextContent(/일부 정보/)
  expect(list).toHaveBeenLastCalledWith({ channel, limit: 100, cursor: 'next' })
  fireEvent.click(selected)
  expect(onSelect).toHaveBeenCalledWith(broadcast)
  expect(screen.queryByText(/자동 녹화 설정/)).toBeNull()
  expect(screen.queryByRole('link')).toBeNull()
})
it('deduplicates authorized monitoring origins and carries only the current channel ID into a new draft', async () => {
  for (const p of ['recording.create', 'watch.read', 'watch.manage']) permissions.add(p)
  list.mockResolvedValue({ items: [item('1'),item('2')], total: 2 })
  const { setDraft } = renderGroups()
  fireEvent.click(await screen.findByText(/조회한 녹화를 시작한 자동 녹화 설정 1개/))
  const links = screen.getAllByRole('link')
  expect(links).toHaveLength(1)
  expect(links[0]).toHaveAttribute('href', '/watches/'+watch)
  for (const [label, target] of [['CHZZK 녹화 설정', '/new'], ['자동 녹화 설정', '/watches/new']]) {
    fireEvent.click(screen.getByRole('button', { name: label }))
    expect(setDraft).toHaveBeenLastCalledWith({ destination: target, choice: { adapterId: 'chzzk', field: 'channel', name: 'CHZZK', value: id } })
    expect(navigate).toHaveBeenLastCalledWith({ to: target })
  }
})
it('hides actions for ambiguous plugin matches and prevents unknown channels from creating links', async () => {
  for (const p of ['recording.create', 'watch.read', 'watch.manage']) permissions.add(p)
  list.mockResolvedValue({ items: [item('1', broadcast, 'other'), {...item('2', broadcast),watch_id:undefined}], total: 2 })
  renderGroups([adapter, adapter])
  await waitFor(() => expect(screen.getByText(/Live <script>/)).toBeInTheDocument())
  expect(screen.queryByRole('button', { name: /녹화 설정/ })).toBeNull()
  expect(screen.queryByRole('link')).toBeNull()
})
