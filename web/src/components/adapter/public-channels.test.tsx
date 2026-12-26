import { Profiler } from 'react'
import { fireEvent, render, screen, waitFor } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { beforeEach, describe, expect, it, vi } from 'vitest'
import { publicSampleLimit } from '@/lib/source-links'
import type { Adapter, AdapterDescriptor, WatchView } from '@/types/api'
import { PublicChannels } from './public-channels'
import { WatchForm } from '@/components/watch/watch-form'

const mocks = vi.hoisted(() => ({ list: vi.fn() }))
vi.mock('@/api', async importOriginal => {
  const api = await importOriginal<typeof import('@/api')>()
  return { ...api, adaptersAPI: { ...api.adaptersAPI, resources: mocks.list } }
})
vi.mock('@/components/adapter/source-link', () => ({ SourceObservationPanel: () => null }))
vi.mock('@/hooks/use-source-preview', () => ({ useSourcePreview: () => ({}) }))

const descriptor: AdapterDescriptor = {
  id: 'chzzk', name: 'CHZZK', version: '1.0.0', protocol_version: 1,
  input_schema: { fields: [{ control: 'text', label: '채널 ID', key: 'channel', required: true }] },
  configuration_schema: { fields: [] }, media_types: ['hls'], capabilities: ['resource_browse', 'resolve', 'watch'],
  // The Go wire format of a zero-valued resource schema can include null.
  resource_types: JSON.parse('[{"type":"channel","configuration_schema":{"fields":null}}]'),
}
const adapter: Adapter = {
  status: { id: 'chzzk', state: 'ready', generation: 4 }, descriptor,
  trust: { reviewed: true, publisher: 'first_party', authority: 'official', provenance: 'registry' },
}
const channel = 'a'.repeat(32)
const entry = { resource_type: 'channel', resource_id: channel, display_name: '처음 보는 채널' }
function wrap(node: React.ReactNode) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  return render(<QueryClientProvider client={client}>{node}</QueryClientProvider>)
}

describe('Public channel shortcuts', () => {
  beforeEach(() => {
    mocks.list.mockReset().mockResolvedValue({ items: [
      entry, entry, { ...entry, resource_id: 'bad' }, { ...entry, resource_type: 'other', resource_id: 'b'.repeat(32) },
      { ...entry, resource_id: 'c'.repeat(32), parent: { resource_type: 'channel', resource_id: channel } },
    ] })
  })
  it('only applies to a compatible flat channel descriptor with no resource configuration', () => {
    expect(publicSampleLimit(adapter)).toBe(20)
    for (const change of [
      { id: 'other' }, { capabilities: [] }, { input_schema: { fields: [] } },
      { resource_types: [{ type: 'channel', parent_types: ['group'] }] },
      { resource_types: [{ type: 'channel', configuration_schema: descriptor.input_schema }] },
    ]) expect(publicSampleLimit({ ...adapter, descriptor: { ...descriptor, ...change } })).toBeUndefined()
  })
  it('filters only the public sample and passes just one validated ID to the form', async () => {
    const select = vi.fn()
    wrap(<PublicChannels adapter={adapter} limit={20} onSelect={select} />)
    const filter = await screen.findByRole('searchbox')
    expect(screen.getAllByRole('listitem')).toHaveLength(1)
    fireEvent.change(filter, { target: { value: 'not listed' } })
    expect(screen.getByText('현재 목록에 일치하는 채널이 없습니다.')).toBeVisible()
    fireEvent.change(filter, { target: { value: '채널' } })
    fireEvent.click(screen.getByRole('button', { name: /처음 보는 채널/ }))
    expect(select).toHaveBeenCalledWith({ adapterId: 'chzzk', name: 'CHZZK', field: 'channel', value: channel })
    expect(mocks.list).toHaveBeenCalledTimes(1)
    expect(mocks.list).toHaveBeenCalledWith('chzzk', { resource_type: 'channel', limit: 20 })
  })
  it('requires explicit loading for local plugins and never prints a raw error', async () => {
    mocks.list.mockRejectedValueOnce(new Error('opaque-upstream-data'))
    wrap(<PublicChannels adapter={{ ...adapter, trust: undefined }} limit={20} onSelect={vi.fn()} />)
    expect(mocks.list).not.toHaveBeenCalled()
    fireEvent.click(screen.getByRole('button', { name: '목록 불러오기' }))
    const retry = await screen.findByRole('button', { name: '다시 시도' })
    expect(document.body.textContent).not.toContain('opaque-upstream-data')
    fireEvent.click(retry)
    expect(await screen.findByRole('button', { name: /처음 보는 채널/ })).toBeVisible()
    expect(document.body.textContent).not.toContain('opaque-upstream-data')
  })
  it('lets operators change the channel while keeping their watch title and clearing an old resource', async () => {
    const old = 'd'.repeat(32)
    const submit = vi.fn()
    const watch: WatchView = {
      id: 'example', adapter_id: 'chzzk', input: { channel: old }, title: '직접 지정',
      resource: { resource_type: 'channel', resource_id: old }, state: 'offline', enabled: true,
      input_secret_configured: {}, check_interval_seconds: 10, preview_mode: 'disabled', created_at: '', updated_at: '',
    }
    const committed: string[] = []
    wrap(<Profiler id="watch" onRender={() => {
      const input = screen.queryByLabelText<HTMLInputElement>(/채널 ID/)
      if (input && document.querySelector('button[aria-expanded="false"]')) committed.push(input.value)
    }}>
      <WatchForm watch={watch} adapter={adapter} schema={descriptor.input_schema} onSubmit={submit} submitLabel="시험 저장" />
    </Profiler>)
    const choose = async () => {
      fireEvent.click(screen.getByRole('button', { name: '리소스 찾아보기' }))
      const option = await screen.findByRole('button', { name: /처음 보는 채널/ })
      committed.length = 0
      fireEvent.click(option)
      // The first commit with the picker closed must already submit this ID.
      expect(committed[0]).toBe(channel)
      expect(screen.getByLabelText(/채널 ID/)).toHaveValue(channel)
    }
    await choose()
    fireEvent.change(screen.getByLabelText(/채널 ID/), { target: { value: old } })
    await choose()
    fireEvent.click(screen.getByRole('button', { name: '시험 저장' }))
    await waitFor(() => expect(submit).toHaveBeenCalledWith(expect.objectContaining({ input: { channel }, title: '직접 지정', clear_resource: true })))
    expect(submit.mock.calls[0][0]).not.toHaveProperty('resource')
  })
})
