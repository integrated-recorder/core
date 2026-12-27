import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { SourceLink } from './source-link'
import { DraftContext } from '@/lib/source-draft'
import type { Adapter, PluginRegistryStatus } from '@/types/api'
import type { SourceObservation } from '@/hooks/use-source-preview'

const mocks = vi.hoisted(() => ({
  navigate: vi.fn(), toast: vi.fn(), permissions: new Set<string>(),
  observation: {} as Record<string, unknown>, previewError: '',
  registry: {} as Record<string, unknown>, requests: [] as { path: string; body: unknown }[],
}))
vi.mock('@tanstack/react-router', async original => ({
  ...await original<typeof import('@tanstack/react-router')>(),
  useNavigate: () => mocks.navigate,
  Link: ({ children, to, onClick, ...props }: React.AnchorHTMLAttributes<HTMLAnchorElement> & { to: string }) =>
    <a {...props} href={to} onClick={event => { event.preventDefault(); onClick?.(event) }}>{children}</a>,
}))
vi.mock('@/hooks/use-permissions', () => ({ usePermissions: () => ({ can: (permission: string) => mocks.permissions.has(permission) }) }))
vi.mock('@/components/ui/use-toast', () => ({ useToast: () => ({ toast: mocks.toast }) }))

const channel = 'c'.repeat(32)
const url = 'https://chzzk.naver.com/live/' + channel
const adapter: Adapter = {
  status: { id: 'chzzk', state: 'ready', generation: 1 },
  descriptor: {
    id: 'chzzk', name: 'CHZZK', version: '1.0.0', protocol_version: 1,
    capabilities: ['resolve', 'watch'], input_schema: { fields: [{ key: 'channel', control: 'text', label: 'Channel', required: true }] },
    configuration_schema: { fields: [] }, media_types: ['hls'],
  },
  trust: { provenance: 'registry', authority: 'official', publisher: 'first_party', reviewed: true },
}
const registry: PluginRegistryStatus = {
  state: 'ready', plugins: [{ id: 'chzzk', type: 'source', name: 'CHZZK', available_version: '1.0.0', installed: false, update_available: false }],
}
function response(body: unknown, status = 200) {
  return { ok: status < 400, status, headers: new Headers({ 'content-type': 'application/json' }), json: async () => body } as Response
}
const fetchMock = vi.fn(async (path: string, options?: RequestInit) => {
  const body = typeof options?.body === 'string' ? JSON.parse(options.body) : undefined
  mocks.requests.push({ path, body })
  if (path.endsWith('/preview')) return mocks.previewError
    ? response({ error_code: mocks.previewError }, 403) : response(mocks.observation)
  if (path === '/api/adapters') return response([adapter])
  if (path === '/api/recordings') return response({ id: 'recording-1' })
  if (path === '/api/watches') return response({ id: 'watch-1' })
  if (path === '/api/runtime/plugins') return response(mocks.registry)
  if (path.endsWith('/install')) return response({ ...registry, plugins: [{ ...registry.plugins[0], installed: true, installed_version: '1.0.0' }] })
  throw new Error('Unexpected request ' + path)
})
function mount(adapters: Adapter[] | undefined = [adapter], mode: 'record' | 'watch' = 'record') {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false, gcTime: 0 }, mutations: { retry: false } } })
  const setDraft = vi.fn()
  const element = (sources?: Adapter[]) => <QueryClientProvider client={client}><DraftContext.Provider value={{ setDraft }}>
    <SourceLink adapters={sources} mode={mode} />
  </DraftContext.Provider></QueryClientProvider>
  const view = render(element(adapters))
  const paste = () => fireEvent.change(screen.getByRole('textbox', { name: '방송 주소로 시작' }), { target: { value: url } })
  return { ...view, paste, setDraft, updateAdapters: (sources: Adapter[]) => view.rerender(element(sources)) }
}
beforeEach(() => {
  vi.clearAllMocks()
  mocks.permissions.clear()
  ;['recording.create', 'recording.read', 'watch.read', 'watch.manage', 'plugin.configure', 'plugin.manage'].forEach(p => mocks.permissions.add(p))
  mocks.observation = { state: 'live', title: 'Live title', channel_name: 'Streamer', access: 'public' } satisfies SourceObservation
  mocks.previewError = ''
  mocks.registry = registry
  mocks.requests.length = 0
  vi.stubGlobal('fetch', fetchMock)
})
afterEach(() => { cleanup(); vi.unstubAllGlobals() })
const requests = (path: string) => mocks.requests.filter(request => request.path === path)

describe('source link quick actions', () => {
  it('offers the existing broadcast and starts a separate recording only on explicit selection', async () => {
    mocks.observation = { state: 'live', active_recording: { id: 'existing', confidence: 'broadcast' } }
    const view = mount()
    view.paste()
    expect(await screen.findByText('이 방송을 이미 녹화하고 있습니다.')).toBeInTheDocument()
    expect(screen.getByRole('link', { name: '기존 녹화 열기' })).toHaveAttribute('href', '/recordings/$recordingId')
    expect(requests('/api/recordings')).toHaveLength(0)
    fireEvent.click(screen.getByRole('button', { name: '별도로 한 건 더 녹화' }))
    await waitFor(() => expect(requests('/api/recordings')).toHaveLength(1))
    expect(requests('/api/recordings')[0].body).toMatchObject({ adapter_id: 'chzzk', input: { channel }, preview_mode: 'segment' })
    expect(requests('/api/recordings')[0].body).not.toHaveProperty('check_active')
  })

  it.each([false, true])('uses the optional title only when explicitly supplied (%s)', async custom => {
    const view = mount()
    view.paste()
    await screen.findByText('Live title')
    if (custom) {
      fireEvent.click(screen.getByRole('button', { name: '제목 직접 지정' }))
      fireEvent.change(screen.getByLabelText(/녹화 제목/), { target: { value: '  My title  ' } })
    }
    fireEvent.click(screen.getByRole('button', { name: '녹화 시작' }))
    await waitFor(() => expect(requests('/api/recordings')).toHaveLength(1))
    const body = requests('/api/recordings')[0].body
    expect(body).toMatchObject({ adapter_id: 'chzzk', input: { channel }, check_active: true, preview_mode: 'segment' })
    if (custom) expect(body).toHaveProperty('title', 'My title')
    else expect(body).not.toHaveProperty('title')
  })

  it('hands an unreviewed source to the form without an implicit lookup', async () => {
    const view = mount([{ ...adapter, trust: { ...adapter.trust!, reviewed: false } }])
    view.paste()
    await screen.findByText(/자동으로 조회하지 않습니다/)
    await new Promise(resolve => setTimeout(resolve, 600))
    expect(requests('/api/adapters/chzzk/preview')).toHaveLength(0)
    fireEvent.click(screen.getByRole('button', { name: /CHZZK.*계속/ }))
    expect(view.setDraft).toHaveBeenCalledWith({ destination: '/new', choice: { adapterId: 'chzzk', name: 'CHZZK', field: 'channel', value: channel } })
    expect(mocks.navigate).toHaveBeenCalledWith({ to: '/new' })
    expect(requests('/api/adapters/chzzk/preview')).toHaveLength(0)
  })

  it('offers an offline watch with default interval and preview settings', async () => {
    mocks.observation = { state: 'offline' }
    const view = mount()
    view.paste()
    fireEvent.click(await screen.findByRole('button', { name: '방송이 켜지면 녹화' }))
    await waitFor(() => expect(requests('/api/watches')).toHaveLength(1))
    expect(requests('/api/watches')[0].body).toEqual({
      adapter_id: 'chzzk', input: { channel }, input_secrets: {}, preview_mode: 'segment', check_interval_seconds: 10,
    })
    expect(requests('/api/recordings')).toHaveLength(0)
  })

  it.each([true, false])('limits login handoff to permissions and the public channel ID (%s)', async manage => {
    mocks.previewError = 'source_authentication_required'
    if (!manage) mocks.permissions.delete('plugin.configure')
    const view = mount()
    view.paste()
    if (manage) {
      const link = await screen.findByRole('link', { name: '소스 설정 열기' })
      fireEvent.click(link)
      expect(view.setDraft).toHaveBeenCalledWith({ destination: '/new', choice: { adapterId: 'chzzk', name: 'CHZZK', field: 'channel', value: channel } })
    } else {
      await screen.findByText('계속하려면 소스 설정 권한이 필요합니다.')
      expect(screen.queryByRole('link', { name: '소스 설정 열기' })).not.toBeInTheDocument()
      expect(view.setDraft).not.toHaveBeenCalled()
    }
    expect(requests('/api/adapters/chzzk/preview')[0].body).toEqual({ input: { channel } })
  })

  it('offers installation for a missing source and waits for its adapter version', async () => {
    const view = mount([])
    view.paste()
    fireEvent.click(await screen.findByRole('button', { name: 'CHZZK 설치' }))
    await waitFor(() => expect(requests('/api/runtime/plugins/chzzk/install')).toHaveLength(1))
    await screen.findByText('설치된 버전이 준비되면 방송을 확인할 수 있습니다.')
    expect(requests('/api/adapters/chzzk/preview')).toHaveLength(0)
    view.updateAdapters([adapter])
    await screen.findByText('Live title')
    expect(requests('/api/adapters/chzzk/preview')).toHaveLength(1)
  })
})
