import { createMemoryHistory, createRootRoute, createRoute, createRouter, RouterProvider } from '@tanstack/react-router'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { ToastProvider } from '@/components/ui/toast'
import { qk } from '@/api/queries'
import { accountAPI } from '@/api'
import { StorageLocationsPage, StoragePage } from './storage'

afterEach(() => { vi.unstubAllGlobals(); vi.restoreAllMocks() })

const provider = {
  id: 'fixture-storage', name: 'Fixture Storage', version: '1.0.0', configured: true, active: false, health: 'unknown',
  distribution: 'registry', configuration_managed: false, uninstallable: true,
  configuration_schema: { fields: [
    { key: 'endpoint', control: 'text', label: 'Endpoint' },
    { key: 'access_token', control: 'secret', label: 'Access token' },
  ] },
}
const localProvider = {
  id: 'local', name: 'Local Storage', version: '1.0.0', configured: true, active: true, health: 'ready',
  distribution: 'bundled', configuration_managed: true, uninstallable: false,
  configuration_schema: { fields: [{ key: 'root', control: 'text', label: 'Root' }] },
}

function status(probeReady = false, active = false) {
  return {
    primary: active ? { kind: 'plugin', provider_id: provider.id, version: provider.version, state: 'ready' } : { kind: 'plugin', provider_id: localProvider.id, version: localProvider.version, state: 'ready' },
    providers: [{ ...localProvider, active: !active }, { ...provider, active, health: probeReady ? 'ready' : 'unknown' }],
  }
}

async function renderStorage(fetchMock: ReturnType<typeof vi.fn>, Component: React.ComponentType = StorageLocationsPage, permissions = ['storage.read', 'storage.manage', 'plugin.read'], initialEntry = '/', cachedLocalOnly = false) {
  vi.stubGlobal('fetch', fetchMock)
  vi.stubGlobal('scrollTo', vi.fn())
  vi.spyOn(accountAPI, 'authorization').mockResolvedValue({ user_id: 'usr-00000000000000000000000000000001', login: 'admin-test', roles: ['administrator'], permissions })
  const client = new QueryClient({ defaultOptions: { queries: { retry: false }, mutations: { retry: false } } })
  if (cachedLocalOnly) client.setQueryData(['runtime-storage-provider'], { ...status(), providers: [localProvider] }, { updatedAt: 1 })
  client.setQueryData(qk.session, { auth_enabled: true, authenticated: true, needs_bootstrap: false, csrf_token: 'test-csrf' })
  const root = createRootRoute()
  const pageRoute = createRoute({ getParentRoute: () => root, path: '/', component: () => <Component /> })
  const pluginsRoute = createRoute({ getParentRoute: () => root, path: '/plugins', component: () => null })
  const router = createRouter({ routeTree: root.addChildren([pageRoute, pluginsRoute]), history: createMemoryHistory({ initialEntries: [initialEntry] }), scrollRestoration: false })
  await router.load()
  return render(<QueryClientProvider client={client}><ToastProvider><RouterProvider router={router} /></ToastProvider></QueryClientProvider>)
}

describe('storage information architecture', () => {
  it('keeps provider metadata on Overview and sends all editable storage operations to instances', async () => {
    const calls: Array<{ url: string; method: string }> = []
    const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
      const url = String(input)
      calls.push({ url, method: 'GET' })
      if (url === '/api/runtime/storage/provider') return new Response(JSON.stringify(status()), { status: 200, headers: { 'content-type': 'application/json' } })
      if (url === '/api/system/storage') return new Response(JSON.stringify({ recordings_bytes: 0, recordings_bytes_known: false, canonical_payload_bytes: 1024, unavailable_fields: ['recording_archive_bytes'], filesystem_total_bytes: 0, filesystem_used_bytes: 0, filesystem_available_bytes: 0, recording_count: 0, segment_count: 0, init_segment_count: 0, manifest_count: 0 }), { status: 200, headers: { 'content-type': 'application/json' } })
      return new Response(JSON.stringify({ items: [] }), { status: 200, headers: { 'content-type': 'application/json' } })
    })

    await renderStorage(fetchMock, StoragePage)
    expect(await screen.findByRole('heading', { name: '저장소' })).toBeInTheDocument()
    fireEvent.click(await screen.findByText('저장소 운영 상세'))
    expect(await screen.findByText('Local Storage')).toBeInTheDocument()
    expect(screen.getByText('Fixture Storage')).toBeInTheDocument()
    expect(await screen.findByText('녹화 미디어')).toBeInTheDocument()
    expect(screen.getByText('1.00 KB')).toBeInTheDocument()
    expect(screen.getByText(/이전 형식의 미디어/)).toBeInTheDocument()
    expect(screen.queryByText('녹화 보관 데이터')).not.toBeInTheDocument()
    expect(screen.getByRole('link', { name: /저장소 인스턴스/ })).toHaveAttribute('href', '/storage/locations')
    expect(screen.getByRole('link', { name: /플러그인/ })).toHaveAttribute('href', '/plugins')
    expect(screen.queryByLabelText('Endpoint')).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: /연결 검사|기본 저장소로 활성화/ })).not.toBeInTheDocument()
    expect(calls.some(call => /\/api\/runtime\/storage\/providers\/[^/]+\/(?:config|probe|activate)$/.test(call.url))).toBe(false)
  })

  it.each([false, true])('opens the requested installed provider without creating it (cached local only: %s)', async cachedLocalOnly => {
    const nfs = { ...provider, id: 'nfs', name: 'NFS', configuration_schema: { fields: [
      { key: 'server', control: 'text', label: 'Server', required: true },
      { key: 'export', control: 'text', label: 'Export', required: true },
    ] } }
    const calls: string[] = []
    const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input)
      calls.push(init?.method ?? 'GET')
      const data = url === '/api/runtime/storage/provider' ? { ...status(), providers: [localProvider, nfs] } : []
      return new Response(JSON.stringify(data), { status: 200, headers: { 'content-type': 'application/json' } })
    })
    await renderStorage(fetchMock, StorageLocationsPage, ['storage.manage'], '/?provider=nfs', cachedLocalOnly)
    expect(await screen.findByLabelText(/NFS 서버/)).toBeInTheDocument()
    expect(screen.getByLabelText(/내보낸 경로/)).toBeInTheDocument()
    expect(screen.getByLabelText('Storage Provider')).toHaveValue('nfs')
    expect(calls.every(method => method === 'GET')).toBe(true)
  })

  it('creates two local instances, updates one immutable config, probes and activates only the selected instance', async () => {
    let nextID = 0
    let activeInstanceID = ''
    let activeSetID = ''
    const instances: Array<{ id: string; display_name: string; provider_id: string; provider_name: string; desired_set_id: string; active: boolean; health: 'ready' | 'unknown' | 'unavailable' }> = []
    const configs = new Map<string, { values: Record<string, unknown>; configured_secrets: string[] }>()
    const calls: Array<{ url: string; method: string; body?: Record<string, unknown> }> = []
    const activations: Array<{ id: string; setID: string }> = []
    const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input)
      const method = init?.method ?? 'GET'
      const body = init?.body ? JSON.parse(String(init.body)) as Record<string, unknown> : undefined
      calls.push({ url, method, body })
      if (url === '/api/runtime/storage/provider') {
        return new Response(JSON.stringify({
          primary: { kind: 'plugin', provider_id: 'local', instance_id: activeInstanceID || undefined, version: '1.0.0', state: 'ready' },
          providers: [{ ...localProvider, active: !activeInstanceID, configuration_schema: { fields: [] } }],
        }), { status: 200, headers: { 'content-type': 'application/json' } })
      }
      if (url === '/api/runtime/storage/instances') {
        if (method === 'POST') {
          nextID += 1
          const id = `si_${String(nextID).padStart(32, '0')}`
          const desiredSetID = String(nextID).padStart(64, '0')
          const createBody = body ?? {}
          const config = { values: createBody.values as Record<string, unknown>, configured_secrets: [] as string[] }
          configs.set(id, config)
          const instance = { id, display_name: String(createBody.display_name), provider_id: 'local', provider_name: 'Local Storage', desired_set_id: desiredSetID, active: false, health: 'unknown' as const }
          instances.push(instance)
          return new Response(JSON.stringify(instance), { status: 201, headers: { 'content-type': 'application/json' } })
        }
        return new Response(JSON.stringify(instances.map(item => ({ ...item, active: item.id === activeInstanceID && item.desired_set_id === activeSetID }))), { status: 200, headers: { 'content-type': 'application/json' } })
      }
      const match = url.match(/^\/api\/runtime\/storage\/instances\/(si_[0-9a-f]+)\/(config|probe|activate)$/)
      if (match) {
        const [, id, operation] = match
        if (operation === 'config' && method === 'GET') return new Response(JSON.stringify(configs.get(id)), { status: 200, headers: { 'content-type': 'application/json' } })
        if (operation === 'config' && method === 'PUT') {
          const current = configs.get(id) ?? { values: {}, configured_secrets: [] }
          current.values = { ...current.values, ...(body?.values as Record<string, unknown> ?? {}) }
          configs.set(id, current)
          const instance = instances.find(item => item.id === id)
          if (instance) instance.desired_set_id = String(1000 + instances.indexOf(instance)).padStart(64, '0')
          return new Response(JSON.stringify(current), { status: 200, headers: { 'content-type': 'application/json' } })
        }
        if (operation === 'probe' && method === 'POST') return new Response(null, { status: 204 })
        if (operation === 'activate' && method === 'POST') {
          activeInstanceID = id
          activeSetID = instances.find(item => item.id === id)?.desired_set_id ?? ''
          activations.push({ id, setID: activeSetID })
          return new Response(JSON.stringify({ primary: { kind: 'plugin', provider_id: 'local', instance_id: id, version: '1.0.0', state: 'ready' }, providers: [{ ...localProvider, active: true, configuration_schema: { fields: [] } }] }), { status: 200, headers: { 'content-type': 'application/json' } })
        }
      }
      return new Response(JSON.stringify({ items: [] }), { status: 200, headers: { 'content-type': 'application/json' } })
    })

    await renderStorage(fetchMock, StorageLocationsPage)
    fireEvent.click(await screen.findByRole('button', { name: '인스턴스 추가' }))
    fireEvent.change(screen.getByLabelText('표시 이름'), { target: { value: 'SSD archive' } })
    fireEvent.change(screen.getAllByRole('textbox', { name: /보관 데이터 경로/ })[0], { target: { value: '/mnt/ssd/archive' } })
    fireEvent.click(screen.getByRole('button', { name: '저장소 인스턴스 만들기' }))
    expect(await screen.findByText('SSD archive')).toBeInTheDocument()

    fireEvent.click(screen.getByRole('button', { name: '인스턴스 추가' }))
    fireEvent.change(screen.getByLabelText('표시 이름'), { target: { value: 'HDD archive' } })
    fireEvent.change(screen.getAllByRole('textbox', { name: /보관 데이터 경로/ })[0], { target: { value: '/mnt/hdd/archive' } })
    fireEvent.click(screen.getByRole('button', { name: '저장소 인스턴스 만들기' }))
    expect(await screen.findByText('HDD archive')).toBeInTheDocument()

    await waitFor(() => expect(instances).toHaveLength(2))
    expect(instances[0].provider_id).toBe('local')
    expect(instances[1].provider_id).toBe('local')
    expect(instances[0].id).not.toBe(instances[1].id)
    expect(instances[0].desired_set_id).not.toBe(instances[1].desired_set_id)

    const ssdCard = () => screen.getByText('SSD archive').closest('section')!
    fireEvent.click(within(ssdCard()).getByRole('button', { name: '기본 저장소로 활성화' }))
    expect(screen.getByRole('dialog')).toHaveTextContent('SSD archive')
    fireEvent.click(screen.getByRole('button', { name: '확인 후 활성화' }))
    await waitFor(() => expect(activations).toHaveLength(1))
    expect(activations[0]).toEqual({ id: instances[0].id, setID: instances[0].desired_set_id })

    const roots = await screen.findAllByRole('textbox', { name: /보관 데이터 경로/ })
    fireEvent.change(roots[0], { target: { value: '/mnt/ssd/archive-v2' } })
    const saveButtons = screen.getAllByRole('button', { name: '새 설정 저장' })
    fireEvent.click(saveButtons[0])
    await waitFor(() => expect(calls.some(call => call.url === `/api/runtime/storage/instances/${instances[0].id}/config` && call.method === 'PUT')).toBe(true))
    expect(instances[0].desired_set_id).not.toBe(instances[1].desired_set_id)
    await waitFor(() => expect(within(ssdCard()).getByRole('button', { name: '기본 저장소로 활성화' })).toBeEnabled())

    // Backend active state matches exact immutable set pin. Editing the active
    // instance keeps its stable ID but makes its new desired set activatable.
    fireEvent.click(within(ssdCard()).getByRole('button', { name: '기본 저장소로 활성화' }))
    expect(screen.getByRole('dialog')).toHaveTextContent('SSD archive')
    fireEvent.click(screen.getByRole('button', { name: '확인 후 활성화' }))
    await waitFor(() => expect(activations).toHaveLength(2))
    expect(activations[1]).toEqual({ id: instances[0].id, setID: instances[0].desired_set_id })

    const probeButtons = await screen.findAllByRole('button', { name: '연결 검사' })
    fireEvent.click(probeButtons.at(-1)!)
    await waitFor(() => expect(calls.some(call => call.url === `/api/runtime/storage/instances/${instances[1].id}/probe` && call.method === 'POST')).toBe(true))

    const hddCard = screen.getByText('HDD archive').closest('section')!
    fireEvent.click(within(hddCard).getByRole('button', { name: '기본 저장소로 활성화' }))
    expect(screen.getByRole('dialog')).toHaveTextContent('HDD archive')
    fireEvent.click(screen.getByRole('button', { name: '확인 후 활성화' }))
    await waitFor(() => expect(calls.some(call => call.url === `/api/runtime/storage/instances/${instances[1].id}/activate` && call.method === 'POST')).toBe(true))
    expect(activations.at(-1)).toEqual({ id: instances[1].id, setID: instances[1].desired_set_id })
    await waitFor(() => expect(screen.getByText('기본 저장소', { selector: 'span' })).toBeInTheDocument())
  })
})

const nfsProvider = {
  id: 'nfs', name: 'NFSv3 Storage', version: '1.0.0', configured: true, active: false, health: 'unknown',
  distribution: 'registry', configuration_managed: false, uninstallable: true,
  configuration_schema: { fields: [
    { key: 'server', control: 'text', label: 'Server', required: true },
    { key: 'export', control: 'text', label: 'Export', required: true },
    { key: 'directory', control: 'text', label: 'Directory' },
  ] },
}

function adoptionFixture(supportsAdoption = true) {
  let primary = 'local'
  let fail = false
  const instances = [
    { id: 'local-id', display_name: 'Local archive', provider_id: 'local', provider_name: 'Local Storage', desired_set_id: 'local-set', active: true, health: 'ready' },
    { id: 'nfs-id', display_name: 'NFS archive', provider_id: 'nfs', provider_name: 'NFSv3 Storage', desired_set_id: 'nfs-set', active: false, health: 'ready' },
  ]
  const configs: Record<string, Record<string, unknown>> = { 'local-id': { root: '/mnt/archive' }, 'nfs-id': { server: 'nas.example', export: '/exports', directory: 'archive' } }
  const calls: Array<{ url: string; method: string; body?: Record<string, unknown> }> = []
  const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input)
    const method = init?.method ?? 'GET'
    const body = init?.body ? JSON.parse(String(init.body)) as Record<string, unknown> : undefined
    calls.push({ url, method, body })
    const json = (value: unknown, status = 200) => new Response(JSON.stringify(value), { status, headers: { 'content-type': 'application/json' } })
    if (url === '/api/runtime/storage/provider') return json({ primary: { kind: 'plugin', provider_id: primary, version: '1.0.0', state: 'ready' }, providers: [localProvider, nfsProvider] })
    if (url === '/api/runtime/storage/instances') {
      if (method === 'POST') return json({}, 201)
      return json(instances.map(item => ({ ...item, active: item.provider_id === primary, adoption_available: supportsAdoption && item.provider_id !== primary || undefined })))
    }
    const match = url.match(/^\/api\/runtime\/storage\/instances\/([^/]+)\/(config|probe|activate|adopt)$/)
    if (match) {
      const [, id, operation] = match
      if (operation === 'config') {
        if (method === 'PUT') {
          configs[id] = { ...configs[id], ...body?.values as Record<string, unknown> }
          const instance = instances.find(item => item.id === id)
          if (instance) instance.desired_set_id = `${id}-updated`
        }
        return json({ values: configs[id], configured_secrets: [] })
      }
      if (operation === 'probe') return new Response(null, { status: 204 })
      if (operation === 'adopt' && fail) return json({ error_code: 'storage_archive_mismatch', message: 'private server detail' }, 409)
      primary = instances.find(item => item.id === id)?.provider_id ?? primary
      return json({ primary: { provider_id: primary }, providers: [localProvider, nfsProvider] })
    }
    return json({})
  })
  return { fetchMock, calls, setFailure: (value: boolean) => { fail = value } }
}

describe('NFSv3 storage configuration and adoption', () => {
  it('creates NFS directly with server and export, and requires saved configuration and separate adoption confirmation in both directions', async () => {
    const fixture = adoptionFixture()
    await renderStorage(fixture.fetchMock)
    fireEvent.click(await screen.findByRole('button', { name: '인스턴스 추가' }))
    fireEvent.change(screen.getByLabelText('표시 이름'), { target: { value: 'New NFS' } })
    fireEvent.change(screen.getByLabelText('Storage Provider'), { target: { value: 'nfs' } })
    const createForm = screen.getByRole('button', { name: '저장소 인스턴스 만들기' }).closest('form')!
    fireEvent.change(within(createForm).getByLabelText(/NFS 서버/), { target: { value: 'nas.example' } })
    fireEvent.change(within(createForm).getByLabelText(/내보낸 경로/), { target: { value: '/exports' } })
    fireEvent.change(within(createForm).getByLabelText(/하위 디렉터리/), { target: { value: 'archive' } })
    fireEvent.click(within(createForm).getByRole('button', { name: '저장소 인스턴스 만들기' }))
    await waitFor(() => expect(fixture.calls).toContainEqual({ url: '/api/runtime/storage/instances', method: 'POST', body: { display_name: 'New NFS', provider_id: 'nfs', values: { server: 'nas.example', export: '/exports', directory: 'archive' }, secrets: {} } }))
    const nfsCard = () => screen.getByText('NFS archive').closest('section')!
    const localCard = () => screen.getByText('Local archive').closest('section')!
    const adoptButton = () => within(nfsCard()).getByRole('button', { name: '기존 NFS 보관 데이터 인계' })
    await waitFor(() => expect(adoptButton()).toBeEnabled())
    expect(within(localCard()).queryByRole('button', { name: /인계/ })).not.toBeInTheDocument()
    fireEvent.change(within(nfsCard()).getByLabelText(/내보낸 경로/), { target: { value: '/other' } })
    expect(adoptButton()).toBeDisabled()
    expect(within(nfsCard()).getByRole('button', { name: '연결 검사' })).toBeDisabled()
    fireEvent.click(within(nfsCard()).getByRole('button', { name: '새 설정 저장' }))
    await waitFor(() => expect(adoptButton()).toBeEnabled())
    fireEvent.click(within(nfsCard()).getByRole('button', { name: '연결 검사' }))
    await waitFor(() => expect(fixture.calls.some(call => call.url.endsWith('/nfs-id/probe'))).toBe(true))
    fireEvent.click(adoptButton())
    expect(screen.getByRole('dialog')).toHaveTextContent('NFS archive')
    expect(fixture.calls.some(call => call.url.endsWith('/adopt'))).toBe(false)
    fireEvent.click(screen.getByRole('button', { name: '취소' }))
    fixture.setFailure(true)
    fireEvent.click(adoptButton())
    fireEvent.click(screen.getByRole('button', { name: '같은 보관 데이터 확인 후 인계' }))
    expect(await within(nfsCard()).findByRole('alert')).toHaveTextContent('같은 기존 보관 데이터 루트인지 확인할 수 없습니다.')
    expect(screen.queryByText('private server detail')).not.toBeInTheDocument()
    fixture.setFailure(false)
    fireEvent.click(adoptButton())
    fireEvent.click(screen.getByRole('button', { name: '같은 보관 데이터 확인 후 인계' }))
    await waitFor(() => expect(within(localCard()).getByRole('button', { name: '기존 보관 데이터를 로컬 저장소로 인계' })).toBeEnabled())
    expect(fixture.calls.filter(call => call.url.endsWith('/nfs-id/adopt')).at(-1)?.body).toEqual({ expected_set_id: 'nfs-id-updated', confirm_same_archive: true })
    fireEvent.click(within(localCard()).getByRole('button', { name: '기존 보관 데이터를 로컬 저장소로 인계' }))
    fireEvent.click(screen.getByRole('button', { name: '같은 보관 데이터 확인 후 인계' }))
    await waitFor(() => expect(fixture.calls).toContainEqual({ url: '/api/runtime/storage/instances/local-id/adopt', method: 'POST', body: { expected_set_id: 'local-set', confirm_same_archive: true } }))
  })

  it('does not offer adoption on an older Host without the operation', async () => {
    const fixture = adoptionFixture(false)
    await renderStorage(fixture.fetchMock)
    expect(await screen.findByText('NFS archive')).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: /인계/ })).not.toBeInTheDocument()
    expect(screen.getAllByText(/인계 기능이 표시되면/).length).toBeGreaterThan(0)
  })

  it('does not expose management actions to storage readers', async () => {
    const fixture = adoptionFixture()
    await renderStorage(fixture.fetchMock, StorageLocationsPage, ['storage.read'])
    expect(await screen.findByText('NFS archive')).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: /인계|인스턴스 추가|연결 검사|기본 저장소로 활성화|새 설정 저장/ })).not.toBeInTheDocument()
    expect(fixture.calls.some(call => call.url.endsWith('/config'))).toBe(false)
  })
})

describe('NFS Kerberos configuration', () => {
  it('keeps credentials write-only and offers guarded adoption for a changed active instance', async () => {
    vi.stubGlobal('location', new URL('https://recorder.example/'))
    const modern = { ...nfsProvider, name: 'NFS', version: '0.2.0', configuration_schema: { fields: [
      { key: 'version', control: 'select', label: 'NFS version', default: '3', options: [{ value: '3', label: 'NFSv3' }, { value: '4.0', label: 'NFSv4.0' }] },
      ...nfsProvider.configuration_schema.fields,
      { key: 'security', control: 'select', label: 'Authentication', default: 'sys', options: [{ value: 'sys', label: 'AUTH_SYS' }, { value: 'krb5p', label: 'Kerberos' }] },
      { key: 'username', control: 'text', label: 'User' },
      { key: 'kdc', control: 'text', label: 'KDC' },
      { key: 'password', control: 'secret', label: 'Password' },
    ] } }
    const id = 'si_' + '1'.repeat(32)
    const oldSet = '1'.repeat(64)
    const newSet = '2'.repeat(64)
    let desired = oldSet
    let configured = true
    let values: Record<string, unknown> = { version: '4.0', security: 'krb5p', server: 'nas.example', export: '/archive', username: 'recorder@EXAMPLE.ORG', kdc: 'kdc.example' }
    const calls: Array<{ url: string; method: string; body?: Record<string, unknown> }> = []
    const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input)
      const method = init?.method ?? 'GET'
      const body = init?.body ? JSON.parse(String(init.body)) as Record<string, unknown> : undefined
      calls.push({ url, method, body })
      const json = (value: unknown, status = 200) => new Response(JSON.stringify(value), { status, headers: { 'content-type': 'application/json' } })
      if (url === '/api/runtime/storage/provider') return json({ ...status(), providers: [localProvider, modern] })
      if (url === '/api/runtime/storage/instances') return json([{
        id, display_name: 'Kerberos archive', provider_id: 'nfs', provider_name: 'NFS',
        desired_set_id: desired, active: desired === oldSet, adoption_available: desired !== oldSet, health: 'ready',
      }])
      if (url.endsWith('/config')) {
        if (method === 'PUT') {
          values = { ...values, ...body?.values as Record<string, unknown> }
          if ((body?.clear_secrets as string[] | undefined)?.includes('password')) {
            configured = false
            delete values.username
            delete values.kdc
          }
          desired = newSet
        }
        return json({ values, configured_secrets: configured ? ['password'] : [] })
      }
      if (url.endsWith('/adopt') || url.endsWith('/activate')) return json(status())
      return json({})
    })
    await renderStorage(fetchMock)
    await screen.findByText('Kerberos archive')
    const card = () => screen.getByText('Kerberos archive').closest('section')!
    const password = await within(card()).findByLabelText('Kerberos 암호')
    expect(password).toHaveAttribute('type', 'password')
    expect(password).toHaveValue('')
    expect(within(card()).getByText(/비워 두면 저장된 암호를 유지/)).toBeInTheDocument()
    expect(within(card()).getByRole('button', { name: '기본 저장소' })).toBeDisabled()
    fireEvent.change(within(card()).getByLabelText(/내보낸 경로/), { target: { value: '/same-archive' } })
    fireEvent.click(within(card()).getByRole('button', { name: '새 설정 저장' }))
    await waitFor(() => expect(within(card()).getByRole('button', { name: '기존 NFS 보관 데이터 인계' })).toBeEnabled())
    const update = calls.find(call => call.method === 'PUT')
    expect(update?.body).toEqual({ values: { export: '/same-archive' }, secrets: {} })
    expect(within(card()).getByLabelText('Kerberos 암호')).toHaveValue('')
    fireEvent.click(within(card()).getByRole('button', { name: '기존 NFS 보관 데이터 인계' }))
    fireEvent.click(screen.getByRole('button', { name: '같은 보관 데이터 확인 후 인계' }))
    await waitFor(() => expect(calls).toContainEqual({ url: `/api/runtime/storage/instances/${id}/adopt`, method: 'POST', body: { expected_set_id: newSet, confirm_same_archive: true } }))

    fireEvent.change(within(card()).getByLabelText('인증 방식'), { target: { value: '"sys"' } })
    fireEvent.click(within(card()).getByRole('button', { name: '새 설정 저장' }))
    expect(within(card()).getByRole('alert')).toHaveTextContent('명시적으로 삭제')
    const putsBeforeRemoval = calls.filter(call => call.method === 'PUT').length
    fireEvent.click(within(card()).getByRole('button', { name: '명시적으로 삭제' }))
    fireEvent.click(within(card()).getByRole('button', { name: '새 설정 저장' }))
    await waitFor(() => expect(calls.filter(call => call.method === 'PUT')).toHaveLength(putsBeforeRemoval + 1))
    expect(calls.filter(call => call.method === 'PUT').at(-1)?.body).toEqual({
      values: { security: 'sys' }, secrets: {}, clear_secrets: ['password'],
    })

    fireEvent.click(screen.getByRole('button', { name: '인스턴스 추가' }))
    fireEvent.change(screen.getByLabelText('표시 이름'), { target: { value: 'New Kerberos' } })
    fireEvent.change(screen.getByLabelText('Storage Provider'), { target: { value: 'nfs' } })
    const form = screen.getByRole('button', { name: '저장소 인스턴스 만들기' }).closest('form')!
    expect(within(form).getByLabelText('NFS 버전')).toHaveValue('"3"')
    expect(within(form).getByLabelText('인증 방식')).toHaveValue('"sys"')
    fireEvent.change(within(form).getByLabelText('NFS 버전'), { target: { value: '"4.0"' } })
    fireEvent.change(within(form).getByLabelText('인증 방식'), { target: { value: '"krb5p"' } })
    fireEvent.change(within(form).getByLabelText(/NFS 서버/), { target: { value: 'nas.example' } })
    fireEvent.change(within(form).getByLabelText(/내보낸 경로/), { target: { value: '/archive' } })
    fireEvent.change(within(form).getByLabelText('Kerberos 사용자 ID'), { target: { value: 'recorder@EXAMPLE.ORG' } })
    fireEvent.change(within(form).getByLabelText('Kerberos KDC'), { target: { value: 'kdc.example' } })
    fireEvent.change(within(form).getByLabelText('Kerberos 암호'), { target: { value: 'synthetic-test-password' } })
    vi.stubGlobal('location', new URL('http://recorder.example/'))
    const postsBeforeInsecure = calls.filter(call => call.method === 'POST' && call.url === '/api/runtime/storage/instances').length
    fireEvent.click(within(form).getByRole('button', { name: '저장소 인스턴스 만들기' }))
    expect(screen.getByRole('alert')).toHaveTextContent('HTTPS')
    expect(calls.filter(call => call.method === 'POST' && call.url === '/api/runtime/storage/instances')).toHaveLength(postsBeforeInsecure)
    vi.stubGlobal('location', new URL('https://recorder.example/'))
    fireEvent.click(within(form).getByRole('button', { name: '저장소 인스턴스 만들기' }))
    await waitFor(() => expect(calls.find(call => call.method === 'POST' && call.url === '/api/runtime/storage/instances')?.body).toEqual({
      display_name: 'New Kerberos', provider_id: 'nfs',
      values: { version: '4.0', security: 'krb5p', server: 'nas.example', export: '/archive', username: 'recorder@EXAMPLE.ORG', kdc: 'kdc.example' },
      secrets: { password: 'synthetic-test-password' },
    }))
    await waitFor(() => expect(screen.queryByRole('button', { name: '저장소 인스턴스 만들기' })).not.toBeInTheDocument())
    fireEvent.click(screen.getByRole('button', { name: '인스턴스 추가' }))
    fireEvent.change(screen.getByLabelText('표시 이름'), { target: { value: 'Legacy NFS' } })
    fireEvent.change(screen.getByLabelText('Storage Provider'), { target: { value: 'nfs' } })
    const legacyForm = screen.getByRole('button', { name: '저장소 인스턴스 만들기' }).closest('form')!
    fireEvent.change(within(legacyForm).getByLabelText(/NFS 서버/), { target: { value: 'nas.example' } })
    fireEvent.change(within(legacyForm).getByLabelText(/내보낸 경로/), { target: { value: '/archive' } })
    fireEvent.click(within(legacyForm).getByRole('button', { name: '저장소 인스턴스 만들기' }))
    await waitFor(() => expect(calls.filter(call => call.method === 'POST' && call.url === '/api/runtime/storage/instances').at(-1)?.body).toEqual({
      display_name: 'Legacy NFS', provider_id: 'nfs', values: { server: 'nas.example', export: '/archive' }, secrets: {},
    }))
  })
})
