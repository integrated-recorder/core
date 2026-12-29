import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { act, cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { decodeRecoveryFileBlob } from '@/identity/recovery'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { globalIdentityAPI, peerArchivesAPI, replicaRestoresAPI } from '@/api'
import { APIError } from '@/api/client'
import { createPeerArchiveFragmentLoader, createPeerPlaybackPlan, decryptPeerPlaybackObject, verifyPeerArchiveManifest } from '@/identity/peer-playback'
import { createSessionDEKKeyPair, openArchiveDEK, openSessionDEKEnvelope } from '@/identity/cryptoarchive'
import { RemoteArchiveBrowser } from './remote-archive-browser'

vi.mock('@/identity/recovery', () => ({
  decodeRecoveryFileBlob: vi.fn(),
  deriveRecoveryKeys: vi.fn(async () => ({
    identityId: `gi_${'I'.repeat(22)}`,
    signerKeyId: `ik_${'K'.repeat(43)}`,
    signingPublicKey: new Uint8Array(32),
    encryptionPrivateKey: new Uint8Array(32),
    destroy: vi.fn(),
  })),
  recoveryEntropyFromMnemonic: vi.fn(() => new Uint8Array(32)),
}))

vi.mock('@/identity/cryptoarchive', () => ({
  openArchiveDEK: vi.fn(async () => new Uint8Array(32)),
  createSessionDEKKeyPair: vi.fn(() => ({ publicKey: new Uint8Array([1, 2, 3]), privateKey: new Uint8Array([4, 5, 6]), destroy: vi.fn() })),
  openSessionDEKEnvelope: vi.fn(async () => new Uint8Array(32).fill(0x31)),
}))

vi.mock('@/identity/webauthn', () => ({
  base64UrlBytes: vi.fn((bytes: Uint8Array) => {
    let binary = ''
    for (const byte of bytes) binary += String.fromCharCode(byte)
    return btoa(binary).replaceAll('+', '-').replaceAll('/', '_').replace(/=+$/u, '')
  }),
  serializeAssertionCredential: vi.fn(() => ({ id: 'test-assertion' })),
  webAuthnRequestOptions: vi.fn((value: unknown) => value),
}))

vi.mock('@/identity/peer-playback', () => ({
  createPeerArchiveFragmentLoader: vi.fn(() => ({})),
  createPeerPlaybackPlan: vi.fn(() => ({ tracks: ['main'], objects: new Map(), playlist: () => '#EXTM3U' })),
  decryptPeerPlaybackObject: vi.fn(),
  verifyPeerArchiveManifest: vi.fn(),
}))

const players = vi.hoisted(() => [] as { startPosition?: number; fatal: () => void }[])

vi.mock('hls.js', () => ({
  default: class MockHls {
    static Events = { ERROR: 'error' }
    static isSupported() { return true }
    attachMedia() {}
    constructor(readonly options: { startPosition?: number }) {}
    on(_name: string, handler: (event: string, error: { fatal: boolean }) => void) {
      players.push({ startPosition: this.options.startPosition, fatal: () => handler('error', { fatal: true }) })
    }
    loadSource() {}
    destroy() {}
  },
}))

const nodeA = `nd_${'A'.repeat(22)}`
const nodeB = `nd_${'B'.repeat(22)}`
const ownerSubjectID = `os_${'S'.repeat(22)}`
const archiveID = `arc_${'A'.repeat(22)}`
const grantHash = `sha256:${'a'.repeat(64)}`
const restoreGrantHash = `sha256:${'b'.repeat(64)}`

function capabilities() {
  return {
    local_node_id: `nd_${'L'.repeat(22)}`,
    sessions: [
      { identity_id: `gi_${'I'.repeat(22)}`, node_id: nodeB, connected_at: new Date().toISOString() },
      { identity_id: `gi_${'I'.repeat(22)}`, node_id: nodeA, connected_at: new Date().toISOString() },
    ],
    capabilities: [{ supplier_node_ids: [nodeA, nodeB],
      supplier_valid_until: { [nodeA]: new Date(Date.now() + 60_000).toISOString(), [nodeB]: new Date(Date.now() + 60_000).toISOString() }, owner_subject_id: ownerSubjectID, archive_id: archiveID, grant_hash: grantHash, expires_at: new Date(Date.now() + 60_000).toISOString() }],
  }
}

function capabilitiesWithRestore() {
  return {
    ...capabilities(),
    restore_capabilities: [{ owner_subject_id: ownerSubjectID, archive_id: archiveID, grant_hash: restoreGrantHash, expires_at: new Date(Date.now() + 60_000).toISOString() }],
  }
}

function head(nodeID: string, snapshotID = `snap_${'c'.repeat(64)}`, sequence = 5, previousSnapshotID?: string, contentHash = `sha256:${'d'.repeat(64)}`) {
  return {
    node_id: nodeID,
    snapshot: { schema_version: 2, sequence, ...(previousSnapshotID ? { previous_snapshot_id: previousSnapshotID } : {}), snapshot_id: snapshotID, content_hash: contentHash, content: {
      archive_id: archiveID, session: { id: `session-${'a'.repeat(64)}`, adapter_id: 'hls' },
      objects: [{ timeline_ordinal: 9, duration: 2.5, coordinate: { session_id: `session-${'a'.repeat(64)}`, track_id: 'main', source_epoch: 2, discontinuity_sequence: 3, sequence: 9 } }],
      coverage: [],
    } },
  }
}

function renderBrowser(seedEmptyRestoredList = true, canExport = true) {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false }, mutations: { retry: false } } })
  if (seedEmptyRestoredList) queryClient.setQueryData(['restoredArchives'], { pages: [{ restored_archives: [] }], pageParams: [''] })
  render(<QueryClientProvider client={queryClient}><RemoteArchiveBrowser canExport={canExport} /></QueryClientProvider>)
  return queryClient
}

function prepareRestoreBrowser(dek: Uint8Array, restoreStatus = 200, includePlaylist = true, protocol = 'https:', restoreGate?: Promise<void>, native?: 'byte_extent' | 'packet_batch', originalURL?: string) {
  vi.stubGlobal('window', new Proxy(window, {
    get(target, property) {
      if (property === 'location') return { ...target.location, protocol }
      return Reflect.get(target, property, target)
    },
  }))
  vi.stubGlobal('crypto', { subtle: {} })
  Object.defineProperty(window, 'isSecureContext', { configurable: true, value: true })
  const NativeURL = URL
  vi.stubGlobal('URL', Object.assign(class extends NativeURL {}, { createObjectURL: vi.fn(() => 'blob:restore-playback'), revokeObjectURL: vi.fn() }))
  vi.spyOn(HTMLMediaElement.prototype, 'pause').mockImplementation(() => {})
  vi.spyOn(HTMLMediaElement.prototype, 'load').mockImplementation(() => {})
  vi.mocked(openArchiveDEK).mockResolvedValue(dek)
  const requests: Array<{ path: string; init?: RequestInit }> = []
  vi.stubGlobal('fetch', vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
    const path = String(input)
    requests.push({ path, init })
    let body: unknown = {}
    let status = 200
    if (path === '/api/peer-archives/capabilities') body = capabilitiesWithRestore()
    else if (path === '/api/restored-archives') body = { restored_archives: [] }
    else if (path.includes('/head?')) {
      const response = head(path.match(/^\/api\/peer-archives\/([^/]+)\/head/u)?.[1] ?? nodeA)
      if (native) {
        const object = response.snapshot.content.objects[0]!
        object.duration = 0
        object.timeline_ordinal = 1
        object.coordinate.sequence = 1
        Object.assign(object, { plaintext_size: 188 })
        Object.assign(object.coordinate, { kind: 'media', unit_kind: native })
      }
      body = response
    }
    else if (path.includes('/key-epochs?')) body = { node_id: nodeA, archive_id: archiveID, snapshot_id: `snap_${'c'.repeat(64)}`, key_epochs: ['7'] }
    else if (path.includes('/manifest?')) body = { replica_manifest_version: 'ir.replica-manifest/1', archive_id: archiveID, snapshot_id: `snap_${'c'.repeat(64)}`, key_epoch: '7', objects: [] }
    else if (path.includes('/key-envelope?')) body = { envelope_version: 'ir.key-envelope/1' }
    else if (path === '/api/replica-restores/preflight') body = {
      local_node_id: capabilities().local_node_id, snapshot_id: `snap_${'c'.repeat(64)}`, key_epoch: '7',
    }
    else if (path === '/api/replica-restores') {
      await restoreGate
      status = restoreStatus
      body = restoreStatus === 200
        ? { recording_id: 'rec_AAAAAAAAAAAAAAAAAAAAAA', archive_id: archiveID, snapshot_id: `snap_${'c'.repeat(64)}`, read_only: true, ...(includePlaylist ? { playlist_url: '/api/restored-archives/rec_AAAAAAAAAAAAAAAAAAAAAA/play/index.m3u8' } : {}), ...(originalURL ? { original_url: originalURL } : {}) }
        : { error_code: 'replica_restore_unavailable', message: 'Restored copy is unavailable.' }
    } else status = 404
    return new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json' } })
  }))
  return requests
}

describe('remote archive browser', () => {
  afterEach(() => { players.length = 0; vi.restoreAllMocks(); vi.unstubAllGlobals() })

  it('checks connected authorized replicas and chooses a source only when immutable heads agree', async () => {
    const calls: string[] = []
    vi.stubGlobal('fetch', vi.fn(async (input: RequestInfo | URL) => {
      const path = String(input)
      calls.push(path)
      if (path === '/api/peer-archives/capabilities') {
        return new Response(JSON.stringify(capabilities()), { status: 200, headers: { 'Content-Type': 'application/json' } })
      }
      const requestedNode = path.match(/^\/api\/peer-archives\/([^/]+)\/head/u)?.[1] ?? ''
      return new Response(JSON.stringify(head(requestedNode)), { status: 200, headers: { 'Content-Type': 'application/json' } })
    }))
    renderBrowser()

    expect(screen.queryByLabelText('조회할 연결 Node')).not.toBeInTheDocument()
    fireEvent.click(await screen.findByRole('button', { name: '스냅샷 목록 불러오기' }))
    expect(await screen.findByText('스냅샷 5 · 객체 1개')).toBeInTheDocument()
    const requests = calls.filter(path => path.includes('/head?'))
    expect(requests).toHaveLength(2)
    expect(requests[0]).toMatch(new RegExp(`/api/peer-archives/${nodeA}/head`, 'u'))
    expect(requests[1]).toMatch(new RegExp(`/api/peer-archives/${nodeB}/head`, 'u'))
    for (const request of requests) {
      expect(request).toContain(`owner_subject_id=${ownerSubjectID}`)
      expect(request).toContain(`archive_id=${archiveID}`)
      expect(request).toContain(`grant_hash=${encodeURIComponent(grantHash)}`)
    }
  })

  it('continues from the last restored ID while keeping earlier entries visible', async () => {
    const id = 'rec_AAAAAAAAAAAAAAAAAAAAAA'
    vi.stubGlobal('fetch', vi.fn(async (input: RequestInfo | URL) => {
      if (String(input) === '/api/restored-archives') return Response.json({
        restored_archives: [{ recording_id: id, archive_id: archiveID, snapshot_id: 's1', read_only: true }], next_cursor: id,
      })
      if (String(input) === '/api/restored-archives?after=' + id) return Response.json({
        restored_archives: [{ recording_id: 'rec_BBBBBBBBBBBBBBBBBBBBBA', archive_id: archiveID, snapshot_id: 's2', read_only: true }],
      })
      return Response.json({ ...capabilities(), sessions: [], capabilities: [] })
    }))
    renderBrowser(false)
    fireEvent.click(await screen.findByRole('button', { name: '복원본 더 보기' }))
    expect(await screen.findByText('s2')).toBeInTheDocument()
    expect(screen.getByText('s1')).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: '복원본 더 보기' })).toBeNull()
  })

  it('never plays a different restored recording or a foreign playlist from a list entry', async () => {
    const id = 'rec_AAAAAAAAAAAAAAAAAAAAAA'
    const other = 'rec_BBBBBBBBBBBBBBBBBBBBBA'
    vi.stubGlobal('fetch', vi.fn(async (input: RequestInfo | URL) => {
      const body = String(input) === '/api/restored-archives'
        ? { restored_archives: [
          { recording_id: id, archive_id: archiveID, snapshot_id: 's1', read_only: true, playlist_url: `/api/restored-archives/${other}/play/index.m3u8` },
          { recording_id: other, archive_id: archiveID, snapshot_id: 's2', read_only: true, playlist_url: 'https://example.invalid/index.m3u8' },
        ] }
        : { ...capabilities(), sessions: [], capabilities: [] }
      return Response.json(body)
    }))
    renderBrowser(false)
    expect(await screen.findAllByText('불변 읽기 전용 복사본')).toHaveLength(2)
    expect(screen.queryByRole('button', { name: '복원본 재생' })).not.toBeInTheDocument()
    expect(screen.queryByRole('link', { name: '복원된 복사본 재생목록 열기' })).not.toBeInTheDocument()
    expect(document.querySelector('video')).toBeNull()
  })

  it('lists restored copies without a remote view grant and distinguishes playable from byte-only copies', async () => {
    const playableID = 'rec_AAAAAAAAAAAAAAAAAAAAAA'
    const byteOnlyID = 'rec-byte-copy'
    const calls: string[] = []
    vi.stubGlobal('fetch', vi.fn(async (input: RequestInfo | URL) => {
      const path = String(input)
      calls.push(path)
      const body = path === '/api/peer-archives/capabilities'
        ? { ...capabilities(), sessions: [], capabilities: [] }
        : path === '/api/restored-archives'
          ? { restored_archives: [
            { recording_id: playableID, archive_id: archiveID, snapshot_id: `snap_${'a'.repeat(64)}`, sequence: 3, previous_snapshot_id: `snap_${'b'.repeat(64)}`, read_only: true, playlist_url: `/api/restored-archives/${playableID}/play/index.m3u8` },
            { recording_id: byteOnlyID, archive_id: archiveID, snapshot_id: `snap_${'c'.repeat(64)}`, sequence: 1, read_only: true },
          ] }
          : {}
      return new Response(JSON.stringify(body), { status: path === '/api/peer-archives/capabilities' || path === '/api/restored-archives' ? 200 : 404, headers: { 'Content-Type': 'application/json' } })
    }))
    vi.spyOn(HTMLMediaElement.prototype, 'canPlayType').mockReturnValue('probably')
    vi.spyOn(HTMLMediaElement.prototype, 'pause').mockImplementation(() => {})
    vi.spyOn(HTMLMediaElement.prototype, 'load').mockImplementation(() => {})
    renderBrowser(false)

    expect(await screen.findByRole('heading', { name: '복원된 스냅샷' })).toBeInTheDocument()
    expect(await screen.findAllByText('불변 읽기 전용 복사본')).toHaveLength(2)
    expect(screen.getByRole('link', { name: '복원된 복사본 재생목록 열기' })).toHaveAttribute('href', `/api/restored-archives/${playableID}/play/index.m3u8`)
    expect(screen.getByText('이 스냅샷은 원본 바이트로 복원됐지만 안전한 재생목록을 재구성할 수 없습니다.')).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: '스냅샷 목록 불러오기' })).not.toBeInTheDocument()
    const play = screen.getByRole('button', { name: '복원본 재생' })
    expect(play).toHaveAttribute('aria-expanded', 'false')
    fireEvent.click(play)
    expect(document.querySelector('video')).toHaveAttribute('src', `/api/restored-archives/${playableID}/play/index.m3u8`)
    expect(calls.some(path => path.startsWith('/api/recordings/'))).toBe(false)
    fireEvent.click(screen.getByRole('button', { name: '복원본 플레이어 닫기' }))
    expect(document.querySelector('video')).toBeNull()
    expect(calls).toContain('/api/restored-archives')
    expect(screen.queryByText(/\.ir-restored-copies/u)).not.toBeInTheDocument()
  })

  it('fails closed when one Node ID is simultaneously attributed to multiple identities', async () => {
    const state = capabilities()
    state.sessions.push({ identity_id: `gi_${'J'.repeat(22)}`, node_id: nodeA, connected_at: new Date().toISOString() })
    const calls: string[] = []
    vi.stubGlobal('fetch', vi.fn(async (input: RequestInfo | URL) => {
      const path = String(input)
      calls.push(path)
      if (path === '/api/peer-archives/capabilities') {
        return new Response(JSON.stringify(state), { status: 200, headers: { 'Content-Type': 'application/json' } })
      }
      const requestedNode = path.match(/^\/api\/peer-archives\/([^/]+)\/head/u)?.[1] ?? ''
      return new Response(JSON.stringify(head(requestedNode)), { status: 200, headers: { 'Content-Type': 'application/json' } })
    }))
    renderBrowser()

    fireEvent.click(await screen.findByRole('button', { name: '스냅샷 목록 불러오기' }))

    expect(await screen.findByRole('alert')).toHaveTextContent('요청을 완료하지 못했습니다. 잠시 후 다시 시도하세요.')
    expect(calls.some(path => path.includes('/head?'))).toBe(false)
    expect(screen.queryByText('스냅샷 5 · 객체 1개')).not.toBeInTheDocument()
  })

  it('does not reuse a loaded snapshot under a replacement grant', async () => {
    prepareRestoreBrowser(new Uint8Array(32).fill(5))
    const client = renderBrowser()
    fireEvent.click(await screen.findByRole('button', { name: '스냅샷 목록 불러오기' }))
    await screen.findByText('스냅샷 5 · 객체 1개')
    const next = capabilities()
    next.capabilities[0]!.grant_hash = restoreGrantHash
    client.setQueryData(['peerArchives', 'capabilities'], next)
    await waitFor(() => expect(screen.queryByText('스냅샷 5 · 객체 1개')).not.toBeInTheDocument())
    expect(screen.queryByRole('button', { name: 'Passkey로 재생 키 받기' })).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: '스냅샷 목록 불러오기' })).toBeEnabled()
  })

  const scopedID = `snap_${'c'.repeat(64)}`
  function prepareScopedBrowser(change?: (response: ReturnType<typeof head>) => void, changeBoth = false) {
    const calls: string[] = []
    const grants = capabilities()
    vi.stubGlobal('fetch', vi.fn(async (input: RequestInfo | URL) => {
      const path = String(input)
      calls.push(path)
      if (path === '/api/peer-archives/capabilities') return Response.json({
        ...grants, capabilities: grants.capabilities.map(item => ({ ...item, snapshot_id: scopedID })),
      })
      const requestedNode = path.split('/')[3] ?? ''
      if (path.includes(`/snapshots/${scopedID}?`)) {
        const response = head(requestedNode, scopedID, 3, `snap_${'b'.repeat(64)}`, `sha256:${'c'.repeat(64)}`)
        if (changeBoth || requestedNode === nodeB) change?.(response)
        return Response.json(response)
      }
      if (path.includes('/key-epochs?')) return Response.json({ node_id: requestedNode, archive_id: archiveID, snapshot_id: scopedID, key_epochs: [] })
      return Response.json({}, { status: 404 })
    }))
    renderBrowser()
    return calls
  }

  it('loads only the granted snapshot and requests its key epochs without browsing history', async () => {
    vi.stubGlobal('crypto', { subtle: {} })
    Object.defineProperty(window, 'isSecureContext', { configurable: true, value: true })
    vi.spyOn(HTMLMediaElement.prototype, 'pause').mockImplementation(() => {})
    vi.spyOn(HTMLMediaElement.prototype, 'load').mockImplementation(() => {})
    const calls = prepareScopedBrowser()
    expect(await screen.findByRole('option')).toHaveTextContent(`스냅샷 ${scopedID}만 허용`)
    fireEvent.click(screen.getByRole('button', { name: '허용된 스냅샷 불러오기' }))
    expect(await screen.findByText('허용된 스냅샷 3 · 객체 1개')).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: '이전 스냅샷' })).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: '최신 스냅샷' })).not.toBeInTheDocument()
    fireEvent.change(screen.getByLabelText('Global Identity 복구 문구'), { target: { value: 'recovery phrase fixture' } })
    fireEvent.click(screen.getByRole('button', { name: '복호화 재생' }))
    await waitFor(() => expect(calls.filter(path => path.includes('/key-epochs?')).map(path => path.split('/')[3])).toEqual([nodeA, nodeB]))
    expect(calls.filter(path => path.includes(`/snapshots/${scopedID}?`))).toHaveLength(2)
    for (const path of calls.filter(path => path !== '/api/peer-archives/capabilities')) {
      expect(path).toContain(`/snapshots/${scopedID}`)
      expect(path).toContain(`grant_hash=${encodeURIComponent(grantHash)}`)
    }
  })

  it.each(['byte_extent', 'packet_batch'] as const)('does not offer HLS playback for %s snapshots', async unitKind => {
    prepareScopedBrowser(response => {
      const object = response.snapshot.content.objects[0]!
      object.timeline_ordinal = 1
      object.duration = 0
      object.coordinate.sequence = 1
      Object.assign(object, { plaintext_size: 188 })
      Object.assign(object.coordinate, { kind: 'media', unit_kind: unitKind })
    }, true)
    fireEvent.click(await screen.findByRole('button', { name: '허용된 스냅샷 불러오기' }))
    expect(await screen.findByText('허용된 스냅샷 3 · 객체 1개')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: '복원 키 확인' })).toBeDisabled()
    expect(screen.getByRole('button', { name: 'Passkey로 복원 키 받기' })).toBeDisabled()
    expect(document.querySelector('video')).toBeNull()
  })

  it.each(['sequence', 'invalid sequence', 'id', 'archive', 'node', 'predecessor', 'hash'])('rejects a conflicting scoped snapshot %s', async mismatch => {
    const calls = prepareScopedBrowser(response => {
      if (mismatch === 'sequence') response.snapshot.sequence = 4
      if (mismatch === 'invalid sequence') response.snapshot.sequence = 0
      if (mismatch === 'id') response.snapshot.snapshot_id = `snap_${'a'.repeat(64)}`
      if (mismatch === 'archive') response.snapshot.content.archive_id = `arc_${'Z'.repeat(22)}`
      if (mismatch === 'node') response.node_id = nodeA
      if (mismatch === 'predecessor') response.snapshot.previous_snapshot_id = `snap_${'a'.repeat(64)}`
      if (mismatch === 'hash') response.snapshot.content_hash = `sha256:${'a'.repeat(64)}`
    }, mismatch === 'invalid sequence' || mismatch === 'hash')
    fireEvent.click(await screen.findByRole('button', { name: '허용된 스냅샷 불러오기' }))
    expect(await screen.findByRole('alert')).toHaveTextContent('연결된 복제본의 불변 스냅샷이 서로 다릅니다')
    expect(screen.queryByRole('button', { name: '복호화 재생' })).not.toBeInTheDocument()
    expect(calls.some(path => path.includes('/head?'))).toBe(false)
  })

  it.each([false, true])('walks the predecessor chain under the same capability (one peer unavailable: %s)', async unavailable => {
    const previousID = `snap_${'b'.repeat(64)}`
    vi.spyOn(HTMLMediaElement.prototype, 'pause').mockImplementation(() => {})
    vi.spyOn(HTMLMediaElement.prototype, 'load').mockImplementation(() => {})
    const calls: string[] = []
    vi.stubGlobal('fetch', vi.fn(async (input: RequestInfo | URL) => {
      const path = String(input)
      calls.push(path)
      if (path === '/api/peer-archives/capabilities') return new Response(JSON.stringify(capabilities()), { status: 200, headers: { 'Content-Type': 'application/json' } })
      const requestedNode = path.match(/^\/api\/peer-archives\/([^/]+)\//u)?.[1] ?? ''
      if (path.includes('/head?')) return new Response(JSON.stringify(head(requestedNode, `snap_${'c'.repeat(64)}`, 5, previousID)), { status: 200, headers: { 'Content-Type': 'application/json' } })
      if (unavailable && requestedNode === nodeA && path.includes(`/snapshots/${previousID}?`)) {
        return Response.json({ code: 'peer_unavailable', message: 'unavailable' }, { status: 503 })
      }
      if (path.includes(`/snapshots/${previousID}?`)) return new Response(JSON.stringify(head(requestedNode, previousID, 4)), { status: 200, headers: { 'Content-Type': 'application/json' } })
      return new Response('{}', { status: 404, headers: { 'Content-Type': 'application/json' } })
    }))
    renderBrowser()

    fireEvent.click(await screen.findByRole('button', { name: '스냅샷 목록 불러오기' }))
    expect(await screen.findByText('스냅샷 5 · 객체 1개')).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: '이전 스냅샷' }))
    fireEvent.change(screen.getByLabelText('Global Identity 복구 문구'), { target: { value: 'recovery phrase fixture' } })
    const recovery = screen.getByRole('button', { name: '복호화 재생' })
    const passkey = screen.getByRole('button', { name: 'Passkey로 재생 키 받기' })
    expect(recovery).toBeDisabled()
    expect(passkey).toBeDisabled()
    expect(await screen.findByText('스냅샷 4 · 객체 1개')).toBeInTheDocument()
    if (unavailable) expect(screen.getByText('응답한 복제본 1/2개만 확인했습니다. 응답하지 않은 노드는 비교되지 않았습니다.')).toBeInTheDocument()
    expect(recovery).toBeEnabled()
    expect(passkey).toBeEnabled()
    const historicalRequests = calls.filter(path => path.includes(`/snapshots/${previousID}?`))
    expect(historicalRequests).toHaveLength(2)
    for (const request of historicalRequests) {
      expect(request).toContain(`owner_subject_id=${ownerSubjectID}`)
      expect(request).toContain(`archive_id=${archiveID}`)
      expect(request).toContain(`grant_hash=${encodeURIComponent(grantHash)}`)
    }
    expect(screen.getByRole('button', { name: '최신 스냅샷' })).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: '최신 스냅샷' }))
    expect(await screen.findByText('스냅샷 5 · 객체 1개')).toBeInTheDocument()
  })

  it('refuses to choose an old snapshot if connected replicas disagree about its content', async () => {
    const previousID = `snap_${'b'.repeat(64)}`
    vi.spyOn(HTMLMediaElement.prototype, 'pause').mockImplementation(() => {})
    vi.spyOn(HTMLMediaElement.prototype, 'load').mockImplementation(() => {})
    vi.stubGlobal('fetch', vi.fn(async (input: RequestInfo | URL) => {
      const path = String(input)
      if (path === '/api/peer-archives/capabilities') return new Response(JSON.stringify(capabilities()), { status: 200, headers: { 'Content-Type': 'application/json' } })
      const requestedNode = path.match(/^\/api\/peer-archives\/([^/]+)\//u)?.[1] ?? ''
      if (path.includes('/head?')) return new Response(JSON.stringify(head(requestedNode, `snap_${'c'.repeat(64)}`, 5, previousID)), { status: 200, headers: { 'Content-Type': 'application/json' } })
      const contentHash = requestedNode === nodeA ? `sha256:${'1'.repeat(64)}` : `sha256:${'2'.repeat(64)}`
      return new Response(JSON.stringify(head(requestedNode, previousID, 4, undefined, contentHash)), { status: 200, headers: { 'Content-Type': 'application/json' } })
    }))
    renderBrowser()

    fireEvent.click(await screen.findByRole('button', { name: '스냅샷 목록 불러오기' }))
    expect(await screen.findByText('스냅샷 5 · 객체 1개')).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: '이전 스냅샷' }))
    expect(await screen.findByRole('alert')).toHaveTextContent('연결된 복제본의 불변 스냅샷이 서로 다릅니다')
    expect(screen.queryByText('스냅샷 4 · 객체 1개')).not.toBeInTheDocument()
  })

  it.each(['snapshot', 'node', 'archive'])('refuses to auto-select when connected heads disagree on %s', async mismatch => {
    vi.stubGlobal('fetch', vi.fn(async (input: RequestInfo | URL) => {
      const path = String(input)
      if (path === '/api/peer-archives/capabilities') {
        return new Response(JSON.stringify(capabilities()), { status: 200, headers: { 'Content-Type': 'application/json' } })
      }
      const requestedNode = path.match(/^\/api\/peer-archives\/([^/]+)\/head/u)?.[1] ?? ''
      const response = head(requestedNode, `snap_${'a'.repeat(64)}`)
      if (requestedNode === nodeB) {
        if (mismatch === 'snapshot') response.snapshot.snapshot_id = `snap_${'b'.repeat(64)}`
        if (mismatch === 'node') response.node_id = nodeA
        if (mismatch === 'archive') response.snapshot.content.archive_id = `arc_${'x'.repeat(22)}`
      }
      return new Response(JSON.stringify(response), { status: 200, headers: { 'Content-Type': 'application/json' } })
    }))
    renderBrowser()

    fireEvent.click(await screen.findByRole('button', { name: '스냅샷 목록 불러오기' }))
    expect(await screen.findByRole('alert')).toHaveTextContent('연결된 복제본의 불변 스냅샷이 서로 다릅니다')
    expect(screen.queryByText(/스냅샷 5/u)).not.toBeInTheDocument()
  })

  it('refuses to auto-select matching snapshot content with different predecessor links', async () => {
    const predecessorA = `snap_${'a'.repeat(64)}`
    const predecessorB = `snap_${'b'.repeat(64)}`
    vi.stubGlobal('fetch', vi.fn(async (input: RequestInfo | URL) => {
      const path = String(input)
      if (path === '/api/peer-archives/capabilities') {
        return new Response(JSON.stringify(capabilities()), { status: 200, headers: { 'Content-Type': 'application/json' } })
      }
      const requestedNode = path.match(/^\/api\/peer-archives\/([^/]+)\//u)?.[1] ?? ''
      const predecessor = requestedNode === nodeA ? predecessorA : predecessorB
      return new Response(JSON.stringify(head(requestedNode, `snap_${'c'.repeat(64)}`, 5, predecessor)), { status: 200, headers: { 'Content-Type': 'application/json' } })
    }))
    renderBrowser()

    fireEvent.click(await screen.findByRole('button', { name: '스냅샷 목록 불러오기' }))

    expect(await screen.findByRole('alert')).toHaveTextContent('연결된 복제본의 불변 스냅샷이 서로 다릅니다')
    expect(screen.queryByText(/스냅샷 5/u)).not.toBeInTheDocument()
  })

  it.each(['predecessor', 'sequence', 'sequence on both peers'])('refuses matching historical content with an inconsistent %s', async mismatch => {
    const selectedPreviousID = `snap_${'b'.repeat(64)}`
    const predecessorA = `snap_${'a'.repeat(64)}`
    const predecessorB = `snap_${'c'.repeat(64)}`
    vi.spyOn(HTMLMediaElement.prototype, 'pause').mockImplementation(() => {})
    vi.spyOn(HTMLMediaElement.prototype, 'load').mockImplementation(() => {})
    vi.stubGlobal('fetch', vi.fn(async (input: RequestInfo | URL) => {
      const path = String(input)
      if (path === '/api/peer-archives/capabilities') {
        return new Response(JSON.stringify(capabilities()), { status: 200, headers: { 'Content-Type': 'application/json' } })
      }
      const requestedNode = path.match(/^\/api\/peer-archives\/([^/]+)\//u)?.[1] ?? ''
      if (path.includes('/head?')) {
        return new Response(JSON.stringify(head(requestedNode, `snap_${'d'.repeat(64)}`, 5, selectedPreviousID)), { status: 200, headers: { 'Content-Type': 'application/json' } })
      }
      const predecessor = mismatch === 'predecessor' && requestedNode === nodeB ? predecessorB : predecessorA
      const sequence = mismatch === 'sequence on both peers' || (mismatch === 'sequence' && requestedNode === nodeB) ? 3 : 4
      return new Response(JSON.stringify(head(requestedNode, selectedPreviousID, sequence, predecessor)), { status: 200, headers: { 'Content-Type': 'application/json' } })
    }))
    renderBrowser()

    fireEvent.click(await screen.findByRole('button', { name: '스냅샷 목록 불러오기' }))
    expect(await screen.findByText('스냅샷 5 · 객체 1개')).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: '이전 스냅샷' }))

    expect(await screen.findByRole('alert')).toHaveTextContent('연결된 복제본의 불변 스냅샷이 서로 다릅니다')
    expect(screen.queryByText('스냅샷 4 · 객체 1개')).not.toBeInTheDocument()
  })

  it('reports connected replicas that could not be compared when another replica is available', async () => {
    vi.stubGlobal('fetch', vi.fn(async (input: RequestInfo | URL) => {
      const path = String(input)
      if (path === '/api/peer-archives/capabilities') {
        return new Response(JSON.stringify(capabilities()), { status: 200, headers: { 'Content-Type': 'application/json' } })
      }
      const requestedNode = path.match(/^\/api\/peer-archives\/([^/]+)\/head/u)?.[1] ?? ''
      if (requestedNode === nodeA) {
        return new Response(JSON.stringify({ code: 'peer_unavailable', message: 'unavailable' }), { status: 503, headers: { 'Content-Type': 'application/json' } })
      }
      return new Response(JSON.stringify(head(requestedNode)), { status: 200, headers: { 'Content-Type': 'application/json' } })
    }))
    renderBrowser()

    fireEvent.click(await screen.findByRole('button', { name: '스냅샷 목록 불러오기' }))
    expect(await screen.findByText('응답한 복제본 1/2개만 확인했습니다. 응답하지 않은 노드는 비교되지 않았습니다.')).toBeInTheDocument()
    expect(screen.getByText('스냅샷 5 · 객체 1개')).toBeInTheDocument()
  })

  it('discovers a usable key epoch from the peer without asking for manual numeric input', async () => {
    const calls: string[] = []
    vi.stubGlobal('fetch', vi.fn(async (input: RequestInfo | URL) => {
      const path = String(input)
      calls.push(path)
      if (path === '/api/peer-archives/capabilities') return new Response(JSON.stringify(capabilities()), { status: 200, headers: { 'Content-Type': 'application/json' } })
      if (path.includes('/head?')) {
        const requestedNode = path.match(/^\/api\/peer-archives\/([^/]+)\/head/u)?.[1] ?? ''
        return new Response(JSON.stringify(head(requestedNode)), { status: 200, headers: { 'Content-Type': 'application/json' } })
      }
      if (path.includes('/key-epochs?')) return new Response(JSON.stringify({ node_id: nodeA, archive_id: archiveID, snapshot_id: `snap_${'c'.repeat(64)}`, key_epochs: ['7', '5'] }), { status: 200, headers: { 'Content-Type': 'application/json' } })
      if (path.includes('/manifest?')) {
        const keyEpoch = new URL(path, 'https://recorder.test').searchParams.get('key_epoch') ?? ''
        return new Response(JSON.stringify({ replica_manifest_version: 'ir.replica-manifest/1', archive_id: archiveID, snapshot_id: `snap_${'c'.repeat(64)}`, key_epoch: keyEpoch, objects: [] }), { status: 200, headers: { 'Content-Type': 'application/json' } })
      }
      if (path.includes('/key-envelope?')) return new Response(JSON.stringify({ envelope_version: 'ir.key-envelope/1' }), { status: 200, headers: { 'Content-Type': 'application/json' } })
      return new Response('{}', { status: 404, headers: { 'Content-Type': 'application/json' } })
    }))
    vi.stubGlobal('crypto', { subtle: {} })
    Object.defineProperty(window, 'isSecureContext', { configurable: true, value: true })
    const NativeURL = URL
    const revokeObjectURL = vi.fn()
    vi.stubGlobal('URL', Object.assign(class extends NativeURL {}, { createObjectURL: vi.fn(() => 'blob:peer-playback'), revokeObjectURL }))
    const dek = new Uint8Array(32).fill(0x7b)
    vi.mocked(openArchiveDEK).mockResolvedValue(dek)
    const pause = vi.spyOn(HTMLMediaElement.prototype, 'pause').mockImplementation(() => {})
    const load = vi.spyOn(HTMLMediaElement.prototype, 'load').mockImplementation(() => {})
    const queryClient = renderBrowser()

    fireEvent.click(await screen.findByRole('button', { name: '스냅샷 목록 불러오기' }))
    await screen.findByText('스냅샷 5 · 객체 1개')
    expect(screen.queryByLabelText('키 Epoch')).not.toBeInTheDocument()
    fireEvent.change(screen.getByLabelText('Global Identity 복구 문구'), { target: { value: 'recovery phrase fixture' } })
    fireEvent.click(screen.getByRole('button', { name: '복호화 재생' }))

    expect(await screen.findByText('확인된 키 Epoch: 7')).toBeInTheDocument()
    expect(calls.some(path => path.includes('/key-epochs?'))).toBe(true)
    expect(calls.some(path => path.includes('/manifest?') && path.includes('key_epoch=7'))).toBe(true)
    expect(calls.some(path => path.includes('/key-envelope?') && path.includes('key_epoch=7'))).toBe(true)

    queryClient.setQueryData(['peerArchives', 'capabilities'], {
      ...capabilities(),
      sessions: [],
    })

    await waitFor(() => {
      expect(pause).toHaveBeenCalled()
      expect(load).toHaveBeenCalled()
      expect(revokeObjectURL).toHaveBeenCalledWith('blob:peer-playback')
      expect(dek.every(byte => byte === 0)).toBe(true)
      expect(screen.getByRole('alert')).toHaveTextContent('Recorder 연결이 끊겨 재생을 중지하고 복호화 키를 지웠습니다.')
      expect(screen.getByRole('button', { name: '복호화 재생' })).toBeDisabled()
      expect(screen.getByRole('button', { name: 'Passkey로 재생 키 받기' })).toBeDisabled()
    })

    queryClient.setQueryData(['peerArchives', 'capabilities'], capabilities())
    expect(await screen.findByRole('status')).toHaveTextContent('Recorder 연결이 복구됐습니다.')
    expect(screen.getByRole('button', { name: 'Passkey로 재생 키 받기' })).toBeEnabled()
    // A second loss before reauthorization must invalidate the ready message.
    queryClient.setQueryData(['peerArchives', 'capabilities'], { ...capabilities(), sessions: [] })
    expect(await screen.findByRole('alert')).toHaveTextContent('Recorder 연결이 끊겨')
    expect(screen.queryByText(/Recorder 연결이 복구됐습니다/u)).not.toBeInTheDocument()
    queryClient.setQueryData(['peerArchives', 'capabilities'], capabilities())
    expect(await screen.findByRole('status')).toHaveTextContent('Recorder 연결이 복구됐습니다.')
    const secondDEK = new Uint8Array(32).fill(0x5a)
    vi.mocked(openArchiveDEK).mockResolvedValue(secondDEK)
    fireEvent.change(screen.getByLabelText('Global Identity 복구 문구'), { target: { value: 'recovery phrase fixture' } })
    fireEvent.click(screen.getByRole('button', { name: '복호화 재생' }))
    expect(await screen.findByText('확인된 키 Epoch: 7')).toBeInTheDocument()

    const ambiguousIdentity = `gi_${'Z'.repeat(22)}`
    queryClient.setQueryData(['peerArchives', 'capabilities'], {
      ...capabilities(),
      sessions: [...capabilities().sessions, { identity_id: ambiguousIdentity, node_id: nodeA, connected_at: new Date().toISOString() }],
    })
    await waitFor(() => {
      expect(revokeObjectURL).toHaveBeenCalledTimes(2)
      expect(secondDEK.every(byte => byte === 0)).toBe(true)
      expect(screen.getByRole('alert')).toHaveTextContent('연결된 Recorder 신원이 달라지거나 여러 신원으로 모호해져')
      expect(screen.getByRole('button', { name: 'Passkey로 재생 키 받기' })).toBeDisabled()
    })

    queryClient.setQueryData(['peerArchives', 'capabilities'], capabilities())
    fireEvent.change(screen.getByLabelText('Global Identity 복구 문구'), { target: { value: 'recovery phrase fixture' } })
    await waitFor(() => expect(screen.getByRole('button', { name: '복호화 재생' })).toBeEnabled())
    const thirdDEK = new Uint8Array(32).fill(0x3c)
    vi.mocked(openArchiveDEK).mockResolvedValue(thirdDEK)
    fireEvent.click(screen.getByRole('button', { name: '복호화 재생' }))
    expect(await screen.findByText('확인된 키 Epoch: 7')).toBeInTheDocument()

    queryClient.setQueryData(['peerArchives', 'capabilities'], { ...capabilities(), capabilities: [] })
    await waitFor(() => {
      expect(revokeObjectURL).toHaveBeenCalledTimes(3)
      expect(thirdDEK.every(byte => byte === 0)).toBe(true)
      expect(screen.getByRole('alert')).toHaveTextContent('아카이브 권한이 만료되거나 철회되어 재생을 중지하고 복호화 키를 지웠습니다.')
    })
  })

  it.each([
    { currentTime: 2.25, readyState: 4, expected: 2.25 },
    { currentTime: 0, readyState: 0, expected: 1.25 },
    { currentTime: 0, readyState: 4, expected: 0 },
  ])('resumes only after reauthorization and isolates retired tracks at $currentTime with readyState $readyState', async ({ currentTime, readyState, expected }) => {
    const original = new Uint8Array(32).fill(7)
    prepareRestoreBrowser(original)
    const plan = { tracks: ['main', 'alternate'], objects: new Map(), playlist: () => '#EXTM3U' }
    vi.mocked(createPeerPlaybackPlan).mockReturnValueOnce(plan).mockReturnValueOnce(plan)
    const client = renderBrowser()
    fireEvent.click(await screen.findByRole('button', { name: '스냅샷 목록 불러오기' }))
    await screen.findByText('스냅샷 5 · 객체 1개')
    const video = document.querySelector('video')!
    const reveal = vi.fn()
    video.scrollIntoView = reveal
    const authenticate = async () => {
      fireEvent.change(screen.getByLabelText('Global Identity 복구 문구'), { target: { value: 'recovery phrase fixture' } })
      fireEvent.click(screen.getByRole('button', { name: '복호화 재생' }))
      await screen.findByText('확인된 키 Epoch: 7')
    }
    expect(reveal).not.toHaveBeenCalled()
    await authenticate()
    expect(video).toHaveAttribute('preload', 'auto')
    await waitFor(() => expect(reveal).toHaveBeenCalledTimes(1))
    video.currentTime = 1.25
    fireEvent.change(screen.getByLabelText('트랙'), { target: { value: 'alternate' } })
    await waitFor(() => expect(players).toHaveLength(2))
    act(() => players[0]!.fatal())
    expect(original[0]).toBe(7)
    expect(players[1]?.startPosition).toBe(1.25)
    Object.defineProperty(video, 'readyState', { configurable: true, value: readyState })
    video.currentTime = currentTime
    client.setQueryData(['peerArchives', 'capabilities'], { ...capabilities(), sessions: [] })
    await waitFor(() => expect(original.every(byte => byte === 0)).toBe(true))
    client.setQueryData(['peerArchives', 'capabilities'], capabilities())
    expect(await screen.findByRole('status')).toHaveTextContent('Recorder 연결이 복구됐습니다.')
    expect(players).toHaveLength(2)
    expect(reveal).toHaveBeenCalledTimes(1)
    const fresh = new Uint8Array(32).fill(8)
    vi.mocked(openArchiveDEK).mockResolvedValueOnce(fresh)
    await authenticate()
    expect(screen.getByLabelText('트랙')).toHaveValue('alternate')
    await waitFor(() => expect(reveal).toHaveBeenCalledTimes(2))
    expect(players[2]?.startPosition).toBe(expected)
    act(() => players[1]!.fatal())
    expect(fresh[0]).toBe(8)
    act(() => players[2]!.fatal())
    expect(fresh.every(byte => byte === 0)).toBe(true)
    expect(screen.queryByText('확인된 키 Epoch: 7')).not.toBeInTheDocument()
  })

  it('discards the position if a grant disappears while waiting for reauthorization', async () => {
    prepareRestoreBrowser(new Uint8Array(32).fill(5))
    const client = renderBrowser()
    fireEvent.click(await screen.findByRole('button', { name: '스냅샷 목록 불러오기' }))
    await screen.findByText('스냅샷 5 · 객체 1개')
    const authenticate = async () => {
      fireEvent.change(screen.getByLabelText('Global Identity 복구 문구'), { target: { value: 'recovery phrase fixture' } })
      fireEvent.click(screen.getByRole('button', { name: '복호화 재생' }))
      await screen.findByText('확인된 키 Epoch: 7')
    }
    await authenticate()
    document.querySelector('video')!.currentTime = 2
    const key = ['peerArchives', 'capabilities']
    client.setQueryData(key, { ...capabilities(), sessions: [] })
    expect(await screen.findByRole('alert')).toHaveTextContent('Recorder 연결이 끊겨')
    client.setQueryData(key, capabilities())
    expect(await screen.findByRole('status')).toHaveTextContent('Recorder 연결이 복구됐습니다.')
    client.setQueryData(key, { ...capabilities(), capabilities: [] })
    expect(await screen.findByRole('alert')).toHaveTextContent('아카이브 권한이 만료되거나 철회되어')
    expect(screen.queryByText(/Recorder 연결이 복구됐습니다/u)).not.toBeInTheDocument()
    client.setQueryData(key, capabilities())
    vi.mocked(openArchiveDEK).mockResolvedValueOnce(new Uint8Array(32).fill(6))
    await waitFor(() => expect(screen.getByRole('button', { name: 'Passkey로 재생 키 받기' })).toBeEnabled())
    await authenticate()
    expect(players[1]?.startPosition).toBe(0)
  })

  it.each(['lost peer', 'revoked', 'expiry', 'pagehide', 'reload', 'phrase', 'changed receiver'])('clears an unsubmitted recovery file from the DOM and state on %s', async reason => {
    prepareRestoreBrowser(new Uint8Array(32))
    const client = renderBrowser()
    fireEvent.click(await screen.findByRole('button', { name: '스냅샷 목록 불러오기' }))
    await screen.findByText('스냅샷 5 · 객체 1개')
    const input = screen.getByLabelText<HTMLInputElement>('복구 파일')
    await userEvent.upload(input, new File(['fixture'], 'test.irrc'))
    expect(input.files).toHaveLength(1)
    expect(screen.getByRole('button', { name: '복호화 재생' })).toBeEnabled()
    const key = ['peerArchives', 'capabilities']
    if (reason === 'pagehide') fireEvent(window, new Event('pagehide'))
    if (reason === 'reload') fireEvent.click(screen.getByRole('button', { name: '스냅샷 목록 불러오기' }))
    if (reason === 'phrase') fireEvent.change(screen.getByLabelText('Global Identity 복구 문구'), { target: { value: 'phrase' } })
    if (reason === 'changed receiver') client.setQueryData(key, { ...capabilities(), local_node_id: nodeB })
    if (reason === 'lost peer') client.setQueryData(key, { ...capabilities(), sessions: [] })
    if (reason === 'revoked') client.setQueryData(key, { ...capabilities(), capabilities: [] })
    if (reason === 'expiry') {
      const next = capabilities()
      next.capabilities[0]!.expires_at = new Date(Date.now() + 100).toISOString()
      client.setQueryData(key, next)
    }
    await waitFor(() => expect(input.files).toHaveLength(0))
    if (reason === 'phrase') fireEvent.change(screen.getByLabelText('Global Identity 복구 문구'), { target: { value: '' } })
    client.setQueryData(key, capabilities())
    await waitFor(() => expect(screen.getByRole('button', { name: 'Passkey로 재생 키 받기' })).toBeEnabled())
    expect(screen.getByRole('button', { name: '복호화 재생' })).toBeDisabled()
  })

  it.each(['phrase', 'file'])('forgets the recovery %s after switching grants and returning', async source => {
    prepareRestoreBrowser(new Uint8Array(32))
    const next = capabilities()
    next.capabilities.push({ ...next.capabilities[0]!, grant_hash: restoreGrantHash })
    vi.spyOn(peerArchivesAPI, 'capabilities').mockResolvedValue(next)
    renderBrowser()
    const load = async () => {
      fireEvent.click(await screen.findByRole('button', { name: '스냅샷 목록 불러오기' }))
      await screen.findByText('스냅샷 5 · 객체 1개')
    }
    await load()
    const input = screen.getByLabelText<HTMLInputElement>('복구 파일')
    if (source === 'file') await userEvent.upload(input, new File(['fixture'], 'test.irrc'))
    else fireEvent.change(screen.getByLabelText('Global Identity 복구 문구'), { target: { value: 'phrase' } })
    expect(screen.getByRole('button', { name: '복호화 재생' })).toBeEnabled()
    for (const value of [restoreGrantHash, grantHash]) {
      fireEvent.change(screen.getByRole('combobox'), { target: { value } })
      expect(input.files).toHaveLength(0)
      await load()
      expect(screen.getByLabelText('Global Identity 복구 문구')).toHaveValue('')
      expect(screen.getByRole('button', { name: '복호화 재생' })).toBeDisabled()
    }
  })

  it('uses the selected file once and clears the file picker before authorization completes', async () => {
    prepareRestoreBrowser(new Uint8Array(32))
    const client = renderBrowser()
    fireEvent.click(await screen.findByRole('button', { name: '스냅샷 목록 불러오기' }))
    await screen.findByText('스냅샷 5 · 객체 1개')
    const input = screen.getByLabelText<HTMLInputElement>('복구 파일')
    const file = new File(['fixture'], 'test.irrc')
    const entropy = new Uint8Array(32).fill(7)
    let release!: () => void
    vi.mocked(decodeRecoveryFileBlob).mockImplementationOnce(() => new Promise(resolve => { release = () => resolve(entropy) }))
    await userEvent.upload(input, file)
    fireEvent.click(screen.getByRole('button', { name: '복호화 재생' }))
    expect(decodeRecoveryFileBlob).toHaveBeenCalledWith(file)
    expect(input.files).toHaveLength(0)
    client.setQueryData(['peerArchives', 'capabilities'], { ...capabilities(), sessions: [] })
    expect(await screen.findByRole('alert')).toHaveTextContent('Recorder 연결이 끊겨')
    await act(async () => { release() })
    expect(entropy.every(byte => byte === 0)).toBe(true)
    expect(players).toHaveLength(0)
  })

  it('rejects late plaintext and further range reads before React renders a revoked grant', async () => {
    const dek = new Uint8Array(32).fill(9)
    prepareRestoreBrowser(dek)
    const objects = new Map()
    objects.set('test', { objectID: 'test' })
    vi.mocked(createPeerPlaybackPlan).mockReturnValueOnce({ tracks: ['main'], objects, playlist: () => '#EXTM3U' })
    const client = renderBrowser()
    fireEvent.click(await screen.findByRole('button', { name: '스냅샷 목록 불러오기' }))
    await screen.findByText('스냅샷 5 · 객체 1개')
    fireEvent.change(screen.getByLabelText('Global Identity 복구 문구'), { target: { value: 'recovery phrase fixture' } })
    fireEvent.click(screen.getByRole('button', { name: '복호화 재생' }))
    await screen.findByText('확인된 키 Epoch: 7')
    const load = vi.mocked(createPeerArchiveFragmentLoader).mock.lastCall![0]
    const range = vi.spyOn(peerArchivesAPI, 'ciphertextRange')
    const plaintext = new Uint8Array(8).fill(7)
    vi.mocked(decryptPeerPlaybackObject).mockImplementationOnce(async () => {
      client.setQueryData(['peerArchives', 'capabilities'], { ...capabilities(), capabilities: [] })
      return plaintext
    })
    const signal = new AbortController().signal
    await expect(load('test', signal)).rejects.toThrow()
    expect(plaintext.every(byte => byte === 0)).toBe(true)
    const read = vi.mocked(decryptPeerPlaybackObject).mock.lastCall![2]
    expect(() => read('test', 0, 8, signal)).toThrow()
    expect(range).not.toHaveBeenCalled()
    await waitFor(() => expect(dek.every(byte => byte === 0)).toBe(true))
  })

  it('retires the playing key when the receiving node changes even if peer and grants appear unchanged', async () => {
    const dek = new Uint8Array(32).fill(9)
    prepareRestoreBrowser(dek)
    const client = renderBrowser()
    fireEvent.click(await screen.findByRole('button', { name: '스냅샷 목록 불러오기' }))
    await screen.findByText('스냅샷 5 · 객체 1개')
    fireEvent.change(screen.getByLabelText('Global Identity 복구 문구'), { target: { value: 'recovery phrase fixture' } })
    fireEvent.click(screen.getByRole('button', { name: '복호화 재생' }))
    await screen.findByText('확인된 키 Epoch: 7')
    client.setQueryData(['peerArchives', 'capabilities'], { ...capabilitiesWithRestore(), local_node_id: nodeB })
    await waitFor(() => expect(dek.every(byte => byte === 0)).toBe(true))
    expect(screen.queryByText('확인된 키 Epoch: 7')).toBeNull()
  })

  it.each(['disconnected', 'revoked'])('retires a late DEK when authorization is %s during unwrap', async reason => {
    const dek = new Uint8Array(32).fill(9)
    prepareRestoreBrowser(dek)
    let release!: () => void
    const gate = new Promise<void>(resolve => { release = resolve })
    const unwrap = vi.fn(async () => { await gate; return dek })
    vi.mocked(openArchiveDEK).mockImplementationOnce(unwrap)
    const client = renderBrowser()
    fireEvent.click(await screen.findByRole('button', { name: '스냅샷 목록 불러오기' }))
    await screen.findByText('스냅샷 5 · 객체 1개')
    fireEvent.change(screen.getByLabelText('Global Identity 복구 문구'), { target: { value: 'recovery phrase fixture' } })
    fireEvent.click(screen.getByRole('button', { name: '복호화 재생' }))
    await waitFor(() => expect(unwrap).toHaveBeenCalledOnce())
    const key = ['peerArchives', 'capabilities']
    client.setQueryData(key, { ...capabilities(), [reason === 'disconnected' ? 'sessions' : 'capabilities']: [] })
    expect(await screen.findByRole('alert')).toHaveTextContent(
      reason === 'disconnected' ? 'Recorder 연결이 끊겨' : '아카이브 권한이 만료되거나 철회되어',
    )
    // Even if the original view returns, the old operation must not publish.
    client.setQueryData(key, capabilities())
    await waitFor(() => expect(screen.getByRole('button', { name: 'Passkey로 재생 키 받기' })).toBeEnabled())
    await act(async () => { release() })
    await waitFor(() => expect(dek.every(byte => byte === 0)).toBe(true))
    expect(players).toHaveLength(0)
    // Restoring the capability list must not restore the interrupted attempt's secret.
    expect(screen.getByLabelText('Global Identity 복구 문구')).toHaveValue('')
    expect(screen.getByRole('button', { name: '복호화 재생' })).toBeDisabled()
  })

  it.each(['options', 'assertion'])('checks receiver identity before using late Passkey %s', async stage => {
    prepareRestoreBrowser(new Uint8Array(32))
    const client = renderBrowser()
    const replaceReceiver = () => client.setQueryData(['peerArchives', 'capabilities'], { ...capabilities(), local_node_id: nodeB })
    const prompt = vi.fn(async () => {
      if (stage === 'assertion') replaceReceiver()
      return {}
    })
    vi.stubGlobal('navigator', { credentials: { get: prompt } })
    const pair = createSessionDEKKeyPair()
    vi.mocked(createSessionDEKKeyPair).mockReturnValueOnce(pair)
    const finish = vi.spyOn(globalIdentityAPI, 'loginFinish')
    vi.spyOn(globalIdentityAPI, 'loginOptions').mockImplementationOnce(async () => {
      if (stage === 'options') replaceReceiver()
      return { publicKey: { challenge: 'AQID' } }
    })
    fireEvent.click(await screen.findByRole('button', { name: '스냅샷 목록 불러오기' }))
    await screen.findByText('스냅샷 5 · 객체 1개')
    fireEvent.click(screen.getByRole('button', { name: 'Passkey로 재생 키 받기' }))
    await waitFor(() => expect(pair.destroy).toHaveBeenCalledOnce())
    expect(prompt).toHaveBeenCalledTimes(stage === 'options' ? 0 : 1)
    expect(finish).not.toHaveBeenCalled()
  })

  it('destroys the ephemeral key and ignores late Passkey options after revocation', async () => {
    prepareRestoreBrowser(new Uint8Array(32))
    const prompt = vi.fn()
    vi.stubGlobal('navigator', { credentials: { get: prompt } })
    const pair = createSessionDEKKeyPair()
    vi.mocked(createSessionDEKKeyPair).mockReturnValueOnce(pair)
    let release!: () => void
    const gate = new Promise<void>(resolve => { release = resolve })
    const options = vi.spyOn(globalIdentityAPI, 'loginOptions').mockImplementationOnce(async () => {
      await gate
      return { publicKey: { challenge: 'AQID' } }
    })
    const client = renderBrowser()
    fireEvent.click(await screen.findByRole('button', { name: '스냅샷 목록 불러오기' }))
    await screen.findByText('스냅샷 5 · 객체 1개')
    fireEvent.click(screen.getByRole('button', { name: 'Passkey로 재생 키 받기' }))
    await waitFor(() => expect(options).toHaveBeenCalledOnce())
    client.setQueryData(['peerArchives', 'capabilities'], { ...capabilities(), capabilities: [] })
    await waitFor(() => expect(pair.destroy).toHaveBeenCalledOnce())
    await act(async () => { release() })
    expect(prompt).not.toHaveBeenCalled()
    expect(pair.destroy).toHaveBeenCalledOnce()
    expect(players).toHaveLength(0)
  })

  function prepareProviderPlayback() {
    const dek = new Uint8Array(32).fill(0x4a)
    const requests = prepareRestoreBrowser(dek)
    const epochs = vi.spyOn(peerArchivesAPI, 'keyEpochs').mockImplementation(async node => ({
      node_id: node, archive_id: archiveID, snapshot_id: scopedID, key_epochs: node === nodeA ? [] : ['7'],
    }))
    const client = renderBrowser()
    const start = async () => {
      fireEvent.click(await screen.findByRole('button', { name: '스냅샷 목록 불러오기' }))
      await screen.findByText('스냅샷 5 · 객체 1개')
      fireEvent.change(screen.getByLabelText('Global Identity 복구 문구'), { target: { value: 'recovery phrase fixture' } })
      fireEvent.click(screen.getByRole('button', { name: '복호화 재생' }))
    }
    return { start, dek, requests, epochs, client }
  }

  it('does not retain new recovery input or start another authorization during pending or active playback', async () => {
    const { start } = prepareProviderPlayback()
    let release!: () => void
    const gate = new Promise<void>(resolve => { release = resolve })
    vi.mocked(openArchiveDEK).mockImplementationOnce(async () => {
      await gate
      return new Uint8Array(32).fill(7)
    })
    const user = userEvent.setup()
    await start()
    const phrase = screen.getByLabelText('Global Identity 복구 문구')
    const file = screen.getByLabelText<HTMLInputElement>('복구 파일')
    const passkey = screen.getByRole('button', { name: 'Passkey로 재생 키 받기' })
    const checkLocked = async () => {
      await user.type(phrase, 'second phrase')
      expect(phrase).toHaveValue('')
      await user.upload(file, new File(['fixture'], 'test.irrc'))
      expect(file.files).toHaveLength(0)
      expect(passkey).toBeDisabled()
      expect(screen.getByRole('button', { name: '복호화 재생' })).toBeDisabled()
    }
    await checkLocked()
    await act(async () => { release() })
    await screen.findByText('확인된 키 Epoch: 7')
    await checkLocked()
    fireEvent.click(screen.getByRole('button', { name: '재생 종료' }))
    expect(phrase).toBeEnabled()
    expect(file).toBeEnabled()
    expect(passkey).toBeEnabled()
  })

  it.each(['empty', 'peer timeout'])('binds playback and disconnect cleanup to the second provider after %s', async reason => {
    const { start, dek, requests, epochs, client } = prepareProviderPlayback()
    if (reason === 'peer timeout') epochs.mockRejectedValueOnce(new APIError(504, 'timeout', undefined, 'peer_archive_timeout'))
    await start()
    await screen.findByText('확인된 키 Epoch: 7')
    expect(epochs.mock.calls.map(call => call[0])).toEqual([nodeA, nodeB])
    const reads = requests.filter(({ path }) => path.includes('/manifest?') || path.includes('/key-envelope?'))
    expect(reads).toHaveLength(2)
    for (const { path } of reads) expect(path).toContain(`/${nodeB}/snapshots/${scopedID}/`)
    const changed = capabilitiesWithRestore()
    changed.sessions = changed.sessions.filter(peer => peer.node_id !== nodeB)
    client.setQueryData(['peerArchives', 'capabilities'], changed)
    expect(await screen.findByRole('alert')).toHaveTextContent('Recorder 연결이 끊겨')
    expect(dek.every(byte => byte === 0)).toBe(true)
  })

  it('clears the selected fallback key at its supplier deadline without another poll', async () => {
    const { start, client, dek } = prepareProviderPlayback()
    await start()
    await screen.findByText('확인된 키 Epoch: 7')
    const next = capabilitiesWithRestore()
    next.capabilities[0]!.supplier_valid_until[nodeB] = new Date(Date.now() + 150).toISOString()
    client.setQueryData(['peerArchives', 'capabilities'], next)
    expect(await screen.findByRole('alert')).toHaveTextContent('아카이브 권한이 만료되거나 철회되어')
    expect(dek.every(byte => byte === 0)).toBe(true)
    expect(players).toHaveLength(1)
  })

  it.each(['only B', 'A now usable', 'epoch changed', 'B empty', 'B timeout'])('pins reconnect authorization to the previous provider and epoch when %s', async change => {
    const { start, dek, epochs, client, requests } = prepareProviderPlayback()
    await start()
    await screen.findByText('확인된 키 Epoch: 7')
    document.querySelector('video')!.currentTime = 2.5
    const key = ['peerArchives', 'capabilities']
    client.setQueryData(key, { ...capabilitiesWithRestore(), sessions: [] })
    expect(await screen.findByRole('alert')).toHaveTextContent('Recorder 연결이 끊겨')
    expect(dek.every(byte => byte === 0)).toBe(true)
    const next = capabilitiesWithRestore()
    if (change === 'only B') next.sessions = next.sessions.filter(peer => peer.node_id === nodeB)
    client.setQueryData(key, next)
    expect(await screen.findByRole('status')).toHaveTextContent('Recorder 연결이 복구됐습니다.')
    epochs.mockClear().mockImplementation(async node => {
      if (node === nodeB && change === 'B timeout') throw new APIError(504, 'timeout', undefined, 'peer_archive_timeout')
      return {
        node_id: node, archive_id: archiveID, snapshot_id: scopedID,
        key_epochs: node === nodeB && change === 'B empty' ? [] : change === 'epoch changed' ? ['8', '7'] : ['7'],
      }
    })
    requests.length = 0
    vi.mocked(openArchiveDEK).mockResolvedValue(new Uint8Array(32).fill(9))
    fireEvent.change(screen.getByLabelText('Global Identity 복구 문구'), { target: { value: 'recovery phrase fixture' } })
    fireEvent.click(screen.getByRole('button', { name: '복호화 재생' }))
    if (change === 'only B' || change === 'A now usable') {
      await screen.findByText('확인된 키 Epoch: 7')
      expect(players[1]?.startPosition).toBe(2.5)
    } else {
      await screen.findByRole('alert')
      expect(players).toHaveLength(1)
      expect(requests.some(({ path }) => path.includes('/manifest?') || path.includes('/key-envelope?'))).toBe(false)
    }
    expect(epochs.mock.calls).toEqual([[nodeB, ownerSubjectID, archiveID, grantHash, scopedID]])
  })

  it('discards late epochs when the replacement session changes identity during discovery', async () => {
    const { start, epochs, requests, client } = prepareProviderPlayback()
    let release!: () => void
    const gate = new Promise<void>(resolve => { release = resolve })
    epochs.mockImplementation(async node => {
      if (node === nodeB) await gate
      return { node_id: node, archive_id: archiveID, snapshot_id: scopedID, key_epochs: node === nodeB ? ['7'] : [] }
    })
    await start()
    await waitFor(() => expect(epochs).toHaveBeenCalledTimes(2))
    const changed = capabilitiesWithRestore()
    changed.sessions = changed.sessions.map(peer => peer.node_id === nodeB ? { ...peer, identity_id: `gi_${'X'.repeat(22)}` } : peer)
    client.setQueryData(['peerArchives', 'capabilities'], changed)
    await screen.findByRole('alert')
    await act(async () => { release() })
    expect(requests.some(({ path }) => path.includes('/manifest?') || path.includes('/key-envelope?'))).toBe(false)
  })

  it('checks the selected replacement provider again before restoring plaintext', async () => {
    const { start, dek, requests } = prepareProviderPlayback()
    await start()
    await screen.findByText('확인된 키 Epoch: 7')
    const changed = capabilitiesWithRestore()
    changed.sessions = changed.sessions.filter(peer => peer.node_id !== nodeB)
    vi.spyOn(peerArchivesAPI, 'capabilities').mockResolvedValue(changed)
    fireEvent.click(screen.getByLabelText('이 장치에 평문 복사본을 저장하는 것을 확인합니다.'))
    fireEvent.click(screen.getByRole('button', { name: '읽기 전용 복사본 복원' }))
    await waitFor(() => expect(dek.every(byte => byte === 0)).toBe(true))
    expect(requests.some(({ path }) => path.startsWith('/api/replica-restores'))).toBe(false)
  })

  it.each(['denied', 'authority', 'gateway', 'network', 'binding', 'malformed', 'envelope', 'unwrap'])('stops provider discovery on %s failure', async failure => {
    const { start, epochs, requests } = prepareProviderPlayback()
    if (failure === 'denied') epochs.mockRejectedValueOnce(new APIError(403, 'denied'))
    else if (failure === 'authority') epochs.mockRejectedValueOnce(new APIError(503, 'unavailable', undefined, 'peer_archive_authority_unavailable'))
    else if (failure === 'gateway') epochs.mockRejectedValueOnce(new APIError(504, 'gateway timeout'))
    else if (failure === 'network') epochs.mockRejectedValueOnce(new APIError(0, 'offline'))
    else epochs.mockResolvedValueOnce({
      node_id: failure === 'binding' ? nodeB : nodeA, archive_id: archiveID, snapshot_id: scopedID,
      key_epochs: failure === 'binding' ? [] : failure === 'malformed' ? ['7', '8'] : ['7', '5'],
    })
    if (failure === 'envelope') vi.spyOn(peerArchivesAPI, 'keyEnvelope').mockRejectedValueOnce(new APIError(503, 'unavailable'))
    if (failure === 'unwrap') vi.mocked(openArchiveDEK).mockRejectedValueOnce(new Error('invalid envelope'))
    await start()
    await screen.findByRole('alert')
    expect(epochs.mock.calls.map(call => call[0])).toEqual([nodeA])
    expect(requests.filter(({ path }) => path.includes('/manifest?'))).toHaveLength(['envelope', 'unwrap'].includes(failure) ? 1 : 0)
    expect(screen.queryByText(/확인된 키 Epoch/u)).not.toBeInTheDocument()
  })

  it.each([nodeA, nodeB])('uses one Passkey prompt and binds ephemeral key delivery to %s', async supplier => {
    vi.stubGlobal('crypto', { subtle: {} })
    Object.defineProperty(window, 'isSecureContext', { configurable: true, value: true })
    const NativeURL = URL
    vi.stubGlobal('URL', Object.assign(class extends NativeURL {}, { createObjectURL: vi.fn(() => 'blob:passkey-playback'), revokeObjectURL: vi.fn() }))
    vi.spyOn(HTMLMediaElement.prototype, 'pause').mockImplementation(() => {})
    vi.spyOn(HTMLMediaElement.prototype, 'load').mockImplementation(() => {})
    vi.stubGlobal('navigator', { credentials: { get: vi.fn().mockResolvedValue({} as Credential) } })
    const loginOptions = vi.spyOn(globalIdentityAPI, 'loginOptions').mockResolvedValue({ publicKey: { challenge: 'AQID' } })
    const loginFinish = vi.spyOn(globalIdentityAPI, 'loginFinish').mockResolvedValue({ authenticated: true, identity_id: `gi_${'I'.repeat(22)}` })
    const identitySession = vi.spyOn(globalIdentityAPI, 'session').mockResolvedValue({
      authenticated: true,
      identity_id: `gi_${'I'.repeat(22)}`,
      global_csrf_token: 'test-global-csrf',
      playback_key_bound: true,
    })
    const keyEpochs = vi.spyOn(globalIdentityAPI, 'sessionKeyEpochs').mockImplementation(async node => ({
      node_id: node,
      archive_id: archiveID,
      snapshot_id: `snap_${'c'.repeat(64)}`,
      key_epochs: node === supplier ? ['7'] : [],
    }))
    const sessionEnvelope = vi.spyOn(globalIdentityAPI, 'sessionDEKEnvelope').mockResolvedValue({ envelope_version: 'ir.session-dek-envelope/1' } as never)
    vi.spyOn(peerArchivesAPI, 'manifest').mockResolvedValue({
      replica_manifest_version: 'ir.replica-manifest/1',
      archive_id: archiveID,
      snapshot_id: `snap_${'c'.repeat(64)}`,
      key_epoch: '7',
      objects: [],
    } as never)
    const calls: string[] = []
    vi.stubGlobal('fetch', vi.fn(async (input: RequestInfo | URL) => {
      const path = String(input)
      calls.push(path)
      if (path === '/api/peer-archives/capabilities') return new Response(JSON.stringify(capabilities()), { status: 200, headers: { 'Content-Type': 'application/json' } })
      const requestedNode = path.match(/^\/api\/peer-archives\/([^/]+)\/head/u)?.[1] ?? ''
      return new Response(JSON.stringify(head(requestedNode)), { status: 200, headers: { 'Content-Type': 'application/json' } })
    }))
    renderBrowser()

    fireEvent.click(await screen.findByRole('button', { name: '스냅샷 목록 불러오기' }))
    await screen.findByText('스냅샷 5 · 객체 1개')
    fireEvent.click(screen.getByRole('button', { name: 'Passkey로 재생 키 받기' }))

    expect(await screen.findByText('확인된 키 Epoch: 7')).toBeInTheDocument()
    expect(loginOptions).toHaveBeenCalledWith('AQID')
    expect(loginFinish).toHaveBeenCalledWith({ id: 'test-assertion' })
    expect(identitySession).toHaveBeenCalledOnce()
    expect(keyEpochs).toHaveBeenCalledWith(nodeA, ownerSubjectID, archiveID, grantHash, `snap_${'c'.repeat(64)}`)
    expect(navigator.credentials.get).toHaveBeenCalledOnce()
    expect(keyEpochs.mock.calls.map(call => call[0])).toEqual(supplier === nodeA ? [nodeA] : [nodeA, nodeB])
    expect(openSessionDEKEnvelope).toHaveBeenLastCalledWith(expect.anything(), expect.anything(), expect.objectContaining({ supplierNodeId: supplier }))
    expect(sessionEnvelope).toHaveBeenCalledWith(supplier, ownerSubjectID, archiveID, grantHash, `snap_${'c'.repeat(64)}`, '7', 'test-global-csrf')
    expect(calls.some(path => path.includes('/key-envelope?'))).toBe(false)
    expect(screen.queryByText('복구 문구 또는 복구 파일을 제공하세요.')).not.toBeInTheDocument()
  })

  it('does not transmit a restore key from HTTP localhost even in a secure context', async () => {
    const dek = new Uint8Array(32).fill(0x7b)
    const requests = prepareRestoreBrowser(dek, 200, true, 'http:')
    renderBrowser()

    fireEvent.click(await screen.findByRole('button', { name: '스냅샷 목록 불러오기' }))
    await screen.findByText('스냅샷 5 · 객체 1개')
    fireEvent.change(screen.getByLabelText('Global Identity 복구 문구'), { target: { value: 'recovery phrase fixture' } })
    fireEvent.click(screen.getByRole('button', { name: '복호화 재생' }))
    await screen.findByText('확인된 키 Epoch: 7')

    const restoreButton = screen.getByRole('button', { name: '읽기 전용 복사본 복원' })
    expect(restoreButton).toBeDisabled()
    expect(requests.some(request => request.path === '/api/replica-restores')).toBe(false)
    fireEvent.click(screen.getByLabelText('이 장치에 평문 복사본을 저장하는 것을 확인합니다.'))
    fireEvent.click(restoreButton)
    expect(requests.some(request => request.path === '/api/replica-restores')).toBe(false)
    expect(restoreButton).toBeDisabled()
  })

  it('requires explicit confirmation, sends the restore capability and clears the transient key on success', async () => {
    const dek = new Uint8Array(32).fill(0x7b)
    const requests = prepareRestoreBrowser(dek)
    renderBrowser()

    fireEvent.click(await screen.findByRole('button', { name: '스냅샷 목록 불러오기' }))
    await screen.findByText('스냅샷 5 · 객체 1개')
    fireEvent.change(screen.getByLabelText('Global Identity 복구 문구'), { target: { value: 'recovery phrase fixture' } })
    fireEvent.click(screen.getByRole('button', { name: '복호화 재생' }))
    await screen.findByText('확인된 키 Epoch: 7')

    const restoreButton = screen.getByRole('button', { name: '읽기 전용 복사본 복원' })
    expect(restoreButton).toBeDisabled()
    expect(requests.some(request => request.path === '/api/replica-restores')).toBe(false)
    fireEvent.click(screen.getByLabelText('이 장치에 평문 복사본을 저장하는 것을 확인합니다.'))
    fireEvent.click(restoreButton)

    expect(await screen.findAllByText('불변 읽기 전용 복사본을 복원했습니다.')).toHaveLength(2)
    const restoreRequest = requests.find(request => request.path === '/api/replica-restores')
    expect(restoreRequest?.init).toMatchObject({ method: 'POST', mode: 'same-origin', redirect: 'error' })
    expect(JSON.parse(String(restoreRequest?.init?.body))).toEqual({
      owner_subject_id: ownerSubjectID,
      grant_hash: restoreGrantHash,
      archive_id: archiveID,
      snapshot_id: `snap_${'c'.repeat(64)}`,
      key_epoch: '7',
      data_key: 'e3t7e3t7e3t7e3t7e3t7e3t7e3t7e3t7e3t7e3t7e3s',
      confirm_plaintext_restore: true,
    })
    expect(dek.every(byte => byte === 0)).toBe(true)
    expect(screen.getByRole('link', { name: '복원된 복사본 재생목록 열기' })).toHaveAttribute('href', '/api/restored-archives/rec_AAAAAAAAAAAAAAAAAAAAAA/play/index.m3u8')
  })

  it.each(['byte_extent', 'packet_batch'] as const)('restores %s without creating a player', async unitKind => {
    vi.mocked(createPeerPlaybackPlan).mockClear()
    vi.mocked(verifyPeerArchiveManifest).mockClear()
    const dek = new Uint8Array(32).fill(0x7b)
    const originalURL = '/api/restored-archives/rec_AAAAAAAAAAAAAAAAAAAAAA/original'
    const requests = prepareRestoreBrowser(dek, 200, false, 'https:', undefined, unitKind, originalURL)
    renderBrowser()
    fireEvent.click(await screen.findByRole('button', { name: '스냅샷 목록 불러오기' }))
    await screen.findByText('스냅샷 5 · 객체 1개')
    fireEvent.change(screen.getByLabelText('Global Identity 복구 문구'), { target: { value: 'recovery phrase fixture' } })
    fireEvent.click(screen.getByRole('button', { name: '복원 키 확인' }))
    await screen.findByText('확인된 키 Epoch: 7')
    expect(verifyPeerArchiveManifest).toHaveBeenCalled()
    expect(createPeerPlaybackPlan).not.toHaveBeenCalled()
    expect(document.querySelector('video')).toBeNull()
    const restore = screen.getByRole('button', { name: '읽기 전용 복사본 복원' })
    expect(restore).toBeDisabled()
    fireEvent.click(screen.getByLabelText('이 장치에 평문 복사본을 저장하는 것을 확인합니다.'))
    fireEvent.click(restore)
    await waitFor(() => expect(requests.some(request => request.path === '/api/replica-restores')).toBe(true))
    await waitFor(() => expect(dek.every(byte => byte === 0)).toBe(true))
    expect(await screen.findByRole('link', { name: '원본 데이터 다운로드' })).toHaveAttribute('href', originalURL)
  })

  it('requires local export permission for native restore and original download', async () => {
    prepareRestoreBrowser(new Uint8Array(32), 200, false, 'https:', undefined, 'byte_extent')
    renderBrowser(true, false)
    fireEvent.click(await screen.findByRole('button', { name: '스냅샷 목록 불러오기' }))
    await screen.findByText('스냅샷 5 · 객체 1개')
    expect(screen.getByRole('button', { name: 'Passkey로 복원 키 받기' })).toBeDisabled()
    expect(screen.queryByRole('button', { name: '읽기 전용 복사본 복원' })).toBeNull()
  })

  it('clears a native restore key immediately when export permission is removed', async () => {
    const dek = new Uint8Array(32).fill(0x45)
    const requests = prepareRestoreBrowser(dek, 200, false, 'https:', undefined, 'byte_extent')
    const client = new QueryClient({ defaultOptions: { queries: { retry: false }, mutations: { retry: false } } })
    client.setQueryData(['restoredArchives'], { pages: [{ restored_archives: [] }], pageParams: [''] })
    const view = render(<QueryClientProvider client={client}><RemoteArchiveBrowser canExport /></QueryClientProvider>)
    fireEvent.click(await screen.findByRole('button', { name: '스냅샷 목록 불러오기' }))
    await screen.findByText('스냅샷 5 · 객체 1개')
    fireEvent.change(screen.getByLabelText('Global Identity 복구 문구'), { target: { value: 'recovery phrase fixture' } })
    fireEvent.click(screen.getByRole('button', { name: '복원 키 확인' }))
    await screen.findByText('확인된 키 Epoch: 7')
    view.rerender(<QueryClientProvider client={client}><RemoteArchiveBrowser canExport={false} /></QueryClientProvider>)
    await waitFor(() => expect(dek.every(byte => byte === 0)).toBe(true))
    expect(screen.queryByRole('button', { name: '읽기 전용 복사본 복원' })).toBeNull()
    expect(requests.some(request => request.path === '/api/replica-restores')).toBe(false)
  })

  it('requires HTTPS to unlock a native restore', async () => {
    prepareRestoreBrowser(new Uint8Array(32), 200, false, 'http:', undefined, 'packet_batch')
    renderBrowser()
    fireEvent.click(await screen.findByRole('button', { name: '스냅샷 목록 불러오기' }))
    await screen.findByText('스냅샷 5 · 객체 1개')
    expect(screen.getByRole('button', { name: 'Passkey로 복원 키 받기' })).toBeDisabled()
  })

  it('unlocks a native restore with Passkey and clears the key on lock', async () => {
    const dek = new Uint8Array(32).fill(0x39)
    prepareRestoreBrowser(dek, 200, false, 'https:', undefined, 'packet_batch')
    vi.stubGlobal('navigator', { credentials: { get: vi.fn().mockResolvedValue({} as Credential) } })
    vi.spyOn(globalIdentityAPI, 'loginOptions').mockResolvedValue({ publicKey: { challenge: 'AQID' } })
    vi.spyOn(globalIdentityAPI, 'loginFinish').mockResolvedValue({ authenticated: true, identity_id: `gi_${'I'.repeat(22)}` })
    vi.spyOn(globalIdentityAPI, 'session').mockResolvedValue({
      authenticated: true, identity_id: `gi_${'I'.repeat(22)}`, global_csrf_token: 'test-global-csrf', playback_key_bound: true,
    })
    vi.spyOn(globalIdentityAPI, 'sessionKeyEpochs').mockImplementation(async node => ({
      node_id: node, archive_id: archiveID, snapshot_id: `snap_${'c'.repeat(64)}`, key_epochs: ['7'],
    }))
    vi.spyOn(globalIdentityAPI, 'sessionDEKEnvelope').mockResolvedValue({ envelope_version: 'ir.session-dek-envelope/1' } as never)
    vi.mocked(openSessionDEKEnvelope).mockResolvedValueOnce(dek)
    renderBrowser()
    fireEvent.click(await screen.findByRole('button', { name: '스냅샷 목록 불러오기' }))
    await screen.findByText('스냅샷 5 · 객체 1개')
    fireEvent.click(screen.getByRole('button', { name: 'Passkey로 복원 키 받기' }))
    await screen.findByText('확인된 키 Epoch: 7')
    expect(document.querySelector('video')).toBeNull()
    fireEvent.click(screen.getByRole('button', { name: '키 지우기' }))
    expect(dek.every(byte => byte === 0)).toBe(true)
  })

  it.each([
    ['https://evil.example/original', true],
    ['/api/restored-archives/rec_BBBBBBBBBBBBBBBBBBBBBB/original', true],
    ['/api/restored-archives/rec_AAAAAAAAAAAAAAAAAAAAAA/original', false],
  ])('does not expose untrusted or unauthorized original URL %s', async (originalURL, canExport) => {
    vi.stubGlobal('fetch', vi.fn(async (input: RequestInfo | URL) => {
      if (String(input) === '/api/restored-archives') return Response.json({ restored_archives: [{
        recording_id: 'rec_AAAAAAAAAAAAAAAAAAAAAA', archive_id: archiveID, snapshot_id: scopedID,
        read_only: true, original_url: originalURL,
      }] })
      return Response.json({ ...capabilities(), sessions: [], capabilities: [] })
    }))
    renderBrowser(false, canExport)
    await screen.findByText('불변 읽기 전용 복사본')
    expect(screen.queryByRole('link', { name: '원본 데이터 다운로드' })).toBeNull()
  })

  it.each(['revoked', 'replaced', 'different node', 'disconnected', 'expired'])('does not send a DEK when the restore preflight is %s', async change => {
    const dek = new Uint8Array(32).fill(9)
    const requests = prepareRestoreBrowser(dek)
    renderBrowser()
    fireEvent.click(await screen.findByRole('button', { name: '스냅샷 목록 불러오기' }))
    await screen.findByText('스냅샷 5 · 객체 1개')
    fireEvent.change(screen.getByLabelText('Global Identity 복구 문구'), { target: { value: 'recovery phrase fixture' } })
    fireEvent.click(screen.getByRole('button', { name: '복호화 재생' }))
    await screen.findByText('확인된 키 Epoch: 7')
    fireEvent.click(screen.getByLabelText('이 장치에 평문 복사본을 저장하는 것을 확인합니다.'))
    const next = capabilitiesWithRestore()
    if (change === 'revoked') next.restore_capabilities = []
    if (change === 'replaced') next.restore_capabilities[0].grant_hash = grantHash
    if (change === 'different node') next.local_node_id = nodeB
    if (change === 'disconnected') next.sessions = []
    if (change === 'expired') next.restore_capabilities[0].expires_at = new Date(0).toISOString()
    vi.spyOn(peerArchivesAPI, 'capabilities').mockResolvedValue(next)
    fireEvent.click(screen.getByRole('button', { name: '읽기 전용 복사본 복원' }))
    await waitFor(() => expect(dek.every(byte => byte === 0)).toBe(true))
    expect(requests.some(item => item.path === '/api/replica-restores')).toBe(false)
  })

  it.each(['denied', 'mismatched', 'revoked while waiting', 'replaced before click', 'revoke', 'view loss', 'receiver change', 'peer loss', 'supplier revoked', 'supplier expired', 'supplier expiry missing'])('binds consent to the exact keyless preflight: %s', async change => {
    const dek = new Uint8Array(32).fill(9)
    const requests = prepareRestoreBrowser(dek)
    const client = renderBrowser()
    fireEvent.click(await screen.findByRole('button', { name: '스냅샷 목록 불러오기' }))
    await screen.findByText('스냅샷 5 · 객체 1개')
    fireEvent.change(screen.getByLabelText('Global Identity 복구 문구'), { target: { value: 'recovery phrase fixture' } })
    fireEvent.click(screen.getByRole('button', { name: '복호화 재생' }))
    await screen.findByText('확인된 키 Epoch: 7')
    const checkbox = screen.getByLabelText('이 장치에 평문 복사본을 저장하는 것을 확인합니다.')
    fireEvent.click(checkbox)
    const button = screen.getByRole('button', { name: '읽기 전용 복사본 복원' })
    const key = ['peerArchives', 'capabilities']
    if (change === 'replaced before click') {
      const next = capabilitiesWithRestore()
      next.restore_capabilities[0].grant_hash = grantHash
      client.setQueryData(key, next)
      await waitFor(() => expect(checkbox).not.toBeChecked())
      expect(button).toBeDisabled()
      return
    }
    const result = { local_node_id: capabilities().local_node_id, snapshot_id: `snap_${'c'.repeat(64)}`, key_epoch: '7' }
    let finish!: (value: typeof result) => void
    const check = vi.spyOn(replicaRestoresAPI, 'preflight')
    if (change === 'denied') check.mockRejectedValue(new Error('authority unavailable'))
    if (change === 'mismatched') check.mockResolvedValue({ ...result, key_epoch: '8' })
    if (change === 'revoked while waiting') check.mockReturnValue(new Promise(resolve => { finish = resolve }))
    // React Query has already observed a newer denial, but React has not
    // committed the render that aborts the pending preflight yet.
    if (['revoke', 'view loss', 'receiver change', 'peer loss', 'supplier revoked', 'supplier expired', 'supplier expiry missing'].includes(change)) {
      check.mockImplementationOnce(async () => {
        const next = capabilitiesWithRestore()
        if (change === 'revoke') next.restore_capabilities = []
        if (change === 'view loss') next.capabilities = []
        if (change === 'receiver change') next.local_node_id = nodeB
        if (change === 'peer loss') next.sessions = []
        if (change === 'supplier expired') next.capabilities[0]!.supplier_valid_until[nodeA] = new Date(0).toISOString()
        if (change === 'supplier expiry missing') next.capabilities[0]!.supplier_valid_until = {}
        if (change === 'supplier revoked') next.capabilities = next.capabilities.map(item => ({ ...item, supplier_node_ids: [] }))
        client.setQueryData(key, next)
        return result
      })
    }
    fireEvent.click(button)
    await waitFor(() => expect(check).toHaveBeenCalledTimes(1))
    if (change === 'revoked while waiting') {
      client.setQueryData(key, capabilities())
      await waitFor(() => expect(check.mock.calls[0][1].aborted).toBe(true))
      await act(async () => { finish(result) })
    }
    await waitFor(() => expect(dek.every(byte => byte === 0)).toBe(true))
    expect(requests.some(item => item.path === '/api/replica-restores')).toBe(false)
  })

  it.each(['pagehide', 'unmount', 'disconnect'])('abandons the restore request on %s and ignores a late successful response', async event => {
    const dek = new Uint8Array(32).fill(0x7b)
    let release!: () => void
    const gate = new Promise<void>(resolve => { release = resolve })
    const requests = prepareRestoreBrowser(dek, 200, true, 'https:', gate)
    const client = renderBrowser()
    fireEvent.click(await screen.findByRole('button', { name: '스냅샷 목록 불러오기' }))
    await screen.findByText('스냅샷 5 · 객체 1개')
    fireEvent.change(screen.getByLabelText('Global Identity 복구 문구'), { target: { value: 'recovery phrase fixture' } })
    fireEvent.click(screen.getByRole('button', { name: '복호화 재생' }))
    await screen.findByText('확인된 키 Epoch: 7')
    fireEvent.click(screen.getByLabelText('이 장치에 평문 복사본을 저장하는 것을 확인합니다.'))
    fireEvent.click(screen.getByRole('button', { name: '읽기 전용 복사본 복원' }))
    await waitFor(() => expect(requests.some(item => item.path === '/api/replica-restores')).toBe(true))
    const request = requests.find(item => item.path === '/api/replica-restores')
    if (event === 'unmount') cleanup()
    else if (event === 'disconnect') {
      document.querySelector('video')!.currentTime = 1.5
      client.setQueryData(['peerArchives', 'capabilities'], { ...capabilitiesWithRestore(), sessions: [] })
      await waitFor(() => expect(request?.init?.signal?.aborted).toBe(true))
    } else fireEvent(window, new Event('pagehide'))
    await act(async () => { release(); await gate })
    expect(dek.every(byte => byte === 0)).toBe(true)
    expect(screen.queryAllByText('불변 읽기 전용 복사본을 복원했습니다.')).toHaveLength(0)
    expect(request?.init?.signal?.aborted).toBe(true)
    if (event === 'disconnect') {
      client.setQueryData(['peerArchives', 'capabilities'], capabilitiesWithRestore())
      expect(await screen.findByRole('status')).toHaveTextContent('Recorder 연결이 복구됐습니다.')
      vi.mocked(openArchiveDEK).mockResolvedValueOnce(new Uint8Array(32).fill(8))
      fireEvent.change(screen.getByLabelText('Global Identity 복구 문구'), { target: { value: 'recovery phrase fixture' } })
      fireEvent.click(screen.getByRole('button', { name: '복호화 재생' }))
      await screen.findByText('확인된 키 Epoch: 7')
      expect(players.at(-1)?.startPosition).toBe(1.5)
      expect(screen.getByLabelText('이 장치에 평문 복사본을 저장하는 것을 확인합니다.')).not.toBeChecked()
      expect(requests.filter(item => item.path === '/api/replica-restores')).toHaveLength(1)
    }
  })

  it('clears the transient key and reports a safe error when restore fails', async () => {
    const dek = new Uint8Array(32).fill(0x42)
    const requests = prepareRestoreBrowser(dek, 503)
    renderBrowser()

    fireEvent.click(await screen.findByRole('button', { name: '스냅샷 목록 불러오기' }))
    await screen.findByText('스냅샷 5 · 객체 1개')
    fireEvent.change(screen.getByLabelText('Global Identity 복구 문구'), { target: { value: 'recovery phrase fixture' } })
    fireEvent.click(screen.getByRole('button', { name: '복호화 재생' }))
    await screen.findByText('확인된 키 Epoch: 7')
    fireEvent.click(screen.getByLabelText('이 장치에 평문 복사본을 저장하는 것을 확인합니다.'))
    fireEvent.click(screen.getByRole('button', { name: '읽기 전용 복사본 복원' }))

    expect(await screen.findByRole('alert')).toHaveTextContent('복원본 저장소')
    expect(requests.some(request => request.path === '/api/replica-restores')).toBe(true)
    expect(dek.every(byte => byte === 0)).toBe(true)
    expect(screen.queryByRole('link', { name: '복원된 복사본 재생목록 열기' })).not.toBeInTheDocument()
  })

  it('treats a byte-exact restore without a safe playback projection as success', async () => {
    const dek = new Uint8Array(32).fill(0x62)
    prepareRestoreBrowser(dek, 200, false)
    renderBrowser()

    fireEvent.click(await screen.findByRole('button', { name: '스냅샷 목록 불러오기' }))
    await screen.findByText('스냅샷 5 · 객체 1개')
    fireEvent.change(screen.getByLabelText('Global Identity 복구 문구'), { target: { value: 'recovery phrase fixture' } })
    fireEvent.click(screen.getByRole('button', { name: '복호화 재생' }))
    await screen.findByText('확인된 키 Epoch: 7')
    fireEvent.click(screen.getByLabelText('이 장치에 평문 복사본을 저장하는 것을 확인합니다.'))
    fireEvent.click(screen.getByRole('button', { name: '읽기 전용 복사본 복원' }))

    expect(await screen.findByText('이 스냅샷은 원본 바이트로 복원됐지만 안전한 재생목록을 재구성할 수 없습니다.')).toBeInTheDocument()
    expect(screen.getByText(/rec_AAAAAAAAAAAAAAAAAAAAAA/u)).toBeInTheDocument()
    expect(screen.queryByRole('link', { name: '복원된 복사본 재생목록 열기' })).not.toBeInTheDocument()
    expect(dek.every(byte => byte === 0)).toBe(true)
  })

  it('clears playback secrets when the page is hidden and refreshes authorization when visible', async () => {
    const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
      const path = String(input)
      if (path === '/api/peer-archives/capabilities') return new Response(JSON.stringify(capabilities()), { status: 200, headers: { 'Content-Type': 'application/json' } })
      if (path.includes('/head?')) return new Response(JSON.stringify(head(path.includes(`/${nodeB}/`) ? nodeB : nodeA)), { status: 200, headers: { 'Content-Type': 'application/json' } })
      if (path.includes('/key-epochs?')) return new Response(JSON.stringify({ node_id: nodeA, archive_id: archiveID, snapshot_id: `snap_${'c'.repeat(64)}`, key_epochs: ['7'] }), { status: 200, headers: { 'Content-Type': 'application/json' } })
      if (path.includes('/manifest?')) return new Response(JSON.stringify({ replica_manifest_version: 'ir.replica-manifest/1', archive_id: archiveID, snapshot_id: `snap_${'c'.repeat(64)}`, key_epoch: '7', objects: [] }), { status: 200, headers: { 'Content-Type': 'application/json' } })
      if (path.includes('/key-envelope?')) return new Response(JSON.stringify({ envelope_version: 'ir.key-envelope/1' }), { status: 200, headers: { 'Content-Type': 'application/json' } })
      return new Response('{}', { status: 404, headers: { 'Content-Type': 'application/json' } })
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('crypto', { subtle: {} })
    Object.defineProperty(window, 'isSecureContext', { configurable: true, value: true })
    Object.defineProperty(document, 'visibilityState', { configurable: true, value: 'visible' })
    const NativeURL = URL
    const revokeObjectURL = vi.fn()
    vi.stubGlobal('URL', Object.assign(class extends NativeURL {}, { createObjectURL: vi.fn(() => 'blob:hidden-playback'), revokeObjectURL }))
    vi.spyOn(HTMLMediaElement.prototype, 'pause').mockImplementation(() => {})
    vi.spyOn(HTMLMediaElement.prototype, 'load').mockImplementation(() => {})
    const dek = new Uint8Array(32).fill(0x7b)
    vi.mocked(openArchiveDEK).mockResolvedValue(dek)
    renderBrowser()

    fireEvent.click(await screen.findByRole('button', { name: '스냅샷 목록 불러오기' }))
    await screen.findByText('스냅샷 5 · 객체 1개')
    fireEvent.change(screen.getByLabelText('Global Identity 복구 문구'), { target: { value: 'recovery phrase fixture' } })
    fireEvent.click(screen.getByRole('button', { name: '복호화 재생' }))
    await screen.findByText('확인된 키 Epoch: 7')

    Object.defineProperty(document, 'visibilityState', { configurable: true, value: 'hidden' })
    fireEvent(document, new Event('visibilitychange'))
    await waitFor(() => {
      expect(dek.every(byte => byte === 0)).toBe(true)
      expect(revokeObjectURL).toHaveBeenCalledWith('blob:hidden-playback')
      expect(screen.getByLabelText('Global Identity 복구 문구')).toHaveValue('')
      expect(screen.getByRole('alert')).toHaveTextContent('페이지가 숨겨져 임시 복호화 키와 입력한 복구 자료를 지웠습니다.')
    })

    const capabilityReads = fetchMock.mock.calls.filter(([path]) => String(path) === '/api/peer-archives/capabilities').length
    Object.defineProperty(document, 'visibilityState', { configurable: true, value: 'visible' })
    fireEvent(document, new Event('visibilitychange'))
    await waitFor(() => expect(fetchMock.mock.calls.filter(([path]) => String(path) === '/api/peer-archives/capabilities').length).toBeGreaterThan(capabilityReads))

    fireEvent.change(screen.getByLabelText('Global Identity 복구 문구'), { target: { value: 'another recovery phrase' } })
    Object.defineProperty(document, 'visibilityState', { configurable: true, value: 'hidden' })
    fireEvent(document, new Event('visibilitychange'))
    expect(screen.getByLabelText('Global Identity 복구 문구')).toHaveValue('')
  })
})
