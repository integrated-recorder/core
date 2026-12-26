import { QueryClient } from '@tanstack/react-query'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { api, invalidateCSRFToken } from './client'
import { endAccountSession, monitorAccountChanges, replaceAccountSession } from './account-session'
import { qk } from './queries'

const session = (id: string) => ({ auth_enabled: true, authenticated: true, needs_bootstrap: false, csrf_token: id })

describe('local account transitions', () => {
  afterEach(() => { invalidateCSRFToken(); vi.unstubAllGlobals(); vi.restoreAllMocks() })

  it('signals a local account change without sharing any data and discards private queries on a peer signal', () => {
    const postMessage = vi.fn()
    const close = vi.fn()
    let peerMessage!: (event: { data: string }) => void
    vi.stubGlobal('BroadcastChannel', class {
      set onmessage(handler: typeof peerMessage) { peerMessage = handler }
      postMessage = postMessage
      close = close
    })
    const client = new QueryClient()
    const reset = vi.fn()
    const stop = monitorAccountChanges(client, reset)
    replaceAccountSession(client, session('local'))
    expect(postMessage.mock.calls).toEqual([['changed']])
    client.setQueryData(qk.dashboard, { private: true })
    peerMessage({ data: 'unrelated' })
    expect(reset).not.toHaveBeenCalled()
    peerMessage({ data: 'changed' })
    expect(reset).toHaveBeenCalledOnce()
    expect(client.getQueryCache().getAll()).toHaveLength(0)
    expect(postMessage).toHaveBeenCalledOnce()
    stop()
    expect(close).toHaveBeenCalledOnce()
  })

  it.each(['session', 'user', 'permission'])('detects a changed %s when refocusing without a messaging channel', async reason => {
    vi.stubGlobal('BroadcastChannel', undefined)
    const client = new QueryClient()
    const reset = vi.fn()
    const stop = monitorAccountChanges(client, reset)
    const refresh = (id: string) => client.fetchQuery({ queryKey: qk.session, queryFn: async () => session(id) })
    const reload = (user_id: string, permissions: string[]) => client.fetchQuery({
      queryKey: qk.accountAuthorization, queryFn: async () => ({ user_id, permissions }),
    })
    await refresh('same')
    await reload('a', ['recording.read', 'watch.read'])
    await refresh('same')
    await reload('a', ['watch.read', 'recording.read'])
    expect(reset).not.toHaveBeenCalled()
    client.setQueryData(qk.dashboard, { private: true })
    if (reason === 'session') await refresh('different')
    else if (reason === 'user') await reload('b', ['watch.read', 'recording.read'])
    else await reload('a', ['watch.read'])
    expect(reset).toHaveBeenCalledOnce()
    expect(client.getQueryData(qk.dashboard)).toBeUndefined()
    stop()
    client.clear()
  })

  it('removes user-specific state and cancels old results without removing root observers', async () => {
    const client = new QueryClient()
    replaceAccountSession(client, session('first'))
    const observerQuery = client.getQueryCache().find({ queryKey: qk.session })
    client.setQueryData(qk.installation, { state: 'ready' })
    for (const key of [qk.dashboard, qk.account, qk.accountAuthorization, qk.userPreferences, qk.globalIdentitySession, ['global-search', 'one']]) {
      client.setQueryData(key, { private: true })
    }
    let finish!: () => void
    const inflight = client.fetchQuery({ queryKey: qk.users, queryFn: () => new Promise<void>(resolve => { finish = resolve }) }).catch(() => undefined)
    await endAccountSession(client, async () => {
      expect(client.getQueryData(qk.session)).toEqual({ auth_enabled: true, authenticated: false, needs_bootstrap: false })
    })
    expect(client.getQueryCache().getAll()).toHaveLength(2)
    replaceAccountSession(client, session('second'))
    finish()
    await inflight
    expect(client.getQueryCache().find({ queryKey: qk.session })).toBe(observerQuery)
    expect(client.getQueryData(qk.installation)).toEqual({ state: 'ready' })
    expect(client.getQueryData(qk.session)).toEqual(session('second'))
    expect(client.getQueryData(qk.users)).toBeUndefined()
    client.clear()
  })

  it('ignores a stale authentication failure and token refresh after a new login', async () => {
    const client = new QueryClient()
    const dispatch = vi.spyOn(window, 'dispatchEvent')
    const fetchMock = vi.fn<typeof fetch>()
    vi.stubGlobal('fetch', fetchMock)
    replaceAccountSession(client, session('first'))
    fetchMock.mockResolvedValueOnce(Response.json({ error: 'expired' }, { status: 401 }))
      .mockResolvedValueOnce(Response.json(session('first')))
      .mockResolvedValueOnce(Response.json({ ok: true }))
    const old = api('/api/user')
    const refresh = api('/api/auth/session')
    replaceAccountSession(client, session('second'))
    await expect(old).rejects.toMatchObject({ status: 401 })
    await refresh
    await api('/api/test', { method: 'POST' })
    expect(dispatch.mock.calls.some(([e]) => e.type === 'ir:unauthorized')).toBe(false)
    expect(new Headers(fetchMock.mock.calls[2]?.[1]?.headers).get('X-CSRF-Token')).toBe('second')
    client.clear()
  })
})
