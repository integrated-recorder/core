import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { createMemoryHistory, createRootRoute, createRoute, createRouter, RouterProvider } from '@tanstack/react-router'
import { fireEvent, render, screen } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { pluginsAPI } from '@/api'
import { qk } from '@/api/queries'
import { ToastProvider } from '@/components/ui/toast'
import { PluginsPage } from './adapters'

const plugin = { id: 'nfs', type: 'storage' as const, name: 'NFSv3', available_version: '0.1.0', installed: false, update_available: false }
const available = { state: 'ready' as const, plugins: [plugin] }
const installed = { ...available, plugins: [{ ...plugin, installed: true, installed_version: '0.1.0' }] }

async function renderPlugins(permissions: string[], confirmed = true) {
  let requested = false
  vi.stubGlobal('fetch', vi.fn(async (input: RequestInfo | URL) => new Response(JSON.stringify(String(input) === '/api/user/authorization'
    ? { user_id: 'owner', login: 'owner', roles: ['owner'], permissions }
    : requested && confirmed ? installed : available), { status: 200, headers: { 'content-type': 'application/json' } })))
  vi.spyOn(window, 'scrollTo').mockImplementation(() => undefined)
  const install = vi.spyOn(pluginsAPI, 'install').mockImplementation(async () => { requested = true; return confirmed ? installed : available })
  const client = new QueryClient({ defaultOptions: { queries: { retry: false }, mutations: { retry: false } } })
  client.setQueryData(qk.accountAuthorization, { user_id: 'owner', login: 'owner', roles: ['owner'], permissions })
  const root = createRootRoute()
  const page = createRoute({ getParentRoute: () => root, path: '/', component: PluginsPage })
  const locations = createRoute({ getParentRoute: () => root, path: '/storage/locations', component: () => null })
  const router = createRouter({ routeTree: root.addChildren([page, locations]), history: createMemoryHistory({ initialEntries: ['/'] }), scrollRestoration: false })
  await router.load()
  render(<QueryClientProvider client={client}><ToastProvider><RouterProvider router={router} /></ToastProvider></QueryClientProvider>)
  return install
}

afterEach(() => { vi.restoreAllMocks(); vi.unstubAllGlobals() })

describe('storage plugin configuration shortcut', () => {
  it('offers the provider configuration only after the installation is confirmed', async () => {
    const install = await renderPlugins(['plugin.manage', 'storage.manage'])
    expect(await screen.findByText('NFSv3')).toBeInTheDocument()
    expect(screen.queryByRole('link', { name: /저장소 설정 보기/ })).not.toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: '설치' }))
    expect(await screen.findByRole('link', { name: /저장소 설정 보기/ })).toHaveAttribute('href', '/storage/locations?provider=nfs')
    expect(install).toHaveBeenCalledWith('nfs')
  })

  it('does not offer configuration if installation was not confirmed', async () => {
    const install = await renderPlugins(['plugin.manage', 'storage.manage'], false)
    fireEvent.click(await screen.findByRole('button', { name: '설치' }))
    await screen.findByText('플러그인 설치 실패')
    expect(install).toHaveBeenCalled()
    expect(screen.queryByRole('link', { name: /저장소 설정 보기/ })).not.toBeInTheDocument()
  })

  it('does not offer configuration without storage management permission', async () => {
    await renderPlugins(['plugin.manage'])
    fireEvent.click(await screen.findByRole('button', { name: '설치' }))
    await screen.findByText('NFSv3')
    expect(screen.queryByRole('link', { name: /저장소 설정 보기/ })).not.toBeInTheDocument()
  })
})
