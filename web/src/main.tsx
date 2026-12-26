import React from 'react'
import ReactDOM from 'react-dom/client'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { RouterProvider } from '@tanstack/react-router'
import { router } from './routes'
import { endAccountSession, monitorAccountChanges } from '@/api/account-session'
import { retryQuery } from '@/api/client'
import { ToastProvider } from '@/components/ui/toast'
import { I18nProvider } from '@/i18n/provider'
import './index.css'

const queryClient = new QueryClient({ defaultOptions: { queries: { staleTime: 15_000, retry: retryQuery, refetchOnWindowFocus: true }, mutations: { retry: false } } })
router.update({ context: { queryClient } })
window.addEventListener('ir:unauthorized', () => {
  void endAccountSession(queryClient, () => router.navigate({ to: '/login', search: {} }))
})

const app = ReactDOM.createRoot(document.getElementById('root')!)
const stopMonitoring = monitorAccountChanges(queryClient, () => {
  // Drop component-local drafts and return through the normal route guard.
  app.unmount()
  window.location.replace('/')
})
window.addEventListener('pagehide', event => { if (!event.persisted) stopMonitoring() })

app.render(
  <React.StrictMode><QueryClientProvider client={queryClient}><I18nProvider><ToastProvider><RouterProvider router={router} /></ToastProvider></I18nProvider></QueryClientProvider></React.StrictMode>,
)
