import { QueryClient } from '@tanstack/react-query'
import { qk } from '@/api/queries'

// Isolated component tests don't mount the router that populates setup state.
export function readyQueryClient() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false }, mutations: { retry: false } } })
  client.setQueryData(qk.installation, { state: 'ready' })
  return client
}
