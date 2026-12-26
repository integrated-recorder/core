import { hashKey, type QueryClient } from '@tanstack/react-query'
import type { AccountAuthorization, ApiSession } from '@/types/api'
import { invalidateCSRFToken, setCSRFToken } from './client'
import { qk } from './queries'

// Most query keys describe resources, not users. A different local account
// must start without the previous user's data, including queries still fresh
// enough for the router to return synchronously. Keep the two root observers.
const rootQueries = new Set([hashKey(qk.session), hashKey(qk.installation)])

// A session cookie is shared across tabs. The only cross-tab message is a
// reset signal. Never share credentials, account IDs or cached API results.
export function monitorAccountChanges(client: QueryClient, reset: () => void) {
  let channel: BroadcastChannel | undefined
  try {
    channel = new BroadcastChannel('ir-account')
  } catch {
    // A refreshed session/authorization query still detects a change on focus.
  }
  const sessionKey = hashKey(qk.session)
  const accessKey = hashKey(qk.accountAuthorization)
  let previous = client.getQueryData<ApiSession>(qk.session)
  let access = client.getQueryData<AccountAuthorization>(qk.accountAuthorization)
  let resetting = false
  const discard = () => {
    if (resetting) return
    resetting = true
    invalidateCSRFToken()
    client.clear()
    reset()
  }
  if (channel) channel.onmessage = event => { if (event.data === 'changed') discard() }
  const unsubscribe = client.getQueryCache().subscribe(event => {
    if (resetting || event.type !== 'updated' || event.action.type !== 'success') return
    if (event.query.queryHash === sessionKey) {
      const next = event.query.state.data as ApiSession
      if (event.action.manual) {
        // Only local sign-in, setup and sign-out write this query explicitly.
        access = undefined
        channel?.postMessage('changed')
      } else if (previous?.auth_enabled && (previous.authenticated !== next.authenticated ||
          (previous.authenticated && previous.csrf_token !== next.csrf_token))) {
        discard()
      }
      previous = next
    } else if (event.query.queryHash === accessKey) {
      const next = event.query.state.data as AccountAuthorization
      if (access && (access.user_id !== next.user_id || access.permissions.some(p => !next.permissions.includes(p)))) discard()
      access = next
    }
  })
  return () => { unsubscribe(); channel?.close() }
}

function clearAccountData(client: QueryClient) {
  client.removeQueries({ predicate: query => !rootQueries.has(query.queryHash) })
  client.getMutationCache().clear()
}

export function replaceAccountSession(client: QueryClient, session: ApiSession) {
  void client.cancelQueries({ queryKey: qk.session, exact: true })
  clearAccountData(client)
  setCSRFToken(session.csrf_token)
  client.setQueryData(qk.session, session)
}

export async function endAccountSession(client: QueryClient, leave: () => Promise<void>) {
  setCSRFToken(undefined)
  void client.cancelQueries()
  client.setQueryData<ApiSession>(qk.session, { auth_enabled: true, authenticated: false, needs_bootstrap: false })
  // Don't make mounted controls re-request private data after signing out.
  try {
    await leave()
  } finally {
    if (!client.getQueryData<ApiSession>(qk.session)?.authenticated) clearAccountData(client)
  }
}
