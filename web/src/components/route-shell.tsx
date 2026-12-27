import { Suspense } from 'react'
import { DraftContext, useDraftStore } from '@/lib/source-draft'
import { Navigate, Outlet, useRouterState } from '@tanstack/react-router'
import { useQuery } from '@tanstack/react-query'
import { accountAuthorizationQuery, sessionQuery } from '@/api/queries'
import { AppShell } from '@/components/layout/app-shell'
import { Button } from '@/components/ui/button'
import { useI18n } from '@/i18n/provider'

function RecorderShell() {
  const { data: session } = useQuery(sessionQuery)
  const { data: account } = useQuery({ ...accountAuthorizationQuery, enabled: Boolean(session?.authenticated && session.auth_enabled) })
  if (session?.auth_enabled && !session.authenticated) return <Navigate to="/login" />
  const scope = account ? JSON.stringify([account.user_id, [...account.permissions].sort(), [...account.roles].sort()]) : ''
  return <PrivateShell key={scope} />
}

function PrivateShell() {
  const store = useDraftStore()
  return <DraftContext.Provider value={store}><AppShell /></DraftContext.Provider>
}

export function RootComponent() {
  // The address changes before the previous outlet has been replaced. Switch
  // shells with the matched page so we never remount a private page at /login.
  const pathname = useRouterState({ select: state => state.matches.at(-1)?.routeId })
  const { t } = useI18n()
  return <Suspense fallback={<div className="grid min-h-screen place-items-center bg-background p-6 text-sm text-muted-foreground" role="status">{t('common.loading')}</div>}>{pathname === '/login' || pathname === '/setup' ? <Outlet /> : <RecorderShell />}</Suspense>
}

export function RootError({ reset }: { reset: () => void }) {
  const { t } = useI18n()
  return <main className="grid min-h-screen place-items-center bg-background p-5"><section className="w-full max-w-lg rounded-xl border border-border bg-card p-6 text-center" role="alert"><h1 className="text-lg font-semibold">{t('common.loadFailed')}</h1><p className="mt-2 text-sm text-muted-foreground">{t('common.checkConnection')}</p><Button className="mt-5" onClick={reset}>{t('common.retry')}</Button></section></main>
}
