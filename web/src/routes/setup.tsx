import { useEffect, useRef, useState, type FormEvent } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { useNavigate } from '@tanstack/react-router'
import { AlertTriangle, ArrowRight, LoaderCircle, RefreshCw } from 'lucide-react'
import { adaptersAPI, authAPI, setupAPI } from '@/api'
import { installationQuery, qk, sessionQuery } from '@/api/queries'
import { replaceAccountSession } from '@/api/account-session'
import { AdapterMark } from '@/components/adapter/adapter-mark'
import { AppBrand } from '@/components/layout/app-brand'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '@/components/ui/card'
import { Input } from '@/components/ui/input'
import { Label } from '@/components/ui/label'
import { useI18n } from '@/i18n/provider'
import type { TranslationKey } from '@/i18n/catalog'
import { formatBytes } from '@/lib/utils'
import { passwordLengthStatus } from '@/lib/credentials'
import type { Adapter, SetupStorageTest } from '@/types/api'

type SetupStep = 'administrator' | 'storage'
type VisibleSetupStep = SetupStep | 'resume' | 'recovery'

const adapterStateKeys: Record<string, TranslationKey> = {
  running: 'setup.adapterState.ready', ready: 'setup.adapterState.ready', configuration_required: 'setup.adapterState.configurationRequired',
  disabled: 'setup.adapterState.disabled', unavailable: 'setup.adapterState.unavailable', failed: 'setup.adapterState.failed',
  rejected: 'setup.adapterState.rejected', restarting: 'setup.adapterState.restarting', starting: 'setup.adapterState.starting',
  stopped: 'setup.adapterState.stopped', unknown: 'setup.adapterState.unknown',
}

function isAuthenticatedSession(session: { auth_enabled: boolean; authenticated: boolean } | undefined, authDisabled: boolean) {
  return authDisabled || session?.authenticated === true
}

function setupPasswordError(password: string, confirmation: string): TranslationKey | undefined {
  const length = passwordLengthStatus(password)
  if (length === 'too_short') return 'setup.error.passwordTooShort'
  if (length === 'too_long') return 'setup.error.passwordTooLong'
  if (password !== confirmation) return 'setup.error.passwordMismatch'
  return undefined
}

export function SetupPage() {
  const { t } = useI18n()
  const client = useQueryClient()
  const navigate = useNavigate()
  const installation = useQuery(installationQuery)
  // This request initializes the existing CSRF mechanism before credential submission.
  const session = useQuery(sessionQuery)
  const status = installation.data
  const authDisabled = status?.auth_disabled ?? false
  const authenticated = isAuthenticatedSession(session.data, authDisabled)
  const [step, setStep] = useState<SetupStep>('administrator')
  const administratorForm = useRef<HTMLFormElement>(null)
  const resumeForm = useRef<HTMLFormElement>(null)
  const [formError, setFormError] = useState<TranslationKey | undefined>()
  const [isBootstrapping, setIsBootstrapping] = useState(false)
  const [isLoggingIn, setIsLoggingIn] = useState(false)
  const [beginError, setBeginError] = useState<TranslationKey | undefined>()

  const begin = useMutation({
    mutationFn: setupAPI.begin,
    onSuccess: result => { client.setQueryData(qk.installation, result); setBeginError(undefined); setStep('storage') },
    onError: () => setBeginError('setup.error.beginFailed'),
  })
  const { mutate: startSetup, isIdle: canBegin } = begin
  const adaptersQuery = useQuery({ queryKey: qk.adapters, queryFn: adaptersAPI.list, enabled: authenticated && status?.state === 'setup_in_progress' })
  const storageTest = useQuery({
    queryKey: ['setup', 'storage-test'], queryFn: setupAPI.storageTest,
    enabled: authenticated && status?.state === 'setup_in_progress',
    retry: false, staleTime: Infinity, refetchOnWindowFocus: false,
  })
  const storageResult = storageTest.data
  const storageSafe = storageResult?.status !== 'error' && storageResult?.write_test === 'passed' && storageResult?.durability_test === 'passed'
  const completion = useMutation({
    mutationFn: setupAPI.complete,
    onSuccess: result => {
      client.setQueryData(qk.installation, result)
      void navigate({ to: '/' })
    },
  })

  const resumeLogin = Boolean(status?.administrator_configured && !authenticated && !status.auth_disabled)
  const incompleteButAdminExists = status?.state === 'uninitialized' && status.administrator_configured
  const visibleStep: VisibleSetupStep = status?.state === 'recovery_required'
    ? 'recovery'
    : resumeLogin || (incompleteButAdminExists && authenticated) || (authDisabled && begin.isError)
      ? 'resume'
      : status?.state === 'setup_in_progress' ? 'storage' : step

  useEffect(() => {
    if (status?.state === 'ready') void navigate({ to: '/' })
  }, [navigate, status?.state])

  useEffect(() => {
    // Auth-disabled installations still need the explicit begin transition.
    if (status?.state === 'uninitialized' && authDisabled && canBegin) startSetup()
  }, [status?.state, authDisabled, canBegin, startSetup])

  const submitAdministrator = async (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault()
    setFormError(undefined)
    const data = new FormData(event.currentTarget)
    const login = String(data.get('username') ?? '').trim()
    const password = String(data.get('password') ?? '')
    const confirmation = String(data.get('password_confirmation') ?? '')
    if (!login) return setFormError('login.usernameRequired')
    const passwordError = setupPasswordError(password, confirmation)
    if (passwordError) return setFormError(passwordError)
    if (isBootstrapping) return
    setIsBootstrapping(true)
    try {
      const result = await authAPI.bootstrap(login, password)
      replaceAccountSession(client, result)
      setFormError(undefined)
      try {
        const next = await setupAPI.begin()
        client.setQueryData(qk.installation, next)
        setBeginError(undefined)
        setStep('storage')
      } catch {
        setBeginError('setup.error.beginFailed')
        await client.invalidateQueries({ queryKey: qk.installation })
      }
    } catch {
      setFormError('setup.error.bootstrapFailed')
    } finally {
      setIsBootstrapping(false)
    }
  }

  const submitResumeLogin = async (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault()
    setFormError(undefined)
    const data = new FormData(event.currentTarget)
    const login = String(data.get('username') ?? '').trim()
    const password = String(data.get('password') ?? '')
    if (!login) return setFormError('login.usernameRequired')
    if (!password) return setFormError('setup.error.passwordRequired')
    if (isLoggingIn) return
    setIsLoggingIn(true)
    try {
      const result = await authAPI.login(login, password)
      replaceAccountSession(client, result)
      setFormError(undefined)
    } catch {
      setFormError('setup.error.loginFailed')
    } finally {
      setIsLoggingIn(false)
    }
  }

  if (installation.error || session.error) {
    return <SetupFrame><SetupError title={t('setup.error.unavailableTitle')} message={t('setup.error.unavailableMessage')} onRetry={() => { void installation.refetch(); void session.refetch() }} /></SetupFrame>
  }
  if (installation.isLoading || !status || session.isLoading) {
    return <SetupFrame><div className="flex items-center gap-3 text-sm text-muted-foreground" role="status"><LoaderCircle className="h-4 w-4 animate-spin" />{t('setup.loading')}</div></SetupFrame>
  }

  if (visibleStep === 'recovery') {
    return <SetupFrame><section className="rounded-xl border border-amber-300/70 bg-card p-6 shadow-sm sm:p-8" role="alert">
      <div className="grid h-11 w-11 place-items-center rounded-full bg-amber-500/10 text-amber-700 dark:text-amber-300"><AlertTriangle className="h-5 w-5" /></div>
      <h1 className="mt-5 text-xl font-semibold">{t('setup.error.unavailableTitle')}</h1>
      <p className="mt-2 text-sm leading-6 text-muted-foreground">{t('setup.error.recoveryMessage')}</p>
      {status.diagnostic_code && <p className="mt-4 text-xs text-muted-foreground">{t('setup.diagnosticCode')}: <code className="rounded bg-muted px-1.5 py-1 font-mono">{status.diagnostic_code}</code></p>}
    </section></SetupFrame>
  }

  if (visibleStep === 'resume') {
    if (resumeLogin) return <SetupFrame><section className="mx-auto w-full max-w-md rounded-xl border border-border bg-card p-6 shadow-sm sm:p-8">
      <Badge tone="blue">{t('setup.resume.badge')}</Badge>
      <h1 className="mt-4 text-2xl font-semibold">{t('setup.resume.loginTitle')}</h1>
      <p className="mt-2 text-sm leading-6 text-muted-foreground">{t('setup.resume.loginDescription')}</p>
      <form ref={resumeForm} className="mt-6 space-y-4" onSubmit={submitResumeLogin}>
        <div className="space-y-2"><Label htmlFor="resume-username">{t('setup.resume.usernameLabel')}</Label><Input id="resume-username" type="text" name="username" autoComplete="username" autoCapitalize="none" spellCheck={false} autoCorrect="off" required /></div>
        <div className="space-y-2"><Label htmlFor="resume-password">{t('setup.resume.passwordLabel')}</Label><Input id="resume-password" type="password" name="password" autoComplete="current-password" required /></div>
        {formError && <p className="text-sm text-destructive" role="alert">{t(formError)}</p>}
        <Button type="submit" className="w-full" disabled={isLoggingIn}>{isLoggingIn ? t('setup.resume.loggingIn') : t('setup.resume.loginAction')}<ArrowRight className="h-4 w-4" /></Button>
      </form>
    </section></SetupFrame>
    return <SetupFrame><section className="mx-auto w-full max-w-md rounded-xl border border-border bg-card p-6 shadow-sm sm:p-8">
      <Badge tone="amber">{t('setup.resume.badge')}</Badge>
      <h1 className="mt-4 text-2xl font-semibold">{t('setup.resume.continueTitle')}</h1>
      <p className="mt-2 text-sm leading-6 text-muted-foreground">{t('setup.resume.continueDescription')}</p>
      {beginError && <p role="alert" className="mt-4 rounded-md bg-destructive/10 p-3 text-sm text-destructive">{t(beginError)}</p>}
      <Button className="mt-6 w-full" onClick={() => begin.mutate()} disabled={begin.isPending}>{begin.isPending ? t('setup.resume.preparing') : t('setup.resume.continueAction')}<ArrowRight className="h-4 w-4" /></Button>
    </section></SetupFrame>
  }

  const administrator = visibleStep === 'administrator'
  const adapters = adaptersQuery.data ?? []
  const adapterWarnings = adapters.filter(adapter => !['ready', 'running'].includes(adapter.status.state))
  const showDetails = Boolean(storageTest.error || (storageResult && (!storageSafe || storageResult.status === 'warning')) || adaptersQuery.error || adapterWarnings.length)
  return <SetupFrame>
    <div className="mx-auto w-full max-w-xl">
      <Card className="min-w-0">
        <CardHeader className="border-b border-border bg-muted/20">
          <CardTitle className="text-lg">{administrator ? t('setup.heading.administrator') : t('setup.heading.storage')}</CardTitle>
          <CardDescription>{administrator ? t('setup.description.administrator') : t('setup.description.storage')}</CardDescription>
        </CardHeader>
        <CardContent className="space-y-4 py-5">
            {visibleStep === 'administrator' && <form ref={administratorForm} id="owner-bootstrap-form" name="owner-bootstrap" method="post" autoComplete="on" className="w-full max-w-3xl space-y-5" onSubmit={submitAdministrator}>
              <div>
                <p className="text-sm leading-6 text-muted-foreground">{t('setup.owner.description')}</p>
              </div>
              <div className="space-y-2"><Label htmlFor="setup-username">{t('setup.owner.usernameLabel')}</Label><Input id="setup-username" type="text" name="username" autoComplete="username" autoCapitalize="none" spellCheck={false} autoCorrect="off" required /></div>
              <div className="grid gap-4 sm:grid-cols-2">
                <div className="space-y-2"><Label htmlFor="setup-password">{t('setup.owner.passwordLabel')}</Label><Input id="setup-password" type="password" name="password" autoComplete="new-password" required /></div>
                <div className="space-y-2"><Label htmlFor="setup-password-confirm">{t('setup.owner.confirmLabel')}</Label><Input id="setup-password-confirm" type="password" name="password_confirmation" autoComplete="new-password" required /></div>
              </div>
              <p className="text-xs text-muted-foreground">{t('setup.owner.passwordHelp')}</p>
              {formError && <p role="alert" className="rounded-md bg-destructive/10 p-3 text-sm text-destructive">{t(formError)}</p>}
              <div className="flex justify-end">
                <Button type="submit" disabled={isBootstrapping || session.isLoading}>{isBootstrapping ? t('setup.owner.pending') : t('setup.owner.submit')}<ArrowRight className="h-4 w-4" /></Button>
              </div>
            </form>}

          {!administrator && <div className="space-y-4">
            <div role="status" className="rounded-lg border border-border p-3 text-sm">
              <span className="font-medium">{t('setup.storage.resultTitle')}</span>
              <span className="ml-2">{storageTest.isLoading ? t('setup.storage.testing') : storageSafe ? t('setup.storage.passed') : t('setup.storage.failed')}</span>
            </div>
            {adaptersQuery.isLoading && <p role="status" className="text-sm text-muted-foreground">{t('setup.adapters.loading')}</p>}
            {adaptersQuery.isSuccess && <p className="text-sm text-muted-foreground">{adapters.length ? t('setup.review.adapterCount', { count: adapters.length }) : t('setup.adapters.empty')}</p>}
            {adapterWarnings.length > 0 && <p className="text-sm text-muted-foreground">{t('setup.adapters.warning')}</p>}
            {adaptersQuery.error && <p className="text-sm text-destructive">{t('setup.adapters.errorTitle')}</p>}
            {storageSafe && storageResult?.status === 'warning' && <p className="text-sm text-amber-700 dark:text-amber-300">
              {storageResult.capacity_known ? t('setup.storage.lowCapacity') : t('setup.storage.capacityWarning')}
            </p>}
            <p className="rounded-lg bg-muted/40 p-3 text-sm leading-6 text-muted-foreground">{t('setup.review.automaticWork')}</p>
            {showDetails && <details open={Boolean(storageTest.error || (storageResult && !storageSafe))} className="rounded-lg border border-border p-3">
              <summary className="cursor-pointer text-sm font-medium">{t('setup.storage.testTitle')}</summary>
              {storageResult && <StorageTestResult result={storageResult} />}
              {storageTest.error && <p role="alert" className="mt-3 text-sm text-destructive">{t('setup.error.storageTestFailed')}</p>}
              {(storageTest.error || (storageResult && !storageSafe)) && <Button variant="outline" className="mt-3" onClick={() => void storageTest.refetch()} disabled={storageTest.isFetching}><RefreshCw className="h-4 w-4" />{t('setup.storage.retest')}</Button>}
              {adaptersQuery.error && <div className="mt-3"><SetupError title={t('setup.adapters.errorTitle')} message={t('setup.error.adaptersFailed')} onRetry={() => void adaptersQuery.refetch()} /></div>}
              {adapterWarnings.map(adapter => <AdapterReadiness key={adapter.status.id} adapter={adapter} />)}
            </details>}
            {completion.error && <p role="alert" className="text-sm text-destructive">{t('setup.error.completeFailed')}</p>}
            <Button className="w-full" onClick={() => completion.mutate()} disabled={!authenticated || !storageSafe || storageTest.isFetching || completion.isPending}>
              {completion.isPending ? t('setup.review.completing') : t('setup.review.complete')}<ArrowRight className="h-4 w-4" />
            </Button>
          </div>}
        </CardContent>
      </Card>
    </div>
  </SetupFrame>
}

function SetupFrame({ children }: { children: React.ReactNode }) {
  return <main className="min-h-screen bg-background px-4 py-5 sm:px-6 sm:py-7"><div className="mx-auto mb-5 flex w-full max-w-5xl items-center justify-between"><AppBrand variant="mobile" /></div>{children}</main>
}

function SetupError({ title, message, onRetry }: { title: string; message: string; onRetry: () => void }) {
  const { t } = useI18n()
  return <div className="rounded-lg border border-destructive/30 bg-destructive/5 p-4"><div className="flex items-start gap-3"><AlertTriangle className="mt-0.5 h-4 w-4 shrink-0 text-destructive" /><div className="min-w-0"><h2 className="text-sm font-semibold">{title}</h2><p className="mt-1 text-sm text-muted-foreground">{message}</p><Button variant="outline" size="sm" className="mt-3" onClick={onRetry}>{t('common.retry')}</Button></div></div></div>
}

function StorageTestResult({ result }: { result: SetupStorageTest }) {
  const { t } = useI18n()
  const tone = result.status === 'ready' ? 'green' : result.status === 'warning' ? 'amber' : 'red'
  const label = result.status === 'ready' ? t('setup.storage.passed') : result.status === 'warning' ? t('setup.review.warning') : t('setup.storage.failed')
  const capacity = (bytes: number | undefined) => result.capacity_known && bytes !== undefined ? formatBytes(bytes) : t('setup.storage.capacityUnknown')
  const write = result.write_test === 'passed' ? t('setup.storage.passed') : t('setup.storage.failed')
  const durability = result.durability_test === 'passed' ? t('setup.storage.passed') : t('setup.storage.failed')
  return <div className="mt-4 rounded-lg border border-border bg-muted/20 p-3" role="status">
    <div className="flex flex-wrap items-center justify-between gap-2"><p className="text-sm font-medium">{t('setup.storage.resultTitle')}</p><Badge tone={tone}>{label}</Badge></div>
    <div className="mt-3 grid gap-2 text-xs sm:grid-cols-3">
      {[[t('settings.filesystemTotal'), result.total_bytes], [t('settings.filesystemUsed'), result.used_bytes], [t('setup.storage.available'), result.free_bytes]].map(([label, bytes]) => <p key={label}><span className="text-muted-foreground">{label}</span><br /><span className="mt-0.5 inline-block font-medium">{capacity(bytes as number | undefined)}</span></p>)}
      <p><span className="text-muted-foreground">{t('setup.storage.writeTest')}</span><br /><span className="mt-0.5 inline-block font-medium">{write}</span></p>
      <p><span className="text-muted-foreground">{t('setup.storage.durabilityTest')}</span><br /><span className="mt-0.5 inline-block font-medium">{durability}</span></p>
    </div>
    {result.diagnostic_code && <p className="mt-2 text-[11px] text-muted-foreground">{t('setup.diagnosticCode')}: <code>{result.diagnostic_code}</code></p>}
  </div>
}

function AdapterReadiness({ adapter }: { adapter: Adapter }) {
  const { t } = useI18n()
  const state = adapter.status.state
  const stateKey = adapterStateKeys[state] ?? 'setup.adapterState.unknown'
  const tone = state === 'ready' || state === 'running' ? 'green' : state === 'disabled' ? 'neutral' : state === 'failed' || state === 'rejected' ? 'red' : 'amber'
  return <div className="flex min-w-0 items-center justify-between gap-3 rounded-lg border border-border px-3 py-2.5"><div className="flex min-w-0 items-center gap-3"><AdapterMark adapter={adapter} size="sm" /><div className="min-w-0"><p className="truncate text-sm font-medium">{adapter.descriptor?.name ?? adapter.status.name ?? adapter.status.id}</p><p className="truncate text-xs text-muted-foreground">{adapter.status.id}</p></div></div><Badge tone={tone}>{t(stateKey)}</Badge></div>
}
