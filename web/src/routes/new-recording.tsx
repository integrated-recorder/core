import { useState } from 'react'
import { SourceLink, SourceObservationPanel } from '@/components/adapter/source-link'
import { useSourceDraft } from '@/lib/source-draft'
import { publicSampleLimit, recognizedField, sourceValue, type SourceChoice } from '@/lib/source-links'
import { useSourcePreview } from '@/hooks/use-source-preview'

import { Link, useNavigate } from '@tanstack/react-router'
import { useInfiniteQuery, useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { ArrowLeft, ArrowRight, Check, ChevronRight, CircleAlert, Search, Video } from 'lucide-react'
import { adaptersAPI, recordingsAPI } from '@/api'
import { accountAuthorizationQuery, adaptersQuery, qk } from '@/api/queries'
import { SchemaForm } from '@/components/schema-form'
import { PageHeading } from '@/components/page-heading'
import { StatusBadge } from '@/components/status-badge'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { buttonClasses } from '@/components/ui/button-classes'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { Input } from '@/components/ui/input'
import { LoadingState, ErrorState, EmptyState } from '@/components/query-state'
import { useToast } from '@/components/ui/use-toast'
import { resourceLabel } from '@/lib/utils'
import { supportsCapability } from '@/lib/capabilities'
import type { Resource, ResourceRef } from '@/types/api'
import { APIError } from '@/api/client'
import { PublicChannels } from '@/components/adapter/public-channels'
import { ResourceBreadcrumbs } from '@/components/adapter/resource-breadcrumbs'
import { errorMessage } from '@/lib/errors'
import { AdapterMark } from '@/components/adapter/adapter-mark'
import { sourceHint } from '@/lib/watches'
import { useI18n } from '@/i18n/provider'

const steps = ['wizard.step.source', 'wizard.step.resource', 'wizard.step.input', 'wizard.step.review'] as const
export function NewRecordingPage() {
  const draft = useSourceDraft('/new')
  const [channel, setChannel] = useState(draft?.value ?? '')
  const [step, setStep] = useState(draft ? 2 : 0); const [adapterId, setAdapterId] = useState(draft?.adapterId ?? ''); const [resource, setResource] = useState<ResourceRef>(); const [input, setInput] = useState<Record<string, unknown>>(() => draft ? { [draft.field]: draft.value } : {}); const [secrets, setSecrets] = useState<Record<string, string>>({}); const [title, setTitle] = useState<string>(); const [previewMode, setPreviewMode] = useState<'disabled' | 'segment'>('segment'); const [resourceQuery, setResourceQuery] = useState(''); const [resourceSearchTerm, setResourceSearchTerm] = useState(''); const [resourceType, setResourceType] = useState(''); const [appliedResourceType, setAppliedResourceType] = useState(''); const [browseError, setBrowseError] = useState('')
  const adapters = useQuery(adaptersQuery); const authorization = useQuery(accountAuthorizationQuery); const client = useQueryClient(); const navigate = useNavigate(); const { toast } = useToast()
  const { t, locale } = useI18n()
  const selected = adapters.data?.find(adapter => adapter.status.id === adapterId)
  const preview = useSourcePreview(step >= 2 && !resource ? selected : undefined, channel)
  const suggested = preview.observation?.title
  const effectiveTitle = title?.trim() || suggested
  const choose = (id: string, choice?: SourceChoice) => {
    setAdapterId(id)
    setResource(undefined)
    setInput(choice ? { [choice.field]: choice.value } : {})
    setSecrets({})
    setTitle(undefined)
    setChannel(choice?.value ?? '')
    setResourceQuery('')
    setResourceSearchTerm('')
    setResourceType('')
    setAppliedResourceType('')
    setBrowseError('')
    setStep(choice ? 2 : 1)
  }
  const canConfigure = authorization.data?.permissions?.includes('plugin.configure') ?? false
  const sample = publicSampleLimit(selected)
  const canBrowse = supportsCapability(selected, 'resource_browse')
  const schema = useQuery({ queryKey: qk.schema(adapterId), queryFn: () => adaptersAPI.schema(adapterId), enabled: Boolean(adapterId && selected?.descriptor), retry: false })
  const resources = useInfiniteQuery({ queryKey: qk.resources(adapterId, { q: resourceSearchTerm, resourceType: appliedResourceType, resource }), queryFn: ({ pageParam }) => adaptersAPI.resources(adapterId, { q: resourceSearchTerm || undefined, parent: resource, resource_type: appliedResourceType || undefined, cursor: pageParam, limit: 20 }), initialPageParam: undefined as string | undefined, getNextPageParam: page => page.next_cursor, enabled: Boolean(adapterId && canBrowse && !sample && step === 1), retry: false })
  const start = useMutation({ mutationFn: () => recordingsAPI.start({ adapter_id: adapterId, input: { ...input, ...secrets }, resource, title: title?.trim() || (!preview.observation?.channel_id ? suggested : undefined), preview_mode: previewMode }), onSuccess: async result => {
    setSecrets({})
    if ('workflow_id' in result) { toast(t('wizard.toast.needsInput')); await navigate({ to: '/workflows/$workflowId', params: { workflowId: result.workflow_id } }); void client.invalidateQueries({ queryKey: qk.workflows }) }
    else { toast(t('wizard.toast.started')); await client.invalidateQueries({ queryKey: qk.dashboard }); await client.invalidateQueries({ queryKey: ['recordings'] }); await navigate({ to: '/recordings/$recordingId', params: { recordingId: result.id } }) }
  }, onError: error => {
    const code = error instanceof APIError && error.errorCode?.startsWith('source_') ? error.errorCode.slice(7) : undefined
    toast(t('wizard.toast.startFailed'), sourceHint(adapterId, code, locale) ?? errorMessage(error), 'error')
  } })
  const readyAdapters = adapters.data?.filter(item => item.descriptor) ?? []
  const selectedSchema = schema.data?.input_schema
  const loadResources = () => { setBrowseError(''); const nextTerm = resourceQuery.trim(); const nextType = resourceType.trim(); if (nextTerm === resourceSearchTerm && nextType === appliedResourceType) void resources.refetch().then(result => { if (result.error instanceof APIError && result.error.status === 501) setBrowseError(t('wizard.browse.unsupported')) }); else { setResourceSearchTerm(nextTerm); setAppliedResourceType(nextType) } }
  const nextResources = () => { if (resources.hasNextPage && !resources.isFetchingNextPage) void resources.fetchNextPage() }
  const resourceItems = resources.data?.pages.flatMap(page => page.items) ?? []
  const chooseResource = (item: Resource) => { setResource({ resource_type: item.resource_type, resource_id: item.resource_id, ...(item.parent ? { parent: item.parent } : {}) }); toast(t('wizard.toast.resourceSelected'), item.display_name ?? `${item.resource_type} / ${item.resource_id}`, 'info') }
  const isReady = selected?.status.state === 'ready'
  return <div className="page-enter"><PageHeading title={t('wizard.title')} actions={<Link to="/recordings" className={buttonClasses({ variant: 'outline' })}><ArrowLeft className="h-4 w-4" />{t('nav.recordings')}</Link>} />
    <nav aria-label={t('wizard.title')} className="mb-5 w-full max-w-full rounded-lg border border-border bg-card p-2 sm:w-fit sm:p-2.5">
      <ol className="flex items-center justify-between gap-1 sm:gap-2">
        {steps.map((key, index) => <li key={key} className="flex min-w-0 items-center gap-1 sm:gap-2">
          <button type="button" aria-current={index === step ? 'step' : undefined}
            onClick={() => { if (index < step) { setSecrets({}); setStep(index) } }} disabled={index > step}
            className={`focus-ring flex min-h-10 min-w-10 items-center justify-center gap-2 rounded-md px-2 py-1.5 text-xs font-medium sm:min-h-8 ${index === step ? 'bg-accent text-accent-foreground' : index < step ? 'text-primary' : 'text-muted-foreground'}`}>
            <span aria-hidden="true" className={`grid h-5 w-5 shrink-0 place-items-center rounded-full border text-[10px] ${index < step ? 'border-primary bg-primary text-primary-foreground' : index === step ? 'border-primary' : 'border-border'}`}>{index < step ? <Check className="h-3 w-3" /> : index + 1}</span>
            <span className="sr-only sm:not-sr-only">{t(key)}</span>
          </button>
          {index < steps.length - 1 && <ChevronRight aria-hidden className="h-3 w-3 shrink-0 text-muted-foreground/50 sm:h-4 sm:w-4" />}
        </li>)}
      </ol>
      <p aria-hidden className="mt-1 text-center text-xs font-medium sm:hidden">{step + 1} / {steps.length} · {t(steps[step])}</p>
    </nav>
    {step === 0 && <section><SourceLink mode="record" adapters={adapters.data} onPick={choice => choose(choice.adapterId, choice)} /><div className="mb-3"><h2 className="text-base font-semibold">{t('wizard.source.title')}</h2><p className="mt-1 text-sm text-muted-foreground">{t('wizard.source.description')}</p></div>{adapters.isLoading ? <LoadingState /> : adapters.error ? <ErrorState message={errorMessage(adapters.error)} retry={() => void adapters.refetch()} /> : readyAdapters.length ? <div className="grid grid-cols-1 gap-3 md:grid-cols-2 xl:grid-cols-3">{adapters.data?.map(adapter => { const descriptor = adapter.descriptor; const ready = adapter.status.state === 'ready'; return <button key={adapter.status.id} onClick={() => choose(adapter.status.id)} disabled={!ready || !descriptor} className={`focus-ring min-w-0 rounded-lg border bg-card p-4 text-left transition hover:border-primary/50 hover:shadow-sm disabled:cursor-not-allowed disabled:opacity-55 ${adapterId === adapter.status.id ? 'border-primary ring-1 ring-primary/20' : 'border-border'}`}><div className="flex min-w-0 items-start justify-between gap-3"><div className="flex min-w-0 items-center gap-3"><AdapterMark adapter={adapter} size="md" /><span className="min-w-0"><span className="block truncate font-semibold" title={descriptor?.name ?? adapter.status.name ?? adapter.status.id}>{descriptor?.name ?? adapter.status.name ?? adapter.status.id}</span><span className="block truncate text-xs text-muted-foreground">{adapter.status.id} · v{descriptor?.version ?? adapter.status.version}</span></span></div><StatusBadge state={adapter.status.state} /></div><div className="mt-3 flex flex-wrap gap-1">{descriptor?.media_types.map(media => <Badge key={media}>{media}</Badge>)}{descriptor?.capabilities?.slice(0, 3).map(cap => <Badge key={cap} tone="blue">{cap}</Badge>)}</div>{!ready && <p className="mt-3 text-xs text-muted-foreground">{t('wizard.source.unavailable')}</p>}</button> })}</div> : <EmptyState title={t('wizard.source.empty')} description={t('wizard.source.emptyHelp')} />}</section>}
    {step === 1 && <Card><CardHeader><CardTitle>{t('wizard.resource.title')}</CardTitle><p className="text-sm text-muted-foreground">{t('wizard.resource.description')}</p></CardHeader><CardContent><div className="mb-4 flex flex-wrap items-center gap-2"><AdapterMark adapter={selected} adapterId={adapterId} showName size="sm" /><StatusBadge state={selected?.status.state} />{resource && <Badge tone="green">{t('wizard.resource.selected')} · {resource.resource_type} / {resource.resource_id}</Badge>}</div>{sample && selected ? <PublicChannels adapter={selected} limit={sample} onSelect={choice => choose(choice.adapterId, choice)} /> : canBrowse ? <div className="rounded-lg border border-border p-4"><ResourceBreadcrumbs resource={resource} onNavigate={setResource} /><div className="mt-3 grid gap-3 sm:grid-cols-[1fr_180px_auto]"><div className="relative"><Search className="absolute left-3 top-1/2 h-4 w-4 -translate-y-1/2 text-muted-foreground" /><Input className="pl-9" value={resourceQuery} onChange={event => setResourceQuery(event.target.value)} onKeyDown={event => event.key === 'Enter' && loadResources()} placeholder={t('wizard.resource.search')} aria-label={t('wizard.resource.searchLabel')} /></div><Input value={resourceType} onChange={event => setResourceType(event.target.value)} placeholder={t('wizard.resource.type')} aria-label={t('wizard.resource.typeLabel')} /><Button variant="outline" onClick={loadResources}>{t('wizard.resource.browse')}</Button></div>{browseError && <p role="status" className="mt-3 text-xs text-amber-700">{browseError}</p>}{resources.error && !browseError && <p role="alert" className="mt-3 text-xs text-muted-foreground">{t('wizard.resource.error')}</p>}{resourceItems.length ? <div className="mt-3 divide-y divide-border">{resourceItems.map((item, index) => <div key={`${item.resource_type}-${item.resource_id}-${index}`} className="flex items-center gap-3 py-2"><span className="min-w-0 flex-1"><span className="block truncate text-sm font-medium">{item.display_name ?? item.resource_id}</span><span className="block truncate text-[11px] text-muted-foreground">{item.resource_type} / {item.resource_id}</span></span><Button variant={resource?.resource_id === item.resource_id && resource.resource_type === item.resource_type ? 'secondary' : 'outline'} size="sm" onClick={() => chooseResource(item)}>{resource?.resource_id === item.resource_id ? t('wizard.resource.selected') : t('wizard.resource.choose')}</Button></div>)}</div> : resources.data && <EmptyState title={t('wizard.resource.empty')} description={t('wizard.resource.emptyHelp')} />}{resources.hasNextPage && <Button variant="ghost" size="sm" className="mt-2" onClick={nextResources} disabled={resources.isFetchingNextPage}>{resources.isFetchingNextPage ? t('common.loading') : <>{t('wizard.resource.more')} <ArrowRight className="h-3 w-3" /></>}</Button>}</div> : <div className="rounded-lg border border-dashed border-border bg-muted/20 p-5"><p className="text-sm font-medium">{t('wizard.resource.unsupported')}</p><p className="mt-1 text-xs text-muted-foreground">{t('wizard.resource.unsupportedHelp')}</p></div>}<div className="mt-5 flex justify-between"><Button variant="outline" onClick={() => setStep(0)}><ArrowLeft className="h-4 w-4" />{t('wizard.previous')}</Button><Button onClick={() => setStep(2)}>{t('wizard.next')}<ArrowRight className="h-4 w-4" /></Button></div></CardContent></Card>}
    {step === 2 && <div className="grid min-w-0 gap-4 xl:grid-cols-[minmax(0,1.15fr)_minmax(0,.85fr)]"><Card><CardHeader><CardTitle>{t('wizard.input.title')}</CardTitle><p className="text-sm text-muted-foreground">{t('wizard.input.description')}</p></CardHeader><CardContent>{schema.isLoading ? <LoadingState /> : schema.error || !selectedSchema ? <ErrorState message={errorMessage(schema.error ?? t('errors.generic'))} retry={() => void schema.refetch()} /> : <><div className="mb-3 flex flex-wrap items-center gap-2"><AdapterMark adapter={selected} adapterId={adapterId} showName size="sm" /><Button type="button" variant="ghost" size="sm" onClick={() => setStep(0)}>{t('link.change')}</Button></div><SourceObservationPanel preview={preview} /><label className="mb-4 block space-y-2"><span className="text-sm font-medium">{t('wizard.recordingTitle')} <span className="text-xs text-muted-foreground">({t('wizard.optional')})</span></span><Input value={title ?? suggested ?? ''} onChange={event => setTitle(event.target.value)} maxLength={256} placeholder={t('wizard.recordingTitleHelp')} />
      {suggested && title === undefined && <span className="block text-xs text-muted-foreground">{t('link.autoTitle')}</span>}
      </label>
      {suggested && title !== undefined && <Button type="button" variant="link" size="sm" className="mb-3 px-0" onClick={() => setTitle(undefined)}>{t('link.resetTitle')}</Button>}
      <SchemaForm schema={selectedSchema} onTextChange={(key, value) => { if (key === recognizedField(adapterId)) setChannel(value) }} normalizeText={(key, value) => sourceValue(adapterId, key, value)} initialValues={input} mode="input" submitLabel={t('wizard.next')} onSubmit={result => { setInput(result.values); setSecrets(result.secrets); setStep(3) }} /></>}
      <label className="mt-5 flex cursor-pointer items-start gap-3 rounded-md border border-border p-3.5"><input type="checkbox" className="mt-0.5 h-4 w-4 shrink-0 accent-primary" checked={previewMode === 'segment'} onChange={event => setPreviewMode(event.target.checked ? 'segment' : 'disabled')} /><span><span className="block text-sm font-medium">{t('wizard.preview')}</span><span className="mt-1 block text-xs leading-5 text-muted-foreground">{t('wizard.previewHelp')}</span></span></label>
      </CardContent></Card><div className="space-y-4">{canConfigure && selected?.descriptor?.configuration_schema?.fields?.length ? <Card><CardContent className="flex flex-wrap items-center justify-between gap-3 pt-4"><span className="text-sm">{t('wizard.source.configuredHere')}</span><Link to="/sources/$adapterId" params={{ adapterId }} search={{ tab: 'configuration' }} className="shrink-0 text-sm font-medium text-primary hover:underline">{t('wizard.source.openConfiguration')}</Link></CardContent></Card> : null}<Card><CardHeader><CardTitle>{t('wizard.selectedResource')}</CardTitle></CardHeader><CardContent><p className="text-sm">{resource ? resourceLabel(resource) : t('wizard.resource.none')}</p><p className="mt-1 text-xs text-muted-foreground">{t('wizard.resourceDiscoveryHelp')}</p></CardContent></Card></div><div className="xl:col-span-2"><Button variant="outline" onClick={() => setStep(1)}><ArrowLeft className="h-4 w-4" />{t('wizard.resource.step')}</Button></div></div>}
    {step === 3 && <Card><CardHeader><CardTitle>{t('wizard.review.title')}</CardTitle><p className="text-sm text-muted-foreground">{t('wizard.review.description')}</p></CardHeader><CardContent><div className="grid gap-5 md:grid-cols-2"><div className="space-y-3"><Review label={t('wizard.review.source')} value={`${selected?.descriptor?.name ?? adapterId} · ${selected?.descriptor?.version ?? ''}`} /><Review label={t('wizard.review.resource')} value={resource ? resourceLabel(resource) : t('wizard.review.resourcePending')} /><Review label={t('wizard.review.titleLabel')} value={effectiveTitle || t('wizard.review.autoTitle')} /><Review label={t('wizard.review.mediaTypes')} value={selected?.descriptor?.media_types.join(', ') || '—'} /><Review label={t('wizard.preview')} value={previewMode === 'segment' ? t('wizard.preview.enabled') : t('wizard.preview.disabled')} /></div><div className="rounded-lg border border-border bg-muted/30 p-4"><h3 className="text-sm font-semibold">{t('wizard.review.inputValues')}</h3>{Object.entries(input).length ? <dl className="mt-3 space-y-2">{Object.entries(input).map(([key, value]) => <div key={key} className="grid grid-cols-[120px_1fr] gap-2 text-xs"><dt className="truncate text-muted-foreground">{key}</dt><dd className="break-all font-medium">{formatInput(value)}</dd></div>)}</dl> : <p className="mt-3 text-xs text-muted-foreground">{t('wizard.review.noInput')}</p>}{Object.keys(secrets).length > 0 && <p className="mt-2 text-xs text-muted-foreground">{t('wizard.review.hiddenSecrets', { count: Object.keys(secrets).length })}</p>}</div></div><div className="mt-6 flex flex-wrap justify-between gap-2 border-t border-border pt-4"><Button variant="outline" onClick={() => { setSecrets({}); setStep(2) }}><ArrowLeft className="h-4 w-4" />{t('wizard.reviewEdit')}</Button><Button onClick={() => start.mutate()} disabled={!isReady || start.isPending}><Video className="h-4 w-4" />{start.isPending ? t('common.loading') : t('wizard.start')}</Button></div>{start.error && <p role="alert" className="mt-3 text-sm text-destructive">{(start.error instanceof APIError && start.error.errorCode?.startsWith('source_') && sourceHint(adapterId, start.error.errorCode.slice(7), locale)) || errorMessage(start.error)}</p>}</CardContent></Card>}
    <p className="mt-5 flex items-start gap-2 text-xs leading-5 text-muted-foreground"><CircleAlert className="mt-0.5 h-4 w-4 shrink-0" />{t('wizard.startHelp')}</p>
  </div>
}
function Review({ label, value }: { label: string; value: string }) { return <div><p className="text-[11px] text-muted-foreground">{label}</p><p className="mt-1 break-all text-sm font-medium">{value}</p></div> }
function formatInput(value: unknown) { if (typeof value === 'string') return /^https?:\/\//i.test(value) ? value.replace(/[?#].*$/, '…') : value; try { return JSON.stringify(value) } catch { return '—' } }
