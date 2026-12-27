import { useContext, useId, useState } from 'react'
import { Link, useNavigate } from '@tanstack/react-router'
import { ArrowRight, Link2, LoaderCircle, RefreshCw, Search } from 'lucide-react'
import { useSourcePreview } from '@/hooks/use-source-preview'
import { usePermissions } from '@/hooks/use-permissions'
import { useI18n } from '@/i18n/provider'
import { DraftContext, publicDraft, useSourceDraft, type SourceDraft } from '@/lib/source-draft'
import { canQuickStart, needsSourceAccess } from '@/lib/quick-source'
import { QuickSource } from './quick-source'
import { SourceInstall } from './source-install'
import { PluginTrustBadges } from '@/components/plugin-trust'
import { PublicChannels } from './public-channels'
import { acceptsSource, publicSampleLimit, recognizeSource, trustedSource, type SourceChoice } from '@/lib/source-links'
import { sourceHint } from '@/lib/watches'
import { formatDate } from '@/lib/utils'
import type { Adapter } from '@/types/api'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { Badge } from '@/components/ui/badge'

export function SourceObservationPanel({ preview, watch = false, settings = false, destination }: {
  destination?: SourceDraft['destination']
  preview: ReturnType<typeof useSourcePreview>; watch?: boolean; settings?: boolean
}) {
  const { t, locale } = useI18n()
  const { can } = usePermissions()
  const { setDraft } = useContext(DraftContext)
  const { enabled, loading, observation, error, request, adapterId } = preview
  if (!enabled) return null
  const hint = sourceHint(adapterId, error, locale)
  return <div className="my-3 rounded-md border border-border bg-muted/30 p-3 text-sm">
    <div className="flex flex-wrap items-center justify-between gap-2">
      <div role="status" aria-live="polite" className="min-w-0 flex-[1_1_16rem] [overflow-wrap:anywhere]">
        {loading ? <span className="flex items-center gap-2 text-muted-foreground"><LoaderCircle aria-hidden className="h-4 w-4 animate-spin motion-reduce:animate-none" />{t('link.loading')}</span>
          : observation?.state === 'live' ? <>
            <div className="flex flex-wrap items-center gap-2"><Badge tone="green">{t('link.live')}</Badge>
              {observation.access === 'age_restricted' && <span className="text-xs font-medium leading-5 text-blue-700 dark:text-blue-300">{t('link.allowed')}</span>}
              {observation.channel_name && <span dir="auto" className="min-w-0 font-medium">{observation.channel_name}</span>}
            </div>
            {observation.title && <p className="mt-1 font-medium" dir="auto">{observation.title}</p>}
            {(observation.category || observation.started_at) && <p className="mt-1 text-xs text-muted-foreground">{[observation.category, observation.started_at && formatDate(observation.started_at)].filter(Boolean).join(' · ')}</p>}
            {settings && observation.access !== 'age_restricted' && <p className="mt-1 text-xs text-muted-foreground">{t('link.publicOnly')}</p>}
          </> : observation?.state === 'offline' || error === 'not_live' ? <span>{t(watch ? 'link.offlineWatch' : 'source.offline')}</span>
            : error ? <span className="text-destructive">{hint ?? t(error === 'busy' ? 'link.busy' : 'link.error')}</span>
              : <span className="text-muted-foreground">{t(settings ? 'link.checkHelp' : 'link.manualHelp')}</span>}
      </div>
      {!loading && <Button type="button" size="sm" variant="outline" onClick={request}><RefreshCw className="h-3.5 w-3.5" aria-hidden />{t(observation || error ? 'link.retry' : 'link.check')}</Button>}
    </div>
    {needsSourceAccess(error) && !settings && (can('plugin.configure') && can('recording.create') ?
      <Link className="mt-2 inline-block text-sm font-medium text-primary hover:underline" to="/sources/$adapterId" params={{ adapterId }} search={{ tab: 'configuration' }}
        onClick={() => setDraft(publicDraft(destination ?? (watch ? '/watches/new' : '/new'), adapterId, preview.channel))}>{t('quick.credentials')}</Link>
      : <p className="mt-2 text-xs text-muted-foreground">{t('quick.readonly')}</p>)}
  </div>
}

type Props = { adapters?: Adapter[]; mode: 'record' | 'watch' | 'dashboard'; onPick?: (choice: SourceChoice) => void }
// Rebuild only reviewed public channel links; never round-trip a raw paste.
function channelAddress(choice: SourceChoice) {
  if (choice.adapterId === 'chzzk') return 'https://chzzk.naver.com/' + choice.value
  if (choice.adapterId === 'soop') return 'https://play.sooplive.com/' + choice.value
  return ''
}

export function SourceLink({ adapters, mode, onPick }: Props) {
  const { t } = useI18n()
  const draft = useSourceDraft(mode === 'dashboard' ? '/' : undefined)
  const [text, setText] = useState(() => draft ? channelAddress(draft) : '')
  const [revision, setRevision] = useState(0)
  const [busy, setBusy] = useState(false)
  const [browse, setBrowse] = useState(false)
  const [installed, setInstalled] = useState<{ id: string; version: string }>()
  const id = useId()
  const { can } = usePermissions()
  const navigate = useNavigate()
  const { setDraft } = useContext(DraftContext)
  const destination = mode === 'watch' ? '/watches/new' : mode === 'dashboard' ? '/' : '/new'
  const choices = recognizeSource(text)
  const choice = choices.length === 1 ? choices[0] : undefined
  const candidates = choice ? adapters?.filter(a => a.status.id === choice.adapterId) : undefined
  const adapter = candidates?.length === 1 ? candidates[0] : undefined
  const canWatch = Boolean(adapter?.descriptor?.capabilities?.includes('watch'))
  const pendingVersion = Boolean(installed && installed.id === choice?.adapterId && installed.version !== adapter?.descriptor?.version)
  const usable = Boolean(!pendingVersion && adapter && choice && acceptsSource(adapter, choice) && (mode !== 'watch' || canWatch))
  const trusted = usable && adapter && trustedSource(adapter)
  const quick = trusted && choice && canQuickStart(adapter, choice)
  const preview = useSourcePreview(trusted && can('recording.create') ? adapter : undefined, choice?.value)
  const samples = adapters?.filter(a => publicSampleLimit(a)) ?? []
  const change = (value: string) => {
    setText(value)
    setRevision(n => n + 1)
    setBrowse(false)
  }
  const choose = (watch: boolean) => {
    if (!choice || !usable || (watch && !canWatch)) return
    if (onPick && watch === (mode === 'watch')) { onPick(choice); return }
    const target = watch ? '/watches/new' : '/new'
    setDraft(publicDraft(target, choice.adapterId, choice.value))
    void navigate({ to: target })
  }
  const hint = !text.trim() ? t(mode === 'watch' ? 'link.watchHelp' : 'link.help')
    : !choice || (candidates?.length ?? 0) > 1 ? t('link.unknown')
      : !adapters ? t('common.loading')
        : !adapter || pendingVersion ? ''
          : !usable ? t(mode === 'watch' && !canWatch ? 'link.noWatch' : 'link.unavailable', { name: choice.name })
            : !trusted ? t('link.confirm', { name: choice.name }) : t('link.matched', { name: choice.name })
  return <section className="mb-5 min-w-0 rounded-lg border border-border bg-card p-4" aria-label={t('link.label')}>
    <label className="mb-2 block text-sm font-semibold" htmlFor={id}>{t('link.label')}</label>
    <div className="flex flex-wrap items-center gap-2">
      <div className="relative min-w-0 flex-[1_1_18rem]">
        <Link2 aria-hidden className="pointer-events-none absolute left-3 top-2.5 h-4 w-4 text-muted-foreground" />
        <Input id={id} type="url" autoComplete="off" inputMode="url" autoCapitalize="off" spellCheck={false} placeholder={t('link.placeholder')}
          className="pl-9" maxLength={4096} value={text} disabled={busy} onChange={e => change(e.target.value)}
          aria-describedby={id + '-hint'} />
      </div>
      {mode === 'dashboard' && <Button type="button" variant="outline" disabled={busy} aria-expanded={browse}
        onClick={() => samples.length ? setBrowse(current => !current) : void navigate({ to: '/new' })}>
        <Search className="h-4 w-4" aria-hidden />{t('quick.find')}
      </Button>}
    </div>
    <div id={id + '-hint'} aria-live="polite" className="mt-2 text-xs leading-5 text-muted-foreground">{hint}</div>
    {choice && adapters && candidates?.length !== undefined && candidates.length < 2 && (!adapter || pendingVersion) &&
      <SourceInstall key={choice.adapterId} choice={choice} destination={destination}
        expectVersion={version => setInstalled({ id: choice.adapterId, version })} />}
    {usable && choice && adapter && !quick && <div className="mt-3 flex flex-wrap items-center gap-2">
      {!trusted && <PluginTrustBadges trust={adapter.trust} warning />}
      <Button type="button" className="max-w-full" onClick={() => choose(mode === 'watch')}>
        {t(mode === 'dashboard' ? 'link.record' : 'link.continue', { name: choice.name })}<ArrowRight className="h-4 w-4" aria-hidden />
      </Button>
      {mode === 'dashboard' && canWatch && can('watch.manage') && can('watch.read') &&
        <Button type="button" variant="outline" onClick={() => choose(true)}>{t('link.watch')}</Button>}
    </div>}
    <SourceObservationPanel preview={preview} watch={mode === 'watch'} destination={destination} />
    {quick && adapter && choice &&
      <QuickSource key={revision} adapter={adapter} choice={choice} mode={mode} preview={preview} choose={choose} setBusy={setBusy} />}
    {mode === 'dashboard' && browse && <div className="mt-3 space-y-4 border-t border-border pt-4">
      {samples.map(item => <PublicChannels key={item.status.id} adapter={item} limit={publicSampleLimit(item)!}
        onSelect={selection => change(channelAddress(selection))} />)}
      <Link to="/new" className="text-sm font-medium text-primary hover:underline">{t('quick.pickSource')}</Link>
    </div>}
  </section>
}
