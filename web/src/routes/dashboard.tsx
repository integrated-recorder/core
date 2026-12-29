import { isArchiveOnly } from '@/lib/recording-units'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { ArrowRight, HardDrive, Radio, Video, Waves } from 'lucide-react'
import { Link, Navigate } from '@tanstack/react-router'
import { recordingsAPI } from '@/api'
import { adaptersQuery, dashboardQuery } from '@/api/queries'
import { formatDate, formatDuration, resourceLabel } from '@/lib/utils'
import { PageHeading } from '@/components/page-heading'
import { errorMessage } from '@/lib/errors'
import { StatusBadge } from '@/components/status-badge'
import { AdapterMark } from '@/components/adapter/adapter-mark'
import { PreviewThumbnail } from '@/components/recording/previews'
import { RecordingTitle } from '@/components/recording/list-identity'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { Button } from '@/components/ui/button'
import { buttonClasses } from '@/components/ui/button-classes'
import { Confirm } from '@/components/ui/confirm'
import { LoadingState, ErrorState, EmptyState } from '@/components/query-state'
import { useToast } from '@/components/ui/use-toast'
import type { RecordingSummary } from '@/types/api'
import { SourceLink } from '@/components/adapter/source-link'
import { WatchSummary } from '@/components/watch/watch-summary'
import { useI18n } from '@/i18n/provider'
import { usePermissions } from '@/hooks/use-permissions'
import { invalidateRecordingViews } from '@/lib/recording-queries'
import { lastPlayback } from '@/lib/playback-position'
import { archiveUsage } from '@/lib/archive-usage'
import { FilesystemCapacity } from '@/components/storage/filesystem-capacity'

export function DashboardPage() {
  const client = useQueryClient(); const { toast } = useToast()
  const { t } = useI18n()
  const { can, authorization } = usePermissions()
  const canRead = can('recording.read')
  const dash = useQuery({ ...dashboardQuery, enabled: canRead })
  const canCreate = can('recording.create')
  const adapters = useQuery({ ...adaptersQuery, enabled: canCreate })
  const stop = useMutation({ mutationFn: recordingsAPI.stop, onSuccess: (_, id) => { toast(t('detail.toast.stopped')); void invalidateRecordingViews(client, id) }, onError: error => toast(t('dashboard.stop'), errorMessage(error), 'error') })
  if (!canRead) return authorization.isLoading ? <LoadingState label={t('dashboard.loading')} /> : <Navigate to="/account/security" replace />
  if (dash.isLoading) return <LoadingState label={t('dashboard.loading')} />
  if (dash.error || !dash.data) return <ErrorState message={errorMessage(dash.error)} retry={() => void dash.refetch()} />
  const data = dash.data
  const archive = archiveUsage({ bytes: data.archive_bytes, known: data.archive_bytes_known, canonical: data.canonical_payload_bytes, unavailable: data.unavailable_fields })
  const primaryMetrics = [
    [t('dashboard.metric.active'), data.active_recordings_count, Radio, 'text-emerald-600'], [t('dashboard.metric.total'), data.recordings_total, Waves, 'text-violet-600'],
    [archive.kind === 'canonical' ? t('settings.canonicalPayload') : t('dashboard.metric.archive'), archive.value, HardDrive, 'text-slate-600'], [t('dashboard.metric.completed24h'), data.completed_last_24h, Video, 'text-primary'],
  ] as const
  const healthMetrics = [
    [t('dashboard.metric.interrupted24h'), data.interrupted_last_24h], [t('dashboard.metric.adapterReady'), `${data.adapters.ready ?? 0} / ${data.adapters.total ?? 0}`],
    [t('dashboard.metric.integrityVerified'), data.integrity.verified ?? 0], [t('dashboard.metric.integrityIssues'), (data.integrity.degraded ?? 0) + (data.integrity.failed ?? 0)],
  ] as const
  const adapterByID = new Map((adapters.data ?? []).map(adapter => [adapter.status.id, adapter]))
  const bookmark = lastPlayback(client)
  const resume = bookmark && data.recent_recordings.find(item => item.id === bookmark.id && item.state !== 'recording')
  const hasActive = data.active_recordings_count > 0 || data.active_recordings.length > 0
  const spaceWarning = data.capacity_known && data.filesystem_total_bytes > 0 && data.filesystem_free_bytes / data.filesystem_total_bytes < 0.05
  return <div className="page-enter"><PageHeading title={t('dashboard.title')} actions={canCreate && <Link to="/new" className={buttonClasses()}><Video className="h-4 w-4" />{t('nav.newRecording')}</Link>} />
    {spaceWarning && <div role="alert" className="mb-3 rounded-md border border-amber-500/50 bg-amber-500/10 p-3 text-sm">
      {t(data.filesystem_free_bytes > 0 ? 'quick.diskWarning' : 'quick.diskFull')}
      {(can('storage.read') || can('storage.manage')) && <Link to="/storage" className="ml-2 text-primary hover:underline">{t('dashboard.storage.details')}</Link>}
    </div>}
    {hasActive && <div className="mb-4">
      <Card><CardHeader className="flex-row items-center justify-between"><CardTitle>{t('dashboard.active.title')}</CardTitle><Link to="/recordings" search={{ state: 'recording' }} className="text-xs font-medium text-primary">{t('common.viewAll')} <ArrowRight className="inline h-3 w-3" /></Link></CardHeader><CardContent className="space-y-2">{data.active_recordings.length ? data.active_recordings.map(recording => <ActiveRow key={recording.id} recording={recording} adapter={adapterByID.get(recording.adapter_id ?? '')} onStop={() => stop.mutate(recording.id)} busy={stop.isPending} showOrigin={Boolean(data.watches) && can('watch.read')} canStop={can('recording.stop')} />) : <EmptyState title={t('dashboard.empty.active')} />}</CardContent></Card>
    </div>}
    {!hasActive && data.recent_recordings.length > 0 && <div className="mb-4 flex flex-wrap items-center justify-between gap-3 rounded-lg border border-border bg-card p-4">
      <div className="min-w-0 flex-1">
        <p className="text-xs text-muted-foreground">{t('dashboard.recent.title')}</p>
        <p className="mt-1 truncate text-sm font-semibold">{(resume || data.recent_recordings[0]).title || t('recordings.noTitle')}</p>
      </div>
      <Link to="/recordings/$recordingId" params={{ recordingId: (resume || data.recent_recordings[0]).id }}
        hash={resume ? 'resume' : undefined} className={buttonClasses({ variant: 'secondary', size: 'sm' })}>
        {resume && bookmark ? t('quick.keepWatching', { time: formatDuration(bookmark.seconds) }) : t('quick.recentPlay')}<ArrowRight className="h-4 w-4" />
      </Link>
    </div>}
    {canCreate && <div className="mt-4"><SourceLink adapters={adapters.data} mode="dashboard" /></div>}
    {can('watch.read') && data.watches && data.watches.total > 0 && <div className="mt-3"><WatchSummary summary={data.watches} /></div>}
    <div className="mt-4 grid items-start gap-4 xl:grid-cols-[minmax(0,1.65fr)_minmax(0,1fr)]">
      {data.recent_recordings.length > 0 && (
      <Card className="min-w-0">
        <CardHeader className="flex-row flex-wrap items-center justify-between gap-2">
          <CardTitle>{t('dashboard.recent.title')}</CardTitle>
          <Link to="/recordings" className="text-xs font-medium text-primary">{t('dashboard.recent.open')} <ArrowRight className="inline h-3 w-3" /></Link>
        </CardHeader>
        <CardContent className="recent-recordings">
          {data.recent_recordings.length ? <table role="table" className="w-full table-fixed text-left text-sm" aria-label={t('dashboard.recent.title')}>
            <thead role="rowgroup">
              <tr role="row" className="border-b border-border text-[11px] text-muted-foreground">
                <th role="columnheader" scope="col" className="w-[17%] pb-2 font-medium">{t('dashboard.table.state')}</th>
                <th role="columnheader" scope="col" className="pb-2 font-medium">{t('dashboard.table.title')}</th>
                <th role="columnheader" scope="col" className="w-1/5 pb-2 font-medium">{t('dashboard.table.source')}</th>
                <th role="columnheader" scope="col" className="w-1/5 pb-2 text-right font-medium">{t('dashboard.table.started')}</th>
                <th role="columnheader" scope="col" className="w-[12%] pb-2 text-right font-medium">{t(data.recent_recordings.some(item => item.unit_kind) ? 'detail.units.mixedCount' : 'dashboard.table.segments')}</th>
              </tr>
            </thead>
            <tbody role="rowgroup">{data.recent_recordings.map(recording => {
              const adapter = adapterByID.get(recording.adapter_id ?? '')
              return <tr role="row" key={recording.id} className="border-b border-border/60 last:border-0">
                <td role="cell" className="recent-state py-3"><StatusBadge state={recording.state} /></td>
                <td role="cell" className="recent-title py-3 pr-2">
                  <RecordingTitle compact recordingId={recording.id} title={recording.title} preview={isArchiveOnly(recording.unit_kind) ? undefined : recording.preview} adapterId={recording.adapter_id} adapterName={recording.adapter?.name} adapter={adapter} />
                </td>
                <td role="cell" className="recent-source py-3">
                  <div className="flex min-w-0 items-center gap-2">
                    <AdapterMark adapter={adapter} adapterId={recording.adapter_id} name={recording.adapter?.name} size="xs" />
                    <span className="min-w-0">
                      <span className="block truncate text-xs">{adapter?.descriptor?.name ?? recording.adapter?.name ?? recording.adapter_id ?? '—'}</span>
                      <span className="block truncate text-[11px] text-muted-foreground">{recording.source?.channel_name || recording.source?.channel_id || resourceLabel(recording.resource)}</span>
                    </span>
                  </div>
                </td>
                <td role="cell" className="py-3 text-right text-xs text-muted-foreground">{formatDate(recording.started_at)}</td>
                <td role="cell" className="py-3 text-right tabular-nums [overflow-wrap:anywhere]">
                  <span aria-hidden className="recent-count-label hidden">{t('dashboard.table.segments')} </span>{recording.segment_count ?? 0}
                </td>
              </tr>
            })}</tbody>
          </table> : <EmptyState title={t('dashboard.empty.recordings')} />}
        </CardContent>
      </Card>
      )}
      <div className={data.recent_recordings.length ? 'min-w-0 space-y-4' : 'grid min-w-0 gap-4 xl:col-span-2 xl:grid-cols-2'}>
      <Card><CardHeader><CardTitle>{t('nav.storage')}</CardTitle></CardHeader><CardContent><div className="flex items-baseline justify-between"><span className="text-2xl font-semibold">{archive.value}</span><span className="text-xs text-muted-foreground">{t('settings.recordingMedia')}</span></div>
        {archive.kind === 'canonical' && <p className="mt-1 text-xs leading-5 text-muted-foreground">{t('settings.canonicalMediaHelp')}</p>}
        <div className="mt-4"><FilesystemCapacity daily known={data.capacity_known} total={data.filesystem_total_bytes} used={data.filesystem_used_bytes} available={data.filesystem_free_bytes} /></div>{(can('storage.read') || can('storage.manage')) && <Link to="/storage" className="mt-4 inline-block text-xs font-medium text-primary">{t('dashboard.storage.details')} <ArrowRight className="inline h-3 w-3" /></Link>}</CardContent></Card>
      {canCreate && <Card><CardHeader><CardTitle>{t('dashboard.adapters.title')}</CardTitle></CardHeader><CardContent className="space-y-3">{adapters.data?.length ? adapters.data.map(adapter => <Link key={adapter.status.id} to="/sources/$adapterId" params={{ adapterId: adapter.status.id }} search={{ tab: undefined }} className="flex min-w-0 items-center gap-3 rounded-md px-2 py-2 hover:bg-muted/60"><AdapterMark adapter={adapter} size="sm" /><span className="min-w-0 flex-1"><span className="block truncate text-sm font-medium">{adapter.descriptor?.name ?? adapter.status.name ?? adapter.status.id}</span><span className="block truncate text-xs text-muted-foreground">{adapter.status.id} · v{adapter.descriptor?.version ?? adapter.status.version ?? '—'}</span></span><StatusBadge state={adapter.status.state} /></Link>) : adapters.isLoading ? <LoadingState /> : <EmptyState title={t('dashboard.empty.plugins')} />}</CardContent></Card>}
      </div>
    </div>
    <details className="mt-4" open={Boolean(data.integrity.failed || data.integrity.degraded || data.interrupted_last_24h || data.adapters.failed)}>
      <summary className="mb-2 cursor-pointer text-sm font-medium">{t('quick.currentStatus')}</summary>
    <Card className="p-4">
      <div className="grid grid-cols-2 gap-4 xl:grid-cols-4">
        {primaryMetrics.map(([label, value, Icon, color]) => <div key={label} className="flex min-w-0 flex-col justify-between gap-1">
          <div className="flex items-start justify-between gap-2">
            <p className="text-xs text-muted-foreground">{label}</p>
            <Icon aria-hidden className={`mt-0.5 hidden h-4 w-4 shrink-0 min-[380px]:block ${color}`} />
          </div>
          <p className="text-xl font-semibold tracking-tight tabular-nums [overflow-wrap:anywhere] sm:text-2xl">{value}</p>
        </div>)}
      </div>
      <div className="mt-4 grid grid-cols-1 gap-x-5 gap-y-2 border-t border-border pt-3 min-[420px]:grid-cols-2 lg:grid-cols-4">
        {healthMetrics.map(([label, value]) => <div key={label} className="flex items-baseline justify-between gap-2">
          <span className="text-xs text-muted-foreground">{label}</span>
          <span className="shrink-0 text-sm font-semibold tabular-nums">{value}</span>
        </div>)}
      </div>
    </Card>
    </details>
  </div>
}

function ActiveRow({ recording, onStop, busy, adapter, canStop, showOrigin }: {
  recording: RecordingSummary; onStop: () => void; busy: boolean; canStop: boolean; showOrigin: boolean; adapter?: import('@/types/api').Adapter
}) {
  const { t } = useI18n()
  return <div className="flex min-w-0 flex-wrap items-center gap-3 rounded-md border border-border/70 p-3">
    <div className="hidden shrink-0 sm:block">
      <PreviewThumbnail recordingId={recording.id} summary={isArchiveOnly(recording.unit_kind) ? undefined : recording.preview} adapter={adapter} adapterId={recording.adapter_id} adapterName={recording.adapter?.name} className="w-20" />
    </div>
    <div className="min-w-0 flex-1 basis-44 space-y-1">
      <div className="flex flex-wrap items-center gap-2 text-xs text-muted-foreground">
        <StatusBadge state={recording.state} />
        {showOrigin && <span>{t(recording.watch_id ? 'nav.automation' : 'quick.manual')}</span>}
        <time dateTime={recording.started_at}>{formatDate(recording.started_at)}</time>
      </div>
      <Link to="/recordings/$recordingId" params={{ recordingId: recording.id }} className="block text-sm font-medium [overflow-wrap:anywhere] hover:text-primary" title={recording.title}>{recording.title || t('recordings.noTitle')}</Link>
      <p className="truncate text-xs text-muted-foreground">{[adapter?.descriptor?.name ?? recording.adapter?.name ?? recording.adapter_id,
        recording.source?.channel_name || recording.source?.channel_id || (recording.resource && resourceLabel(recording.resource))].filter(Boolean).join(' · ')}</p>
    </div>
    <div className="hidden shrink-0 text-right sm:block">
      <p className="text-sm tabular-nums">{recording.unit_kind && !recording.duration_seconds ? '—' : formatDuration(recording.duration_seconds)}</p>
      <p className="text-[11px] text-muted-foreground">{t(recording.unit_kind ? 'detail.units.countLabel' : 'timeline.segmentCount', { count: recording.segment_count ?? 0 })} · {t('recordings.gapsCount', { count: recording.gap_count ?? 0 })}</p>
    </div>
    {canStop && <Confirm trigger={<Button variant="outline" size="sm">{t('detail.stop')}</Button>} title={t('dashboard.empty.stopTitle')} description={t('dashboard.empty.stopDescription')} confirmLabel={t('detail.stop')} onConfirm={onStop} disabled={busy} />}
  </div>
}
