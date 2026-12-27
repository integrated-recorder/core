import { useState } from 'react'
import { useMutation, useQueryClient } from '@tanstack/react-query'
import { useNavigate } from '@tanstack/react-router'
import { BellPlus } from 'lucide-react'
import { adaptersAPI, watchesAPI } from '@/api'
import { APIError } from '@/api/client'
import { adaptersQuery } from '@/api/queries'
import { Button } from '@/components/ui/button'
import { useToast } from '@/components/ui/use-toast'
import { usePermissions } from '@/hooks/use-permissions'
import { useI18n } from '@/i18n/provider'
import type { useSourcePreview } from '@/hooks/use-source-preview'
import type { SourceChoice } from '@/lib/source-links'
import { canQuickStart, isOffline, needsSourceAccess } from '@/lib/quick-source'
import { invalidateWatchData } from '@/lib/watches'
import type { Adapter, PreviewMode } from '@/types/api'
import { ExistingRecording, RecordingName, RecordingOptions, StartRecording } from './recording-actions'

type Preview = ReturnType<typeof useSourcePreview>

async function recheck(adapter: Adapter, choice: SourceChoice, watch: boolean) {
  // A fresh adapter list is never a substitute for server-side schema,
  // permissions and generation checks. Refuse a changed destination.
  const matches = (await adaptersAPI.list()).filter(item => item.status.id === choice.adapterId)
  const current = matches[0]
  if (matches.length !== 1 || !canQuickStart(current, choice) ||
      current.status.generation !== adapter.status.generation || current.descriptor?.version !== adapter.descriptor?.version ||
      (watch && !current.descriptor?.capabilities?.includes('watch'))) {
    throw new APIError(409, 'Source changed', undefined, 'source_changed')
  }
}

export function EnableWatch({ adapter, choice, offline, details, disabled, onBusy }: {
  adapter: Adapter; choice: SourceChoice; offline: boolean; details: () => void; disabled?: boolean; onBusy?: (value: boolean) => void
}) {
  const { can } = usePermissions()
  const { t } = useI18n()
  const client = useQueryClient()
  const navigate = useNavigate()
  const { toast } = useToast()
  const create = useMutation({
    mutationFn: async () => {
      await recheck(adapter, choice, true)
      return watchesAPI.create({ adapter_id: choice.adapterId, input: { [choice.field]: choice.value },
        input_secrets: {}, preview_mode: 'segment', check_interval_seconds: 10 })
    },
    gcTime: 0, retry: false,
    onMutate: () => onBusy?.(true),
    onSettled: () => onBusy?.(false),
    onSuccess: async watch => {
      toast(t('watch.new.created'))
      void invalidateWatchData(client, watch.id)
      await navigate({ to: '/watches/$watchId', params: { watchId: watch.id } })
    },
    onError: () => { void client.invalidateQueries({ queryKey: adaptersQuery.queryKey }) },
  })
  if (!can('watch.read') || !can('watch.manage') || !adapter.descriptor?.capabilities?.includes('watch')) return null
  return <div className="space-y-1.5">
    <p className="text-sm">{t(offline ? 'quick.offlineHint' : 'quick.autoNote')}</p>
    <p className="text-xs text-muted-foreground">{t('watch.form.settingsSummary', { seconds: 10, preview: t('watch.page.previewOn') })}</p>
    <div className="flex flex-wrap items-center gap-2">
      <Button type="button" variant={offline ? 'default' : 'outline'} onClick={() => create.mutate()} disabled={disabled || create.isPending}>
        <BellPlus aria-hidden className="h-4 w-4" />{t(create.isPending ? 'common.loading' : offline ? 'quick.offline' : 'watch.new.create')}
      </Button>
      <Button variant="link" type="button" size="sm" className="px-1" onClick={details} disabled={disabled || create.isPending}>{t('quick.watchSettings')}</Button>
    </div>
    {create.isError && <p role="alert" className="text-sm text-destructive">{t(create.error instanceof APIError && create.error.errorCode === 'source_changed' ? 'quick.confirmChanged' : 'watch.new.retry')}</p>}
  </div>
}

export function QuickSource({ adapter, choice, mode, preview, choose, setBusy }: {
  adapter: Adapter; choice: SourceChoice; mode: 'dashboard' | 'record' | 'watch'
  preview: Preview; choose: (watch: boolean) => void; setBusy: (value: boolean) => void
}) {
  const [title, setTitle] = useState('')
  const [previewMode, setPreviewMode] = useState<PreviewMode>('segment')
  const [starting, setStarting] = useState(false)
  const [watching, setWatching] = useState(false)
  const { t } = useI18n()
  const { can } = usePermissions()
  const offline = isOffline(preview)
  if (preview.loading || needsSourceAccess(preview.error)) return null
  if (!offline && (preview.error || (preview.enabled && !preview.observation))) {
    return <Button variant="outline" type="button" onClick={() => choose(mode === 'watch')}>{t('link.continue', { name: choice.name })}</Button>
  }
  const match = can('recording.read') && preview.observation?.active_recording
  const duplicate = match && match.confidence === 'broadcast'
  return <div className="mt-2 space-y-3">
    {mode !== 'watch' && !offline && <>
      <RecordingName value={title} onChange={setTitle} />
      <StartRecording observation={preview.observation} blocked={watching}
        beforeStart={() => recheck(adapter, choice, false)}
        onBusy={busy => { setStarting(busy); setBusy(busy) }}
        body={() => ({ adapter_id: choice.adapterId, input: { [choice.field]: choice.value }, title: title.trim() || undefined, preview_mode: previewMode })} />
      <RecordingOptions mode={previewMode} onChange={setPreviewMode} version={adapter.descriptor?.version} formats={adapter.descriptor?.media_types} />
    </>}
    {mode === 'watch' && match && <><ExistingRecording match={match} />{duplicate && <p className="text-sm">{t('quick.autoduplicate')}</p>}</>}
    {(mode === 'watch' || !duplicate) && can('watch.read') && can('watch.manage') && adapter.descriptor?.capabilities?.includes('watch') &&
      <div className={mode !== 'watch' && !offline ? 'border-t border-border pt-3' : ''}>
        <EnableWatch adapter={adapter} choice={choice} offline={offline} disabled={starting}
          onBusy={busy => { setWatching(busy); setBusy(busy) }} details={() => choose(true)} />
      </div>}
  </div>
}
