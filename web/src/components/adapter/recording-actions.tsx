import { useState } from 'react'
import { Link, useNavigate } from '@tanstack/react-router'
import { useMutation, useQueryClient } from '@tanstack/react-query'
import { ArrowRight, Video } from 'lucide-react'
import { recordingsAPI } from '@/api'
import { APIError } from '@/api/client'
import { qk } from '@/api/queries'
import { Button } from '@/components/ui/button'
import { buttonClasses } from '@/components/ui/button-classes'
import { Input } from '@/components/ui/input'
import { useToast } from '@/components/ui/use-toast'
import { usePermissions } from '@/hooks/use-permissions'
import type { SourceObservation } from '@/hooks/use-source-preview'
import { useI18n } from '@/i18n/provider'
import { errorMessage } from '@/lib/errors'
import { invalidateRecordingViews } from '@/lib/recording-queries'
import { sourceHint } from '@/lib/watches'
import type { PreviewMode } from '@/types/api'

export function RecordingName({ value, onChange }: { value: string; onChange: (value: string) => void }) {
  const { t } = useI18n()
  const [custom, setCustom] = useState(Boolean(value))
  return <div className="space-y-2 text-sm">
    {custom && <label className="block space-y-1.5">
      <span className="font-medium">{t('wizard.recordingTitle')} ({t('wizard.optional')})</span>
      <Input value={value} onChange={event => onChange(event.target.value)} maxLength={256}
        autoComplete="off" placeholder={t('quick.title')} />
    </label>}
    <div className="flex flex-wrap items-center justify-between gap-x-3 gap-y-1">
      {!value.trim() && <span className="text-xs leading-5 text-muted-foreground">{t('quick.title')}</span>}
      <button type="button" className="min-h-8 text-xs font-medium text-primary hover:underline" onClick={() => {
        if (custom) onChange('')
        setCustom(!custom)
      }}>{t(custom ? 'quick.clear' : 'quick.custom')}</button>
    </div>
  </div>
}

export function RecordingOptions({ mode, onChange, version, formats, previewAvailable = true }: {
  mode: PreviewMode; onChange: (next: PreviewMode) => void; version?: string; formats?: string[]; previewAvailable?: boolean
}) {
  const { t } = useI18n()
  return <details className="text-sm">
    <summary className="cursor-pointer py-2 font-medium">{t('quick.technical')}</summary>
    <div className="space-y-2 rounded-md bg-muted/40 p-3">
      {previewAvailable && <label className="flex cursor-pointer items-start gap-2">
        <input type="checkbox" className="mt-0.5 h-4 w-4 shrink-0 accent-primary" checked={mode === 'segment'}
          onChange={event => onChange(event.target.checked ? 'segment' : 'disabled')} />
        <span>{t('wizard.preview')}<span className="mt-1 block text-xs text-muted-foreground">{t('wizard.previewHelp')}</span></span>
      </label>}
      <p className="text-xs text-muted-foreground">{t('quick.fallback')}</p>
      {(version || formats?.length) && <p className="break-words text-xs text-muted-foreground">{[version, formats?.join(', ')].filter(Boolean).join(' · ')}</p>}
    </div>
  </details>
}

export function ExistingRecording({ match }: { match: NonNullable<SourceObservation['active_recording']> }) {
  const { t } = useI18n()
  return <div role="status" className="flex flex-wrap items-center justify-between gap-2 rounded-md border border-primary/30 bg-primary/5 p-3 text-sm">
    <span>{t(match.confidence === 'broadcast' ? 'quick.active' : 'quick.possible')}</span>
    <Link to="/recordings/$recordingId" params={{ recordingId: match.id }} className={buttonClasses({ size: 'sm', variant: match.confidence === 'broadcast' ? 'default' : 'outline' })}>
      {t('quick.existing')}<ArrowRight className="h-4 w-4" aria-hidden />
    </Link>
  </div>
}

type StartBody = Parameters<typeof recordingsAPI.start>[0]
export function StartRecording({ body, observation, blocked, beforeStart, onAccepted, onBusy, interactive }: {
  body: () => StartBody; observation?: SourceObservation; blocked?: boolean
  interactive?: boolean
  beforeStart?: () => Promise<void>; onAccepted?: () => void; onBusy?: (value: boolean) => void
}) {
  const { t, locale } = useI18n()
  const { can } = usePermissions()
  const client = useQueryClient()
  const navigate = useNavigate()
  const { toast } = useToast()
  // Only the explicit separate-recording choice is a mutation variable.
  // Input secrets and signed media URLs must not enter query/mutation keys.
  const start = useMutation({
    mutationFn: async (separate: boolean) => {
      const request = body()
      await beforeStart?.()
      return recordingsAPI.start({ ...request, check_active: !separate && can('recording.read') ? true : undefined })
    }, retry: false, gcTime: 0,
    onMutate: () => onBusy?.(true),
    onSettled: () => onBusy?.(false),
    onSuccess: async result => {
      onAccepted?.()
      if ('workflow_id' in result) {
        toast(t('wizard.toast.needsInput'))
        void client.invalidateQueries({ queryKey: qk.workflows })
        await navigate({ to: '/workflows/$workflowId', params: { workflowId: result.workflow_id } })
      } else {
        toast(t('wizard.toast.started'))
        void invalidateRecordingViews(client, result.id)
        await navigate(can('recording.read') ? { to: '/recordings/$recordingId', params: { recordingId: result.id } } : { to: '/new' })
      }
    },
  })
  const failure = start.error
  const code = failure instanceof APIError && failure.errorCode?.startsWith('source_') ? failure.errorCode.slice(7) : undefined
  const conflict = failure instanceof APIError && failure.recordingID
  const match = can('recording.read') ? (conflict ? { id: conflict, confidence: 'broadcast' as const } : observation?.active_recording) : undefined
  const separate = match?.confidence === 'broadcast'
  return <div className="space-y-2">
    {match && <ExistingRecording match={match} />}
    {observation?.active_check_unavailable && <p role="status" className="text-xs text-amber-700 dark:text-amber-300">{t('quick.activeUnavailable')}</p>}
    <Button type="button" variant={separate ? 'outline' : 'default'} className="max-w-full" onClick={() => start.mutate(separate)}
      disabled={blocked || start.isPending || !can('recording.create')}>
      <Video aria-hidden className="h-4 w-4" />{t(start.isPending ? 'common.loading' : separate ? 'quick.separate' : 'wizard.start')}
    </Button>
    {interactive && !match && can('recording.read') && can('recording.create') && <details>
      <summary className="cursor-pointer text-xs text-muted-foreground">{t('quick.duplicateOptions')}</summary>
      <Button type="button" variant="outline" size="sm" className="mt-2" disabled={blocked || start.isPending}
        onClick={() => start.mutate(true)}>{t('quick.separate')}</Button>
    </details>}
    {failure && !conflict && <p role="alert" className="text-sm text-destructive">
      {code === 'busy' ? t('link.busy') : code === 'inventory_unavailable' ? t('quick.activeUnavailable')
        : code === 'changed' ? t('quick.confirmChanged') : sourceHint(body().adapter_id, code, locale) ?? errorMessage(failure)}
    </p>}
  </div>
}
