import type { RecordingListItem } from '@/types/api'
import { listResourceLabel } from '@/lib/recordings'
import { useQuery } from '@tanstack/react-query'
import { adaptersQuery } from '@/api/queries'
import { AdapterMark } from '@/components/adapter/adapter-mark'
import { PreviewThumbnail } from '@/components/recording/previews'
import { Link } from '@tanstack/react-router'
import type { PreviewSummary } from '@/types/api'
import { useI18n } from '@/i18n/provider'

export function RecordingListIdentity({ item }: { item: RecordingListItem }) {
  const adapters = useQuery(adaptersQuery)
  const adapter = adapters.data?.find(candidate => candidate.status.id === item.adapter_id)
  const resource = item.source?.channel_name || listResourceLabel(item)
  return <div className="flex max-w-[200px] min-w-0 items-center gap-2"><AdapterMark adapter={adapter} adapterId={item.adapter_id} name={item.adapter_name} size="sm" /><span className="min-w-0"><span className="block truncate text-xs font-medium" title={item.adapter_name || item.adapter_id}>{item.adapter_name || item.adapter_id}</span><span className="mt-0.5 block truncate text-[10px] text-muted-foreground" title={resource}>{resource}</span></span></div>
}

export function RecordingTitle({ recordingId, title, preview, adapterId, adapterName, adapter, compact = false }: {
  recordingId: string; title?: string; preview?: PreviewSummary; adapterId?: string; adapterName?: string; adapter?: import('@/types/api').Adapter; compact?: boolean
}) {
  const { t } = useI18n()
  const adapters = useQuery({ ...adaptersQuery, enabled: !adapter })
  const currentAdapter = adapter ?? adapters.data?.find(candidate => candidate.status.id === adapterId)
  const displayTitle = title || t('recordings.noTitle')
  return <div className={`flex min-w-0 items-center ${compact ? 'gap-1.5' : 'gap-2.5'}`}>
    <PreviewThumbnail recordingId={recordingId} summary={preview} adapter={currentAdapter} adapterId={adapterId} adapterName={adapterName} className={compact ? 'w-12' : 'w-[76px]'} />
    <span className="min-w-0">
      <Link to="/recordings/$recordingId" params={{ recordingId }} className={`block font-medium hover:text-primary ${compact ? 'break-words text-xs leading-snug' : 'truncate'}`} style={compact ? { display: '-webkit-box', WebkitBoxOrient: 'vertical', WebkitLineClamp: 2, overflow: 'hidden' } : undefined} aria-label={`${displayTitle}, ${recordingId}`} title={`${displayTitle} · ${recordingId}`}>{displayTitle}</Link>
      <span className="mt-0.5 block truncate font-mono text-[10px] text-muted-foreground" aria-label={recordingId} title={recordingId}>{recordingId}</span>
    </span>
  </div>
}
