import { useContext, useMemo } from 'react'
import { useInfiniteQuery } from '@tanstack/react-query'
import { Link, useNavigate } from '@tanstack/react-router'
import { CalendarPlus, Video } from 'lucide-react'
import { recordingsAPI } from '@/api'
import { usePermissions } from '@/hooks/use-permissions'
import { useI18n } from '@/i18n/provider'
import { DraftContext } from '@/lib/source-draft'
import { acceptsSource, channelChoice, trustedSource } from '@/lib/source-links'
import { formatDate } from '@/lib/utils'
import type { Adapter, RecordingPage } from '@/types/api'
import { Button } from '@/components/ui/button'
import { Card } from '@/components/ui/card'

type Props = {
  channelKey: string
  activeKey?: string
  adapters?: Adapter[]
  onSelect: (key?: string) => void
  onClear: () => void
}

// Pages arrive newest first. The broadcast title comes from the source, not
// the user's recording label. Never group by title or by display name.
function summarize(pages: RecordingPage[], channelKey: string) {
  const groups = new Map<string, { count: number; title?: string; category?: string; started?: string }>()
  const origins = new Map<string, string>()
  const seen = new Set<string>()
  let channel: { adapter: string; id: string; name?: string } | undefined
  let partial = false
  for (const page of pages) {
    if (page.total_is_partial) partial = true
    for (const item of page.items) {
      const source = item.source
      if (!source || source.channel_key !== channelKey || seen.has(item.id)) continue
      seen.add(item.id)
      channel ??= { adapter: item.adapter_id, id: source.channel_id, name: source.channel_name }
      if (channel.adapter !== item.adapter_id || channel.id !== source.channel_id) {
        partial = true
        continue
      }
      if (item.watch_id && !origins.has(item.watch_id)) origins.set(item.watch_id, item.started_at)
      if (!source.broadcast_key) continue
      const group = groups.get(source.broadcast_key) ?? { count: 0 }
      group.count++
      group.title ||= source.title
      group.category ||= source.category
      group.started ||= source.started_at
      groups.set(source.broadcast_key, group)
    }
  }
  const ordered = [...groups].sort(([, a], [, b]) => (Date.parse(b.started ?? '') || 0) - (Date.parse(a.started ?? '') || 0))
  return { channel, groups: ordered, origins: [...origins], partial }
}

export function BroadcastGroups({ channelKey, activeKey, adapters, onSelect, onClear }: Props) {
  const { t } = useI18n()
  const { can } = usePermissions()
  const navigate = useNavigate()
  const { setDraft } = useContext(DraftContext)
  const records = useInfiniteQuery({
    queryKey: ['recordings', 'channel-broadcasts', channelKey],
    queryFn: ({ pageParam }) => recordingsAPI.list({ channel: channelKey, limit: 100, cursor: pageParam }),
    initialPageParam: undefined as string | undefined,
    getNextPageParam: page => page.next_cursor || undefined,
    staleTime: 10_000,
  })
  const { channel, groups, origins, partial } = useMemo(() => summarize(records.data?.pages ?? [], channelKey), [records.data, channelKey])
  const choice = channel && channelChoice(channel.adapter, channel.id)
  const matching = choice && adapters?.filter(a => a.status.id === choice.adapterId)
  const adapter = matching?.length === 1 && choice && acceptsSource(matching[0], choice) ? matching[0] : undefined
  const canWatch = can('watch.read') && can('watch.manage') && adapter?.descriptor?.capabilities?.includes('watch')
  const open = (destination: '/new' | '/watches/new') => {
    if (!choice || !adapter || !(destination === '/new' ? can('recording.create') : canWatch)) return
    setDraft({ destination, choice })
    void navigate({ to: destination })
  }
  return <Card className="mb-4 min-w-0 p-3 sm:p-4">
    <div className="flex flex-wrap items-center justify-between gap-2">
      <h3 className="text-sm font-semibold">{t('recordings.channels.broadcastsTitle')}</h3>
      <Button variant="ghost" size="sm" onClick={onClear}>{t('recordings.channels.clearSelection')}</Button>
    </div>
    {channel && <p className="break-all text-xs text-muted-foreground">{[channel.name, channel.adapter, channel.id].filter(Boolean).join(' · ')}</p>}
    {adapter && choice && (can('recording.create') || canWatch) && <div className="mt-3 flex flex-wrap gap-2">
      {can('recording.create') && <Button size="sm" variant="outline" onClick={() => open('/new')}><Video aria-hidden className="h-4 w-4" />{t('link.record', { name: choice.name })}</Button>}
      {canWatch && <Button size="sm" variant="outline" onClick={() => open('/watches/new')}><CalendarPlus aria-hidden className="h-4 w-4" />{t('link.watch')}</Button>}
      {!trustedSource(adapter) && <p className="w-full text-xs text-muted-foreground">{t('link.confirm', { name: choice.name })}</p>}
    </div>}
    {can('watch.read') && origins.length > 0 && <details className="mt-3 text-xs">
      <summary className="cursor-pointer font-medium">{t('recordings.channels.origins', { count: origins.length })}</summary>
      <ul className="mt-1 max-h-40 overflow-auto">{origins.map(([id, date]) => <li key={id}>
        <Link className="inline-block break-all py-2 text-primary hover:underline" to="/watches/$watchId" params={{ watchId: id }}>{formatDate(date)} · {id}</Link>
      </li>)}</ul>
    </details>}
    {records.isFetching && !records.isFetchingNextPage && records.data && <p role="status" className="mt-2 text-xs text-muted-foreground">{t('recordings.aggregating')}</p>}
    {partial && <p role="status" className="mt-3 text-xs text-amber-600 dark:text-amber-400">{t('recordings.partialResults')}</p>}
    {records.isLoading ? <p className="mt-3 text-xs text-muted-foreground">{t('recordings.channels.loading')}</p>
      : records.isError && !records.data ? <p role="status" className="mt-3 text-xs text-muted-foreground">{t('recordings.channels.broadcastsUnavailable')}</p>
        : groups.length ? <>
          <p className="mb-2 mt-3 text-xs text-muted-foreground">{t('recordings.channels.broadcastsHelp')}</p>
          <div className="flex gap-2 overflow-x-auto pb-1">{groups.map(([key, group]) =>
            <button key={key} type="button" aria-pressed={key === activeKey} onClick={() => onSelect(key === activeKey ? undefined : key)}
              className={`w-52 shrink-0 rounded-lg border px-3 py-2 text-left transition-colors ${key === activeKey ? 'border-primary bg-primary/5' : 'border-border hover:bg-muted/40'}`}>
              <span className="line-clamp-2 break-words text-xs font-semibold" title={group.title}>{group.title || group.category || t('recordings.channels.broadcast')}</span>
              {group.title && group.category && <span className="mt-1 block truncate text-[11px] text-muted-foreground">{group.category}</span>}
              <span className="mt-1 block text-[11px] text-muted-foreground">{group.started && formatDate(group.started) + ' · '}{t('recordings.channels.loadedRecordings', { count: group.count })}</span>
              <span className="mt-1 block truncate font-mono text-[10px] text-muted-foreground" title={key}>#{key.slice(0, 12)}</span>
            </button>)}
          </div>
        </> : <p className="mt-3 rounded-lg bg-muted/40 px-3 py-3 text-xs text-muted-foreground">{t('recordings.channels.broadcastsEmpty')}</p>}
    {records.isFetchNextPageError && <p className="mt-2 text-xs text-destructive" role="alert">{t('recordings.channels.broadcastsUnavailable')}</p>}
    {records.hasNextPage && <Button className="mt-2" variant="outline" size="sm" disabled={records.isFetchingNextPage} onClick={() => void records.fetchNextPage()}>{t('recordings.channels.loadMoreBroadcasts')}</Button>}
  </Card>
}
