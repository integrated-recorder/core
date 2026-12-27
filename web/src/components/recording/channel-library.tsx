import { useState } from 'react'
import { useInfiniteQuery } from '@tanstack/react-query'
import { Radio, Search, Users, Video } from 'lucide-react'
import { channelsAPI } from '@/api/channels'
import { useDebouncedValue } from '@/hooks/use-debounced-value'
import { formatBytes, formatDate } from '@/lib/utils'
import { useI18n } from '@/i18n/provider'
import { Badge } from '@/components/ui/badge'
import { Card } from '@/components/ui/card'
import { Input } from '@/components/ui/input'
import { Button } from '@/components/ui/button'
import type { RecordingChannel } from '@/types/api'

export function ChannelLibrary({ activeKey, onSelect, compact = false }: { compact?: boolean; activeKey?: string; onSelect: (channel?: RecordingChannel) => void }) {
  const { t } = useI18n()
  const [search, setSearch] = useState('')
  const [rememberedChannel, setRememberedChannel] = useState<RecordingChannel>()
  const q = useDebouncedValue(search, 250)
  const channels = useInfiniteQuery({ queryKey: ['recording-channels', q], queryFn: ({ pageParam }) => channelsAPI.list({ q: q || undefined, limit: 100, cursor: pageParam }), initialPageParam: undefined as string | undefined, getNextPageParam: page => page.next_cursor, staleTime: 15_000 })
  const pages = channels.data?.pages ?? []
  const items = pages.flatMap(page => page.items)
  const summary = pages[0]
  const activeChannel = items.find(channel => channel.channel_key === activeKey) ?? (rememberedChannel?.channel_key === activeKey ? rememberedChannel : undefined)
  const selectChannel = (channel?: RecordingChannel) => {
    if (channel) setRememberedChannel(channel)
    onSelect(channel)
  }
  if (compact) return <div className="mb-3 min-w-0">
    <div className="flex items-center gap-2 overflow-x-auto pb-1" role="group" aria-label={t('recordings.channels.listLabel')}>
      <button type="button" aria-pressed={!activeKey} onClick={() => selectChannel(undefined)} className={`shrink-0 rounded-full border px-3 py-1 text-xs ${!activeKey ? 'border-primary bg-primary/10 font-semibold' : 'border-border'}`}>{t('recordings.channels.allChannels')}</button>
      {items.map(channel => <button key={channel.channel_key} type="button" aria-pressed={channel.channel_key === activeKey} onClick={() => selectChannel(channel)}
        title={`${channel.channel_name || channel.channel_id} · ${channel.channel_id}`}
        className={`shrink-0 rounded-full border px-3 py-1 text-xs ${channel.channel_key === activeKey ? 'border-primary bg-primary/10 font-semibold' : 'border-border'}`}>
        {channel.channel_name || channel.channel_id} · {channels.isFetching && !channels.isFetchingNextPage ? t('recordings.aggregating') : t('recordings.channels.recordingMany', { count: channel.recording_count })}
      </button>)}
    </div>
    {channels.isLoading && <p role="status" className="text-xs text-muted-foreground">{t('recordings.channels.loading')}</p>}
    {channels.error && <p role="alert" className="text-xs text-destructive">{t('recordings.channels.unavailable')}</p>}
    {summary?.total_is_partial && <p role="status" className="text-xs text-amber-700">{t('recordings.partialResults')}</p>}
    <details className="mt-1 text-xs">
      <summary className="cursor-pointer font-medium text-muted-foreground">{t('recordings.channels.title')}</summary>
      <div className="mt-2 flex flex-wrap items-center gap-2">
        <Input value={search} onChange={event => setSearch(event.target.value)} placeholder={t('recordings.channels.search')} aria-label={t('recordings.channels.search')} className="max-w-xs" />
        {channels.hasNextPage && <Button variant="outline" size="sm" disabled={channels.isFetchingNextPage} onClick={() => void channels.fetchNextPage()}>{t('recordings.channels.loadMore')}</Button>}
      </div>
      {summary?.unclassified_count ? <p className="mt-2 text-muted-foreground">{t('recordings.channels.unclassified', { count: summary.unclassified_count })}</p> : null}
    </details>
  </div>
  return <Card className="mb-4 overflow-hidden">
    <div className="flex flex-col gap-3 border-b border-border px-4 py-4 sm:flex-row sm:items-center sm:justify-between">
      <div className="flex items-start gap-3"><div className="rounded-xl bg-primary/10 p-2.5 text-primary"><Radio className="h-5 w-5" /></div><div><h2 className="text-sm font-semibold">{t('recordings.channels.title')}</h2><p className="mt-1 max-w-2xl text-xs text-muted-foreground">{t('recordings.channels.help')}</p></div></div>
      <div className="relative w-full sm:w-64"><Search className="absolute left-3 top-1/2 h-4 w-4 -translate-y-1/2 text-muted-foreground" /><Input value={search} onChange={event => setSearch(event.target.value)} placeholder={t('recordings.channels.search')} aria-label={t('recordings.channels.search')} className="pl-9" /></div>
    </div>
    {activeKey && <div aria-live="polite" className="flex min-w-0 flex-wrap items-center gap-x-2 gap-y-1 border-b border-border px-4 py-2 text-xs"><Badge tone="blue">{t('recordings.channels.selected')}</Badge><span className="min-w-0 flex-1 truncate font-medium" title={activeChannel?.channel_name || activeKey}>{activeChannel?.channel_name || activeKey}</span>{activeChannel && <span className="min-w-0 break-words text-muted-foreground">{t(activeChannel.recording_count === 1 ? 'recordings.channels.recordingOne' : 'recordings.channels.recordingMany', { count: activeChannel.recording_count })}{activeChannel.broadcast_count > 0 && ` · ${t(activeChannel.broadcast_count === 1 ? 'recordings.channels.broadcastOne' : 'recordings.channels.broadcastMany', { count: activeChannel.broadcast_count })}`}</span>}</div>}
    <div className="grid gap-2 p-3 sm:grid-cols-2 xl:grid-cols-4">
      <button type="button" onClick={() => selectChannel(undefined)} aria-pressed={!activeKey} className={`min-w-0 rounded-xl border p-2.5 text-left transition-colors ${!activeKey ? 'border-primary bg-primary/5 ring-1 ring-primary/20' : 'border-border hover:bg-muted/40'}`}>
        <span className="flex min-w-0 flex-wrap items-center justify-between gap-x-2 gap-y-1"><span className="min-w-0 flex-1 truncate text-sm font-semibold" title={t('recordings.channels.allChannels')}>{t('recordings.channels.allChannels')}</span>{!activeKey && <Badge tone="blue" className="max-w-full whitespace-normal break-words">{t('recordings.channels.selected')}</Badge>}</span>
        <span className="mt-2 block break-words text-xs text-muted-foreground">{t('recordings.channels.allSummary', { count: summary?.total ?? '—' })}</span>
        {summary?.unclassified_count !== 0 && <span className="mt-1 block break-words text-xs text-muted-foreground">{t('recordings.channels.unclassified', { count: summary?.unclassified_count ?? '—' })}</span>}
        {summary?.total_is_partial && <span className="mt-1 block text-[10px] text-amber-700">{t('recordings.channels.partial')}</span>}
      </button>
      <div role="region" aria-label={t('recordings.channels.listLabel')} tabIndex={0} className="grid max-h-40 min-w-0 grid-cols-1 gap-2 overflow-y-auto overscroll-contain p-1 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring sm:col-span-2 sm:max-h-72 sm:grid-cols-2 xl:col-span-3 xl:grid-cols-3">
        {items.map(channel => <ChannelCard key={channel.channel_key} channel={channel} selected={channel.channel_key === activeKey} onClick={() => selectChannel(channel)} />)}
        {channels.isLoading && <div role="status" className="rounded-xl border border-dashed border-border p-4 text-xs text-muted-foreground">{t('recordings.channels.loading')}</div>}
        {channels.error && <div role="status" className="rounded-xl border border-dashed border-border p-4 text-xs text-muted-foreground">{t('recordings.channels.unavailable')}</div>}
        {!channels.isLoading && !channels.error && !items.length && <div role="status" className="rounded-xl border border-dashed border-border p-4 text-xs text-muted-foreground">{t('recordings.channels.empty')}</div>}
        {channels.hasNextPage && <div className="flex items-center justify-center"><Button variant="outline" size="sm" disabled={channels.isFetchingNextPage} onClick={() => void channels.fetchNextPage()}>{channels.isFetchingNextPage ? t('recordings.channels.loading') : t('recordings.channels.loadMore')}</Button></div>}
      </div>
    </div>
  </Card>
}

function ChannelCard({ channel, selected, onClick }: { channel: RecordingChannel; selected: boolean; onClick: () => void }) {
  const { t } = useI18n()
  return <button type="button" onClick={onClick} aria-pressed={selected} title={`${channel.channel_name || channel.channel_id} · ${channel.channel_id}`} className={`group min-w-0 rounded-xl border p-2.5 text-left transition-colors ${selected ? 'border-primary bg-primary/5 ring-1 ring-primary/20' : 'border-border hover:border-primary/40 hover:bg-muted/40'}`}>
    <span className="flex min-w-0 flex-wrap items-start justify-between gap-x-2 gap-y-1"><span className="min-w-0 flex-1"><span className="block truncate text-sm font-semibold" title={channel.channel_name || channel.channel_id}>{channel.channel_name || channel.channel_id}</span><span className="mt-1 block truncate font-mono text-[10px] text-muted-foreground" title={`${channel.adapter_id} · ${channel.channel_id}`}>{channel.adapter_id} · {channel.channel_id}</span></span>{selected && <Badge tone="blue" className="max-w-full whitespace-normal break-words">{t('recordings.channels.selected')}</Badge>}</span>
    <span className="mt-2 grid min-w-0 grid-cols-2 gap-x-2 gap-y-1 text-[11px] text-muted-foreground"><span className="flex min-w-0 items-start gap-1 break-words"><Video className="mt-0.5 h-3.5 w-3.5 shrink-0" />{t(channel.recording_count === 1 ? 'recordings.channels.recordingOne' : 'recordings.channels.recordingMany', { count: channel.recording_count })}</span>{channel.broadcast_count > 0 && <span className="flex min-w-0 items-start gap-1 break-words"><Users className="mt-0.5 h-3.5 w-3.5 shrink-0" />{t(channel.broadcast_count === 1 ? 'recordings.channels.broadcastOne' : 'recordings.channels.broadcastMany', { count: channel.broadcast_count })}</span>}<span className="min-w-0 break-words">{formatBytes(channel.media_payload_size_bytes)}</span><span className="min-w-0 break-words">{formatDate(channel.last_started_at)}</span></span>
    {channel.partial && <span className="mt-2 block"><Badge tone="amber">{t('recordings.channels.partial')}</Badge></span>}
  </button>
}
