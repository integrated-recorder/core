import { useContext, useId, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { useNavigate } from '@tanstack/react-router'
import { RefreshCw, Search } from 'lucide-react'
import { adaptersAPI } from '@/api'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { usePermissions } from '@/hooks/use-permissions'
import { useI18n } from '@/i18n/provider'
import { DraftContext } from '@/lib/source-draft'
import { channelChoice, trustedSource, type SourceChoice } from '@/lib/source-links'
import type { Adapter } from '@/types/api'

// A flat, bounded sample supplies an editable input. It must never switch the
// configuration scope, carry query parameters, or attach a stale resource.
export function PublicChannels({ adapter, limit, onSelect }: {
  adapter: Adapter; limit: number; onSelect?: (choice: SourceChoice) => void
}) {
  const { t } = useI18n()
  const id = useId()
  const [filter, setFilter] = useState('')
  const trusted = trustedSource(adapter)
  const { status, descriptor } = adapter
  const query = useQuery({
    queryKey: ['adapter', status.id, 'public-channels', status.generation, descriptor?.version, trusted, limit],
    queryFn: () => adaptersAPI.resources(status.id, { resource_type: 'channel', limit }),
    enabled: trusted,
    refetchOnWindowFocus: false,
    retry: false,
    gcTime: 0,
  })
  const seen = new Set<string>()
  const term = filter.trim().toLowerCase()
  const entries = (query.data?.items ?? []).slice(0, limit).flatMap(item => {
    if (item.resource_type !== 'channel' || item.parent || typeof item.resource_id !== 'string') return []
    const choice = channelChoice(status.id, item.resource_id)
    if (!choice || seen.has(choice.value)) return []
    seen.add(choice.value)
    const label = typeof item.display_name === 'string' ? item.display_name.trim() : ''
    if (term && !label.toLowerCase().includes(term) && !choice.value.toLowerCase().includes(term)) return []
    return [{ choice, label }]
  })
  return <section aria-labelledby={id} className="min-w-0 space-y-3">
    <div className="flex flex-wrap items-center justify-between gap-2">
      <h3 className="text-sm font-semibold" id={id}>{t('channels.public')}</h3>
      <Button type="button" variant="outline" size="sm" disabled={query.isFetching} onClick={() => void query.refetch()}>
        <RefreshCw aria-hidden className={query.isFetching ? 'h-4 w-4 animate-spin motion-reduce:animate-none' : 'h-4 w-4'} />
        {t(query.isError ? 'common.retry' : !trusted && !query.data ? 'channels.load' : 'channels.refresh')}
      </Button>
    </div>
    <p className="text-xs leading-5 text-muted-foreground">{t('channels.scope', { limit })}</p>
    {!trusted && <p className="text-xs leading-5">{t('link.confirm', { name: descriptor?.name ?? status.id })}</p>}
    {query.data && <div className="relative">
      <Search aria-hidden className="absolute left-3 top-2.5 h-4 w-4 text-muted-foreground" />
      <Input type="search" maxLength={128} className="pl-9" aria-label={t('channels.filter')} placeholder={t('channels.filter')}
        value={filter} onChange={event => setFilter(event.target.value)}
        onKeyDown={event => { if (event.key === 'Enter') event.preventDefault() }} />
    </div>}
    <div role="status" className="text-sm text-muted-foreground">
      {query.isError ? t('channels.error') : query.isFetching ? t('common.loading') :
        query.data && !entries.length ? t(term ? 'channels.noMatch' : 'channels.empty') : null}
    </div>
    {!!entries.length && <ul aria-label={t('channels.public')} tabIndex={0} className="max-h-[min(55dvh,32rem)] divide-y divide-border overflow-auto rounded-lg border border-border">
      {entries.map(({ choice, label }) => <li key={choice.value} className="flex flex-wrap items-center gap-2 p-3">
        <div className="min-w-0 flex-[1_1_14rem]">
          {label && <p className="line-clamp-2 text-sm font-medium [overflow-wrap:anywhere]" dir="auto">{label}</p>}
          <span className="block text-balance break-all font-mono text-xs tracking-tight text-muted-foreground">{choice.value}</span>
        </div>
        {onSelect ? <Button type="button" variant="secondary" size="sm" onClick={() => onSelect(choice)}>
          {t('wizard.resource.choose')}<span className="sr-only"> {label || choice.value}</span></Button>
          : <ChannelActions choice={choice} watchable={!!descriptor?.capabilities?.includes('watch')} />}
      </li>)}
    </ul>}
  </section>
}

function ChannelActions({ choice, watchable }: { choice: SourceChoice; watchable: boolean }) {
  const { can } = usePermissions()
  const { t } = useI18n()
  const { setDraft } = useContext(DraftContext)
  const navigate = useNavigate()
  const open = (destination: '/new' | '/watches/new') => {
    setDraft({ destination, choice })
    void navigate({ to: destination })
  }
  return <>
    {can('recording.create') && <Button type="button" variant="secondary" size="sm" onClick={() => open('/new')}>{t('link.record', { name: choice.name })}</Button>}
    {watchable && can('watch.manage') && can('watch.read') && <Button type="button" variant="outline" size="sm" onClick={() => open('/watches/new')}>{t('link.watch')}</Button>}
  </>
}
