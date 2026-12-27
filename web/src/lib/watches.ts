import type { Adapter, WatchEvent, WatchView } from '@/types/api'
import type { QueryClient } from '@tanstack/react-query'
import { dashboardQuery, qk } from '@/api/queries'
import { translate, type ResolvedLocale, type TranslationKey } from '@/i18n/catalog'

export function watchCapableAdapters(adapters: readonly Adapter[] | undefined): Adapter[] {
  return (adapters ?? []).filter(adapter => adapter.status.state === 'ready' && adapter.descriptor?.capabilities?.includes('watch'))
}

const eventLabels: Record<string, TranslationKey> = {
  watch_created: 'watch.event.created', watch_updated: 'watch.event.updated', watch_enabled: 'watch.event.enabled', watch_disabled: 'watch.event.disabled',
  live_detected: 'watch.event.liveDetected', recording_started: 'watch.event.recordingStarted', recording_ended: 'watch.event.recordingEnded',
  check_failed: 'watch.event.checkFailed', attention_required: 'watch.event.attention', watch_deleted: 'watch.event.deleted', manual_watch_check: 'watch.event.manualCheck',
}

export function watchEventLabel(event: WatchEvent, locale: ResolvedLocale = 'ko-KR'): string {
  return translate(locale, Object.prototype.hasOwnProperty.call(eventLabels, event.type) ? eventLabels[event.type] : 'watch.event.changed')
}

export function sourceHint(adapterId: string | undefined, code: string | undefined, locale: ResolvedLocale) {
  if (code === 'not_live') return translate(locale, 'source.offline')
  if (adapterId !== 'chzzk') return
  switch (code) {
    case 'authentication_required': return translate(locale, 'source.naverLogin')
    case 'configuration_required': return translate(locale, 'source.naverRenew')
    case 'interaction_required': return translate(locale, 'source.naverAge')
  }
}

// The stored link can outlive an Engine read. Never infer a live capture
// from the presence of a recording ID alone.
export function watchDisplayState(watch: Pick<WatchView, 'state' | 'current_recording_state'>) {
  return watch.state === 'recording' ? watch.current_recording_state ?? 'unknown' : watch.state
}

export function watchErrorLabel(code?: string, locale: ResolvedLocale = 'ko-KR', adapterId?: string, state?: string): string | undefined {
  if (!code) return state === 'attention_required' ? translate(locale, 'watch.error.attentionRequired') : undefined
  const labels: Record<string, TranslationKey> = {
    adapter_unavailable: 'watch.error.adapterUnavailable', adapter_disabled: 'watch.error.adapterDisabled',
    adapter_restarting: 'watch.error.adapterRestarting', adapter_timeout: 'watch.error.adapterTimeout',
    authentication_required: 'watch.error.authenticationRequired', interaction_required: 'watch.error.interactionRequired',
    configuration_required: 'watch.error.configurationRequired',
    check_failed: 'watch.error.checkFailed', invalid_response: 'watch.error.invalidResponse', resolve_failed: 'watch.error.resolveFailed',
    resolve_unavailable: 'watch.error.resolveFailed', start_failed: 'watch.error.startFailed',
    storage_failed: 'watch.error.storageFailed', start_recovery_ambiguous: 'watch.error.startRecoveryAmbiguous',
  }
  return sourceHint(adapterId, code, locale) ?? translate(locale, Object.prototype.hasOwnProperty.call(labels, code) ? labels[code] : 'watch.error.unknown')
}

export async function invalidateWatchData(client: QueryClient, id?: string) {
  await Promise.all([
    client.invalidateQueries({ queryKey: qk.watches }),
    client.invalidateQueries({ queryKey: dashboardQuery.queryKey }),
    ...(id ? [client.invalidateQueries({ queryKey: qk.watch(id) })] : []),
  ])
}
