import type { Adapter, WatchView } from '@/types/api'

// displayName must come from the public source projection or a verified preview.
// Never use watch input, URLs or the fixed recording title as a channel label.
export function watchChannelName({ adapterId, adapterName, displayName, ruleId }: {
  adapterId: string; adapterName?: string; displayName?: string; ruleId?: string
}) {
  const name = displayName?.trim()
  if (name && name.length <= 512 && !/:\/\/|\p{Cc}|[\u202a-\u202e\u2066-\u2069]/u.test(name)) return name
  const source = adapterName?.trim() || adapterId
  return ruleId ? `${source} · #${ruleId}` : source
}

// Expand prefixes when two rules share the same visible prefix.
export function watchRuleLabels(ids: readonly string[]) {
  const unique = [...new Set(ids)]
  const counts = new Map<string, number>()
  for (const id of unique) {
    for (let length = Math.min(8, id.length); length <= id.length; length++) {
      const prefix = id.slice(0, length)
      counts.set(prefix, (counts.get(prefix) ?? 0) + 1)
    }
  }
  return new Map(unique.map(id => {
    let length = Math.min(8, id.length)
    while (length < id.length && (counts.get(id.slice(0, length)) ?? 0) > 1) length++
    return [id, id.slice(0, length)] as const
  }))
}

export function watchDisplayName(watch: WatchView, adapter?: Adapter, ruleLabel?: string) {
  return watchChannelName({
    adapterId: watch.adapter_id, adapterName: adapter?.descriptor?.name || watch.adapter_name,
    displayName: watch.channel_name, ruleId: ruleLabel ?? watch.id.slice(0, 8),
  })
}
