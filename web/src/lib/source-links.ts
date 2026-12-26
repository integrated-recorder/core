import type { Adapter } from '@/types/api'

// URL recognition is local. Only reviewed templates may propose a destination.
// Never evaluate an adapter-supplied regular expression, follow a redirect,
// infer an arbitrary Owncast instance, or probe a user-entered host here.
type InputProfile = {
  adapterId: string
  name: string
  field: string
  hosts: readonly string[]
  channel?: RegExp
  publicSampleLimit?: number
  parse: (path: string, query: string | undefined, host: string) => string | undefined
}

const chzzkId = /^[0-9a-fA-F]{32}$/
const profiles: InputProfile[] = [
  {
    adapterId: 'chzzk', name: 'CHZZK', field: 'channel', hosts: ['chzzk.naver.com', 'm.chzzk.naver.com'], channel: chzzkId, publicSampleLimit: 20,
    parse: (path, query) => {
      const live = /^\/(?:live\/)?([a-fA-F0-9]{32})\/?$/.exec(path)
      if (live && (query === undefined || query === 'share=1' || query === 'from=share')) return live[1].toLowerCase()
      const videos = /^\/([a-fA-F0-9]{32})\/videos\/?$/.exec(path)
      if (!videos) return
      if (query !== undefined) {
        const params = query.split('&')
        if (params.length !== 3 || !params.includes('videoType=') || !params.includes('sortType=LATEST') || !params.some(v => /^page=(?:[1-9][0-9]{0,3}|10000)$/.test(v))) return
      }
      return videos[1].toLowerCase()
    },
  },
  {
    adapterId: 'soop', name: 'SOOP', field: 'channel', hosts: ['play.sooplive.com', 'play.sooplive.co.kr', 'play.afreecatv.com'], channel: /^[A-Za-z0-9_][A-Za-z0-9_.-]{0,63}$/,
    parse: (path, query, host) => {
      if (query !== undefined) return
      const match = /^\/([A-Za-z0-9_][A-Za-z0-9_.-]{0,63})(?:\/(\d{1,20}))?\/?$/.exec(path)
      if (!match) return
      if (!match[2]) return match[1]
      const number = BigInt(match[2])
      if (number <= 0n || number > 18446744073709551615n) return
      return 'https://' + host + '/' + match[1] + '/' + number.toString()
    },
  },
]

export type SourceChoice = { adapterId: string; name: string; field: string; value: string }

export function recognizeSource(raw: string): SourceChoice[] {
  const input = raw.trim()
  if (!input || input.length > 4096 || /[\s\\#\p{Cc}]/u.test(input)) return []
  // Inspect the original authority and path before the URL constructor can
  // collapse dot segments, normalize ports or discard an empty query.
  const parts = /^https?:\/\/([a-zA-Z0-9.-]+)(\/[^?]*)(?:\?(.*))?$/i.exec(input)
  if (!parts) return []
  const [, authority, path, query] = parts
  const host = authority.toLowerCase()
  const matches = profiles.filter(profile => profile.hosts.includes(host))
  if (matches.length) return matches.flatMap(profile => {
    const value = profile.parse(path, query, host)
    return value ? [{ adapterId: profile.adapterId, name: profile.name, field: profile.field, value }] : []
  })
  if (/\.m3u8$/i.test(path) && !/(?:^|\/)\.{1,2}\//.test(path)) {
    try {
      const parsed = new URL(input)
      if (parsed.hostname !== host || !host.includes('.') || host.endsWith('.') || host.endsWith('.local') || host.endsWith('.localhost') || /^[0-9.]+$/.test(host)) return []
      return [{ adapterId: 'hls', name: 'HLS', field: 'manifest_url', value: input }]
    } catch { return [] }
  }
  return []
}

// Only stable, directly reusable public IDs are valid channel shortcuts.
// Instance fingerprints and historical stream URLs cannot start a new recording.
export function channelChoice(adapterId: string, id: string): SourceChoice | undefined {
  const profile = profiles.find(profile => profile.adapterId === adapterId)
  if (profile?.channel?.test(id)) return { adapterId, name: profile.name, field: profile.field, value: id }
}

// This shortcut only applies to the reviewed flat, single-input schema.
// Hierarchical resources and configurable resources keep the generic picker.
export function publicSampleLimit(adapter?: Adapter) {
  const descriptor = adapter?.descriptor
  const profile = profiles.find(item => item.adapterId === descriptor?.id)
  if (!profile?.publicSampleLimit || !adapter || !descriptor || adapter.status.id !== descriptor.id ||
      adapter.status.state !== 'ready' || !descriptor.capabilities?.includes('resource_browse') ||
      descriptor.resource_types?.length !== 1 || descriptor.input_schema?.fields?.length !== 1) return
  const [field] = descriptor.input_schema.fields
  const [resource] = descriptor.resource_types
  if (field.key === profile.field && field.control === 'text' && resource.type === 'channel' &&
      !resource.parent_types?.length && !resource.configuration_schema?.fields?.length) return profile.publicSampleLimit
}

export function recognizedField(adapterId: string) {
  return profiles.find(profile => profile.adapterId === adapterId)?.field
}

// A manual selection pins the destination, including when editing a watch.
// Never transfer credentials or a channel to a second plugin on a mismatch.
export function sourceValue(adapterId: string, field: string, raw: string) {
  const [match, other] = recognizeSource(raw)
  return !other && match?.adapterId === adapterId && match.field === field ? match.value : raw
}

export function previewChannel(adapterId: string, raw: string) {
  const profile = profiles.find(profile => profile.adapterId === adapterId)
  if (!profile) return
  const value = raw.trim()
  if (profile.channel?.test(value)) return value
  const [match, other] = recognizeSource(value)
  if (!other && match?.adapterId === adapterId) return match.value
}

export function acceptsSource(adapter: Adapter, choice: SourceChoice) {
  return adapter.status.id === choice.adapterId && adapter.descriptor?.id === choice.adapterId &&
    adapter.status.state === 'ready' && adapter.descriptor.input_schema?.fields?.some(field => field.key === choice.field && field.control === 'text')
}

export function trustedSource(adapter: Adapter) {
  const trust = adapter.trust
  return trust?.reviewed === true && trust.publisher === 'first_party' &&
    ((trust.provenance === 'registry' && trust.authority === 'official') || (trust.provenance === 'bundled' && trust.authority === 'core_release'))
}
