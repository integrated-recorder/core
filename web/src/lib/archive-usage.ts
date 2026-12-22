import { formatBytes } from '@/lib/utils'

type ArchiveUsage = {
  bytes: number | null | undefined
  known?: boolean
  canonical?: number
  unavailable?: string[]
}

export function archiveUsage({ bytes, known, canonical, unavailable }: ArchiveUsage) {
  if (known !== false && bytes != null) return { kind: 'archive' as const, value: formatBytes(bytes) }
  if (canonical != null && !unavailable?.includes('canonical_payload_bytes')) {
    return { kind: 'canonical' as const, value: formatBytes(canonical) }
  }
  return { kind: 'unknown' as const, value: '—' }
}
