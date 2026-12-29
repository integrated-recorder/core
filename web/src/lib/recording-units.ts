import type { RecordingUnitKind } from '@/types/api'

// An absent kind denotes the legacy HLS segment representation.
export function isArchiveOnly(kind: RecordingUnitKind | undefined) {
  return Boolean(kind && kind !== 'mpegts_extent')
}

export function isArchiveUnit(kind: RecordingUnitKind | undefined) {
  return Boolean(kind)
}
