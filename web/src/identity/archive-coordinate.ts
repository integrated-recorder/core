import type { ArchiveSnapshot, RemoteArchiveCoordinate } from '@/types/api'

export function validArchiveCoordinate(value: RemoteArchiveCoordinate): boolean {
  if (!value || !/^session-[0-9a-f]{64}$/u.test(value.session_id) || !/^[A-Za-z0-9._:-]{1,128}$/u.test(value.track_id) ||
      !Number.isSafeInteger(value.source_epoch) || value.source_epoch < 0 ||
      !Number.isSafeInteger(value.discontinuity_sequence) || value.discontinuity_sequence < 0 ||
      !Number.isSafeInteger(value.sequence) || value.sequence < 0 ||
      (value.kind !== undefined && value.kind !== 'media' && value.kind !== 'init')) return false
  if (value.unit_kind === undefined) return value.stream_offset === undefined || value.stream_offset === 0
  return ['byte_extent', 'packet_batch', 'mpegts_extent'].includes(value.unit_kind) &&
    (value.kind || 'media') === 'media' && value.sequence > 0 &&
    (value.stream_offset === undefined || (Number.isSafeInteger(value.stream_offset) && value.stream_offset >= 0))
}

export function archiveCoordinateKey(value: RemoteArchiveCoordinate): string {
  if (!validArchiveCoordinate(value)) throw new TypeError('archive coordinate is invalid')
  return [value.session_id, value.track_id, value.source_epoch, value.discontinuity_sequence, value.sequence,
    value.kind || 'media', value.unit_kind || '', value.stream_offset || 0].join('\0')
}

export function cryptoUnitCoordinate(value: RemoteArchiveCoordinate): { unitKind?: NonNullable<RemoteArchiveCoordinate['unit_kind']>; streamOffset?: string } {
  return value.unit_kind ? { unitKind: value.unit_kind, streamOffset: String(value.stream_offset ?? 0) } : {}
}

export function hasTimedArchiveUnits(value: RemoteArchiveCoordinate): boolean {
  return validArchiveCoordinate(value) && (!value.unit_kind || value.unit_kind === 'mpegts_extent')
}

// Stream extents bind their position to the exact preceding plaintext length.
export function validArchiveUnitLayout(objects: ArchiveSnapshot['content']['objects']): boolean {
  if (!Array.isArray(objects)) return false
  const unitKind = objects[0]?.coordinate?.unit_kind
  let track = ''
  let trackCount = 0
  let offset = 0
  let sequence = 0
  for (const [index, object] of objects.entries()) {
    const coordinate = object?.coordinate
    if (!validArchiveCoordinate(coordinate) || coordinate.unit_kind !== unitKind) return false
    if (!unitKind) continue
    if (coordinate.track_id !== track) {
      trackCount++
      if (coordinate.track_id <= track || !/^[a-z][a-z0-9_-]{0,31}$/u.test(coordinate.track_id) ||
          trackCount > 8 || (trackCount > 1 && unitKind !== 'byte_extent')) return false
      track = coordinate.track_id
      offset = 0
      sequence = 0
    }
    if ((coordinate.stream_offset ?? 0) !== offset || coordinate.sequence !== sequence + 1 ||
        object.timeline_ordinal !== index + 1 || !Number.isSafeInteger(object.plaintext_size) ||
        object.plaintext_size <= 0 || object.plaintext_size > 8 * 1024 * 1024 || !Number.isSafeInteger(offset + object.plaintext_size) ||
        (unitKind === 'mpegts_extent' ? !Number.isFinite(object.duration) || object.duration <= 0 : object.duration !== 0) ||
        object.init_identity || object.byte_range) return false
    offset += object.plaintext_size
    sequence = coordinate.sequence
  }
  return true
}
