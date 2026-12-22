import { describe, expect, it } from 'vitest'
import { archiveUsage } from './archive-usage'

describe('archive usage', () => {
  it('uses full archive size when reported', () => {
    expect(archiveUsage({ bytes: 512, known: true, canonical: 256 })).toEqual({ kind: 'archive', value: '512 B' })
  })

  it('labels canonical payload separately when archive size is unknown', () => {
    expect(archiveUsage({ bytes: 0, known: false, canonical: 1024 })).toEqual({ kind: 'canonical', value: '1.00 KB' })
    expect(archiveUsage({ bytes: null, known: false, canonical: 0 })).toEqual({ kind: 'canonical', value: '0 B' })
  })

  it('does not report an unavailable canonical payload as zero', () => {
    expect(archiveUsage({ bytes: 0, known: false, canonical: 0, unavailable: ['canonical_payload_bytes'] })).toEqual({ kind: 'unknown', value: '—' })
  })
})
