import { describe, expect, it } from 'vitest'
import type { WatchView } from '@/types/api'
import { watchChannelName, watchDisplayName, watchRuleLabels } from './watch-identity'

describe('watch channel identity', () => {
  it('uses the public channel name independently of the fixed recording title', () => {
    const watch: WatchView = {
      id: 'rule-a', adapter_id: 'chzzk', adapter_name: 'CHZZK', channel_name: 'Public channel',
      title: 'Fixed recording title', input: { channel: 'private input' }, enabled: true,
      preview_mode: 'segment', check_interval_seconds: 10, state: 'offline',
      created_at: '', updated_at: '', input_secret_configured: {},
    }
    expect(watchDisplayName(watch)).toBe('Public channel')
    expect(watchDisplayName({ ...watch, channel_name: undefined })).toBe('CHZZK · #rule-a')
    expect(watchDisplayName({ ...watch, channel_name: undefined, id: 'rule-b' })).toBe('CHZZK · #rule-b')
  })
  it('rejects transport URLs and control characters as display names', () => {
    for (const displayName of ['https://example.test/?token=secret', 'bad\nname', 'bad\u202ename']) {
      expect(watchChannelName({ adapterId: 'example', displayName, ruleId: 'rule' })).toBe('example · #rule')
    }
  })
  it('expands colliding rule prefixes without exposing input', () => {
    const a = '12345678a' + '0'.repeat(23)
    const b = '12345678b' + '0'.repeat(23)
    const c = '87654321' + '0'.repeat(24)
    const labels = watchRuleLabels([a, b, c])
    expect(labels.get(a)).toBe('12345678a')
    expect(labels.get(b)).toBe('12345678b')
    expect(labels.get(c)).toBe('87654321')
  })
})
