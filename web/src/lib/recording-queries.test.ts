import { describe, expect, it } from 'vitest'
import { QueryClient } from '@tanstack/react-query'
import { invalidateRecordingViews } from './recording-queries'

describe('recording view invalidation', () => {
  it('refreshes list, channel, broadcast and watch projections after a lifecycle change', async () => {
    const client = new QueryClient()
    const keys = [
      ['recordings', { limit: 25 }], ['recordings', 'channel-broadcasts', 'channel'],
      ['recording-channels', ''], ['dashboard'], ['recording', 'rec'],
      ['watch', 'watch', 'recordings'], ['watch', 'watch'], ['recording', 'other'],
    ]
    keys.forEach(key => client.setQueryData(key, {}))
    await invalidateRecordingViews(client, 'rec')
    keys.forEach((key, index) => expect(client.getQueryState(key)?.isInvalidated).toBe(index < 6))
  })
})
