import type { QueryClient } from '@tanstack/react-query'
import { qk } from '@/api/queries'

// Channel summaries and broadcast groups are projections of the recording list.
export function invalidateRecordingViews(client: QueryClient, recordingId?: string) {
  return Promise.all([
    client.invalidateQueries({ queryKey: ['recordings'] }),
    client.invalidateQueries({ queryKey: ['recording-channels'] }),
    client.invalidateQueries({ queryKey: qk.dashboard }),
    ...(recordingId ? [client.invalidateQueries({ queryKey: qk.recording(recordingId) })] : []),
    client.invalidateQueries({ queryKey: ['watch'], predicate: query => query.queryKey[2] === 'recordings' }),
  ])
}
