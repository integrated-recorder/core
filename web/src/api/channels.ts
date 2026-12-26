import { api, queryString } from './client'
import type { RecordingChannelsPage } from '@/types/api'

export type RecordingChannelQuery = { q?: string; limit?: number; cursor?: string }
export const channelsAPI = {
  list: (query: RecordingChannelQuery = {}) => api<RecordingChannelsPage>(`/api/v2/channels${queryString(query)}`),
}
