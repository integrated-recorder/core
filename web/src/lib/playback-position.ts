import type { QueryClient } from '@tanstack/react-query'

// One local VOD bookmark in this account's in-memory query cache. Never write
// playback history, titles or media URLs to the browser's persistent storage.
const key = ['last-vod-position'] as const
type Bookmark = { id: string; seconds: number; revision?: number }

export function lastPlayback(client: QueryClient) {
  return client.getQueryData<Bookmark | null>(key)
}

export function notePlayback(client: QueryClient, id: string, video: HTMLVideoElement, revision?: number) {
  const seconds = Math.floor(video.currentTime)
  if (!Number.isFinite(seconds) || !Number.isFinite(video.duration) || video.duration <= 0) return
  const last = lastPlayback(client)
  if (video.ended || video.duration - video.currentTime < 0.5) {
    if (last?.id === id) client.setQueryData(key, null)
  } else if (seconds > 0 && (last?.id !== id || seconds !== last.seconds || revision !== last.revision)) {
    client.setQueryData<Bookmark>(key, { id, seconds, revision })
  }
}

export function resumePlayback(client: QueryClient, id: string, video: HTMLVideoElement, revision?: number) {
  const position = lastPlayback(client)
  if (!position || position.id !== id || position.revision !== revision) return
  const seek = () => {
    if (video.currentTime > 0 || !Number.isFinite(video.duration) || position.seconds >= video.duration) return
    video.currentTime = position.seconds
    // Browser policy may still require a tap on the native play button.
    void video.play().catch(() => {})
  }
  if (video.readyState >= 1) seek()
  else video.addEventListener('loadedmetadata', seek, { once: true })
  return () => video.removeEventListener('loadedmetadata', seek)
}
