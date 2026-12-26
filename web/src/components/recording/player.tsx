import { useEffect, useRef, useState } from 'react'
import type Hls from 'hls.js'
import { CircleAlert, Film } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { useI18n } from '@/i18n/provider'

type PlaylistSegment = { identity: string; duration: number; start: number; programDateTime?: number }
type PlaybackAnchor = { identity: string; offset: number; index: number; programDateTime?: number; playlist: PlaylistSegment[]; currentTime: number }
type RestorePosition = { recordingId: string; currentTime: number; wasPlaying: boolean; anchor?: PlaybackAnchor }

function parseMediaPlaylist(text: string, playlistURL: string): PlaylistSegment[] {
  const segments: PlaylistSegment[] = []
  let pendingDuration: number | undefined
  let elapsed = 0
  let pendingByteRange: { length: number; offset?: number } | undefined
  let nextProgramDateTime: number | undefined
  let previousRangeURI = ''
  let previousRangeEnd = 0

  for (const rawLine of text.split(/\r?\n/)) {
    const line = rawLine.trim()
    if (!line) continue
    if (line.startsWith('#EXTINF:')) {
      if (pendingDuration !== undefined) return []
      const rawDuration = line.slice('#EXTINF:'.length).split(',', 1)[0]?.trim()
      const duration = rawDuration ? Number(rawDuration) : Number.NaN
      pendingDuration = Number.isFinite(duration) && duration >= 0 ? duration : undefined
      if (pendingDuration === undefined) return []
      pendingByteRange = undefined
      continue
    }
    if (line.startsWith('#EXT-X-BYTERANGE:')) {
      const match = /^(\d+)(?:@(\d+))?$/.exec(line.slice('#EXT-X-BYTERANGE:'.length).trim())
      if (!match) return []
      const length = Number(match[1])
      const offset = match[2] === undefined ? undefined : Number(match[2])
      if (!Number.isSafeInteger(length) || length <= 0 || (offset !== undefined && (!Number.isSafeInteger(offset) || offset < 0))) return []
      pendingByteRange = { length, offset }
      continue
    }
    if (line.startsWith('#EXT-X-PROGRAM-DATE-TIME:')) {
      const timestamp = Date.parse(line.slice('#EXT-X-PROGRAM-DATE-TIME:'.length).trim())
      nextProgramDateTime = Number.isFinite(timestamp) ? timestamp : undefined
      continue
    }
    if (line.startsWith('#')) continue
    if (pendingDuration === undefined) return []

    try {
      const uri = new URL(line, new URL(playlistURL, window.location.href))
      const resourceURI = `${uri.pathname}${uri.search}`
      let identity = resourceURI
      if (pendingByteRange) {
        const offset = pendingByteRange.offset ?? (previousRangeURI === resourceURI ? previousRangeEnd : undefined)
        if (offset === undefined || !Number.isSafeInteger(offset + pendingByteRange.length)) return []
        identity += `#byterange=${offset}:${pendingByteRange.length}`
        previousRangeURI = resourceURI
        previousRangeEnd = offset + pendingByteRange.length
      } else {
        previousRangeURI = ''
        previousRangeEnd = 0
      }
      segments.push({ identity, duration: pendingDuration, start: elapsed, programDateTime: nextProgramDateTime })
      if (nextProgramDateTime !== undefined) nextProgramDateTime += pendingDuration * 1000
      elapsed += pendingDuration
    } catch { return [] }
    pendingDuration = undefined
    pendingByteRange = undefined
  }
  return pendingDuration === undefined ? segments : []
}

function anchorAtTime(segments: PlaylistSegment[], currentTime: number): PlaybackAnchor | undefined {
  const index = segments.findIndex(item => currentTime >= item.start && currentTime < item.start + item.duration)
  const segment = segments[index]
  return segment ? { identity: segment.identity, offset: currentTime - segment.start, index, programDateTime: segment.programDateTime, playlist: segments, currentTime } : undefined
}

function positionForAnchor(segments: PlaylistSegment[], anchor: PlaybackAnchor): number | undefined {
  const segment = segments.find(item => item.identity === anchor.identity)
  if (segment) return segment.start + Math.min(anchor.offset, segment.duration)

  if (anchor.programDateTime !== undefined) {
    const datedSegment = segments.find(item => item.programDateTime === anchor.programDateTime)
    if (datedSegment) return datedSegment.start + Math.min(anchor.offset, datedSegment.duration)
  }

  const candidates = anchor.playlist
    .filter((_item, index) => index !== anchor.index)
    .map(item => ({
      item,
      distance: anchor.currentTime < item.start
        ? item.start - anchor.currentTime
        : anchor.currentTime > item.start + item.duration
          ? anchor.currentTime - item.start - item.duration
          : 0,
      before: item.start + item.duration <= anchor.currentTime,
    }))
    .sort((left, right) => left.distance - right.distance)
  for (const candidate of candidates) {
    const surviving = segments.find(item => item.identity === candidate.item.identity)
    if (!surviving) continue
    return candidate.before
      ? surviving.start + Math.max(0, surviving.duration - Math.min(0.05, surviving.duration / 2))
      : surviving.start
  }
  return undefined
}

function trackPlaylistURL(recordingId: string, timelineRevision?: number): string {
  const path = `/api/recordings/${encodeURIComponent(recordingId)}/play/tracks/main/playlist.m3u8`
  return timelineRevision === undefined ? path : `${path}?timeline_revision=${encodeURIComponent(String(timelineRevision))}`
}

export function RecordingPlayer({ recordingId, restored = false, active = false, hasCommittedSegments = true, timelineRevision, onVideoRef, onCurrentTime }: { recordingId: string; restored?: boolean; active?: boolean; hasCommittedSegments?: boolean; timelineRevision?: number; onVideoRef?: (video: HTMLVideoElement | null) => void; onCurrentTime?: (seconds: number) => void }) {
  const { locale, t } = useI18n()
  const videoRef = useRef<HTMLVideoElement>(null)
  const restoreRef = useRef<RestorePosition | undefined>(undefined)
  const vodPlaylistRef = useRef<{ recordingId: string; segments: PlaylistSegment[] } | undefined>(undefined)
  const [error, setError] = useState<'hlsUnsupported' | 'playbackFailed' | 'hlsModuleFailed' | undefined>()
  const [buffering, setBuffering] = useState(false)
  const [waitingForLive, setWaitingForLive] = useState(false)
  const [attempt, setAttempt] = useState(0)
  useEffect(() => {
    const video = videoRef.current
    if (!video) return
    let hls: Hls | undefined
    let mounted = true
    setError(undefined)
    setBuffering(false)
    setWaitingForLive(false)
    const onWaiting = () => setBuffering(true)
    const onPlayable = () => setBuffering(false)
    video.addEventListener('waiting', onWaiting)
    video.addEventListener('playing', onPlayable)
    video.addEventListener('canplay', onPlayable)
    video.addEventListener('pause', onPlayable)
    video.addEventListener('ended', onPlayable)
    const removeBufferingListeners = () => {
      video.removeEventListener('waiting', onWaiting)
      video.removeEventListener('playing', onPlayable)
      video.removeEventListener('canplay', onPlayable)
      video.removeEventListener('pause', onPlayable)
      video.removeEventListener('ended', onPlayable)
    }
    if (active && !hasCommittedSegments) {
      video.pause()
      video.removeAttribute('src')
      video.load()
      return () => { mounted = false; removeBufferingListeners() }
    }
    const baseSource = restored
      ? `/api/restored-archives/${encodeURIComponent(recordingId)}/play/index.m3u8`
      : active
        ? `/api/recordings/${encodeURIComponent(recordingId)}/play/live/master.m3u8`
        : `/api/recordings/${encodeURIComponent(recordingId)}/play/master.m3u8`
    const source = !restored && !active && timelineRevision !== undefined
      ? `${baseSource}?timeline_revision=${encodeURIComponent(String(timelineRevision))}`
      : baseSource
    const restore = !restored && restoreRef.current?.recordingId === recordingId ? restoreRef.current : undefined
    if (restoreRef.current && !restore) restoreRef.current = undefined
    let metadataLoaded = false
    let retryTimer: number | undefined
    let retries = 0
    let nativeProbe: AbortController | undefined
    let nativeReloaded = false
    const failed = () => {
      window.clearTimeout(retryTimer)
      setWaitingForLive(false)
      setError('playbackFailed')
    }
    // Older committed segments may sit outside the current live window.
    // Retry only an empty live playlist, never media downloads or VOD errors.
    const retryLive = (load: () => void) => {
      if (!mounted || retryTimer !== undefined) return
      if (retries >= 8) return failed()
      setWaitingForLive(true)
      const delay = Math.min(500 * 2 ** retries, 4000)
      retries++
      retryTimer = window.setTimeout(() => {
        retryTimer = undefined
        if (mounted && !metadataLoaded) load()
      }, delay)
    }
    let restoreTarget: number | undefined
    const applyRestore = () => {
      if (!mounted || !restore || !metadataLoaded || restoreTarget === undefined) return
      const maximum = Number.isFinite(video.duration) ? Math.max(0, video.duration - 0.25) : restoreTarget
      video.currentTime = Math.min(restoreTarget, maximum)
      restoreRef.current = undefined
      if (restore.wasPlaying) void video.play().catch(() => undefined)
    }
    const restorePosition = () => {
      metadataLoaded = true
      window.clearTimeout(retryTimer)
      setWaitingForLive(false)
      applyRestore()
    }
    video.addEventListener('loadedmetadata', restorePosition)

    let playlistPromise: Promise<PlaylistSegment[] | undefined> | undefined
    // Immutable copies never follow a mutable recording timeline.
    if (!active && !restored) {
      const url = trackPlaylistURL(recordingId, timelineRevision)
      playlistPromise = (async () => {
        try {
          const response = await fetch(url, { cache: 'no-store' })
          if (!response.ok) return undefined
          const segments = parseMediaPlaylist(await response.text(), url)
          if (mounted) vodPlaylistRef.current = { recordingId, segments }
          return segments
        } catch {
          return undefined
        }
      })()
    }
    if (restore) {
      const resolveAnchor = playlistPromise
        ? playlistPromise.then(segments => restore.anchor && segments ? positionForAnchor(segments, restore.anchor) : undefined)
        : Promise.resolve(undefined)
      void resolveAnchor.then(position => {
        if (!mounted) return
        restoreTarget = position ?? restore.currentTime
        applyRestore()
      })
    }
    // Native HLS hides the HTTP status. Only inspect the same-origin master
    // after a startup failure. Successful playback needs no extra request.
    const checkNativeLive = async () => {
      if (!mounted || metadataLoaded || nativeProbe) return
      const probe = new AbortController()
      nativeProbe = probe
      const timeout = window.setTimeout(() => probe.abort(), 10000)
      try {
        const response = await fetch(source, { signal: probe.signal, cache: 'no-store', mode: 'same-origin', redirect: 'error' })
        if (!mounted || metadataLoaded) return
        if (response.status === 409) {
          retryLive(checkNativeLive)
        } else if (response.ok) {
          // Only one native reload. A decoder failure must not cause a loop.
          nativeReloaded = true
          setWaitingForLive(false)
          video.src = source
        } else {
          failed()
        }
      } catch {
        if (mounted && !metadataLoaded) failed()
      } finally {
        nativeProbe = undefined
        window.clearTimeout(timeout)
      }
    }
    const onNativeError = () => {
      if (!mounted || nativeProbe || retryTimer !== undefined) return
      if (active && !restored && !metadataLoaded && !nativeReloaded) void checkNativeLive()
      else failed()
    }
    const nativeHls = video.canPlayType('application/vnd.apple.mpegurl')
    const startNative = () => {
      video.addEventListener('error', onNativeError)
      video.src = source
    }
    // A native HLS "maybe" alone can fail as a TS playlist grows. Keep
    // native playback for browsers advertising TS support and for VOD.
    const preferMse = active && !restored && window.MediaSource && !video.canPlayType('video/mp2t')
    if (nativeHls && !preferMse) {
      startNative()
    } else {
      void import('hls.js').then(({ default: HlsModule }) => {
        if (!mounted) return
        if (!HlsModule.isSupported()) {
          if (nativeHls) startNative()
          else setError('hlsUnsupported')
          return
        }
        hls = new HlsModule({ enableWorker: true, lowLatencyMode: false })
        hls.on(HlsModule.Events.ERROR, (_event, data) => {
          if (!data.fatal || !mounted) return
          if (active && !restored && !metadataLoaded && data.response?.code === 409 &&
            (data.details === 'manifestLoadError' || data.details === 'levelLoadError')) {
            retryLive(() => hls?.loadSource(source))
          } else {
            failed()
          }
        })
        hls.loadSource(source)
        hls.attachMedia(video)
      }).catch(() => {
        if (!mounted) return
        hls?.destroy()
        hls = undefined
        if (nativeHls) startNative()
        else setError('hlsModuleFailed')
      })
    }
    return () => {
      if (!active && !restored) {
        const currentTime = Number.isFinite(video.currentTime) ? video.currentTime : 0
        const currentPlaylist = vodPlaylistRef.current?.recordingId === recordingId ? vodPlaylistRef.current.segments : undefined
        restoreRef.current = {
          recordingId,
          currentTime,
          wasPlaying: !video.paused && !video.ended,
          anchor: currentPlaylist ? anchorAtTime(currentPlaylist, currentTime) : undefined,
        }
      }
      mounted = false
      window.clearTimeout(retryTimer)
      nativeProbe?.abort()
      video.removeEventListener('error', onNativeError)
      removeBufferingListeners()
      video.removeEventListener('loadedmetadata', restorePosition)
      hls?.destroy(); video.pause(); video.removeAttribute('src'); video.load()
    }
  }, [recordingId, active, hasCommittedSegments, timelineRevision, restored, attempt])

  const errorMessage = error === 'hlsUnsupported' ? t('detail.player.hlsUnsupported')
    : error === 'playbackFailed' ? t('detail.player.playbackFailed')
      : error === 'hlsModuleFailed' ? t('detail.player.hlsModuleFailed') : undefined
  const videoLabel = t(active ? 'detail.player.liveAriaLabel' : 'detail.player.vodAriaLabel')
  if (active && !hasCommittedSegments) return <div className="mx-auto grid aspect-video max-h-[360px] place-items-center rounded-md bg-muted p-6 text-center" role="status"><div><CircleAlert className="mx-auto h-6 w-6 text-muted-foreground" /><p className="mt-2 text-sm font-medium">{t('detail.player.waitingFirstSegment')}</p><p className="mt-1 text-xs text-muted-foreground">{t('detail.player.waitingFirstSegmentHelp')}</p></div></div>
  return <div className="overflow-hidden rounded-lg border border-border bg-black">
    <div className="relative mx-auto aspect-video max-h-[360px] w-full">
      <video ref={node => { videoRef.current = node; onVideoRef?.(node) }} onTimeUpdate={event => onCurrentTime?.(event.currentTarget.currentTime)}
        className="h-full w-full object-contain" controls playsInline preload="metadata" lang={locale}
        aria-label={buffering ? `${videoLabel} · ${t('detail.player.buffering')}` : videoLabel} />
      {errorMessage ? (
        <div className="absolute inset-0 grid place-items-center overflow-y-auto bg-black/80 p-4 text-center text-white" role="alert">
          <div>
            <CircleAlert className="mx-auto h-6 w-6 text-amber-300" />
            <p className="mt-2 text-sm font-medium">{t('detail.player.playbackUnavailable')}</p>
            <p className="mt-1 max-w-sm text-xs text-white/70">{errorMessage}</p>
            {active && !restored && error === 'playbackFailed' && <Button size="sm" className="mt-2" onClick={() => setAttempt(value => value + 1)}>{t('common.retry')}</Button>}
          </div>
        </div>
      ) : waitingForLive ? (
        <div role="status" className="absolute inset-0 grid place-items-center bg-black/80 p-4 text-center text-sm text-white">{t('detail.player.waitingLiveWindow')}</div>
      ) : (
        <div className="pointer-events-none absolute left-3 top-3 inline-flex items-center gap-1.5 rounded bg-black/55 px-2 py-1 text-[10px] font-medium text-white">
          <Film className="h-3 w-3" />{t(active ? 'detail.player.archivedSegments' : 'detail.player.originalSegments')}
        </div>
      )}
    </div>
  </div>
}
