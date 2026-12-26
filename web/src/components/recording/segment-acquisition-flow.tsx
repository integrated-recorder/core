import { memo, useEffect, useLayoutEffect, useMemo, useRef, useState, type CSSProperties } from 'react'
import { useI18n } from '@/i18n/provider'
import { formatNumber } from '@/lib/formatting'
import type { AcquisitionFlowActor, AcquisitionFlowRecentWorker, AcquisitionFlowSegment } from '@/types/api'
import { useAcquisitionFlow } from './use-acquisition-flow'
import './segment-acquisition-flow.css'

const LIMIT = 96
const CELL = 24
const RETURN_DELAY = 5000
const identity = (s: AcquisitionFlowSegment) => JSON.stringify([s.track_id, s.source_epoch, s.discontinuity_sequence, s.sequence])
const reduced = () => window.matchMedia?.('(prefers-reduced-motion: reduce)').matches ?? false

function cellTitle(t: ReturnType<typeof useI18n>['t'], s: AcquisitionFlowSegment, actor?: AcquisitionFlowActor) {
    const status = actor ? t('detail.flow.fetching') : s.state === 'present' ? t('detail.flow.present') : s.retrying ? t('detail.flow.retrying') : s.state === 'unresolved' ? t('detail.flow.failed') : t('detail.flow.pending')
    return actor ? t('detail.flow.segmentWithWorker', { sequence: formatNumber(s.sequence), status, worker: actor.worker_id }) : t('detail.flow.segment', { sequence: formatNumber(s.sequence), status })
  }

function formatBytes(locale: string, bytes: number) {
  try { return new Intl.NumberFormat(locale, { style: 'unit', unit: 'byte', unitDisplay: 'short', maximumFractionDigits: 0 }).format(bytes) }
  catch { return `${new Intl.NumberFormat(locale, { maximumFractionDigits: 0 }).format(bytes)} B` }
}

// Progress messages retain page identity. Only cells with a changed actor
// need to render while the active requests are receiving bytes.
const FlowCell = memo(function FlowCell({ segment: s, actor, selected, justSaved }: {
  segment: AcquisitionFlowSegment; actor?: AcquisitionFlowActor; selected: boolean; justSaved: boolean
}) {
  const { t, locale } = useI18n()
  const fraction = actor?.total_bytes && actor.total_bytes > 0
    ? Math.max(0, Math.min(1, (actor.received_bytes ?? 0) / actor.total_bytes)) : 0
  const hasKnownTotal = Boolean(actor?.total_bytes && actor.total_bytes > 0)
  const state = s.state === 'present' ? 'present' : actor ? 'busy' : s.retrying ? 'retry' : s.state === 'unresolved' ? 'gap' : 'waiting'
  return <button type="button" className={'sf-cell sf-' + state + (selected ? ' sf-selected' : '') + (justSaved ? ' sf-complete' : '')}
    style={{ '--fraction': fraction } as CSSProperties} data-testid="flow-segment" data-ordinal={s.presentation_ordinal}
    data-progress={actor ? (hasKnownTotal ? 'known' : 'unknown') : undefined}
    data-sequence={s.sequence} data-state={s.state} aria-label={cellTitle(t, s, actor)} aria-current={selected ? 'true' : undefined}
    aria-description={actor ? `${formatBytes(locale, actor.received_bytes ?? 0)}${hasKnownTotal ? ` / ${formatBytes(locale, actor.total_bytes!)}` : ''}` : undefined}>
    {(s.sequence === 1 || s.sequence % 5 === 0) && <span>#{s.sequence}</span>}
  </button>
})

type FlowWorker = AcquisitionFlowActor | AcquisitionFlowRecentWorker
type WorkerView = { actor: FlowWorker; index: number; lane: number; recent: boolean }
const workerKey = (w: WorkerView) => JSON.stringify([w.actor.node_id, w.actor.acquisition_class, w.actor.worker_id])
function WorkerOutline({ worker, leaving, layoutKey }: { worker: WorkerView; leaving: boolean; layoutKey: string }) {
  const element = useRef<HTMLDivElement>(null)
  const previous = useRef<number | undefined>(undefined)
  const animation = useRef<Animation | undefined>(undefined)
  const left = worker.index * CELL + 1 + (worker.lane % 2) * 4
  const top = -3 + Math.floor(worker.lane / 2) * 11
  useLayoutEffect(() => {
    const el = element.current
    if (!el) return
    const target = worker.actor.presentation_ordinal ?? worker.index
    const old = previous.current
    previous.current = target
    if (worker.recent || old == null || old === target || reduced() || typeof el.animate !== 'function') return
    const transform = getComputedStyle(el).transform
    const current = transform !== 'none' && typeof DOMMatrixReadOnly !== 'undefined' ? new DOMMatrixReadOnly(transform).m41 : 0
    animation.current?.cancel()
    const distance = (old - target) * CELL + current
    const path = Array.from({ length: 41 }, (_, i) => {
      const t = i / 40
      const progress = t*t*t*(10 + t*(-15 + 6*t))
      const lift = Math.sin(Math.PI*t)**2
      return { transform: `translate3d(${distance*(1-progress)}px,${-4*lift}px,0) scale(${1+.055*lift})`,
        boxShadow: `0 4px 9px rgba(35,115,220,${.21*lift})` }
    })
    animation.current = el.animate(path, { duration: Math.min(320, 180 + Math.abs(distance)*.25), easing: 'linear' })
  }, [left, layoutKey, worker.actor.presentation_ordinal, worker.index, worker.recent])
  useEffect(() => () => animation.current?.cancel(), [])
  const { t } = useI18n()
  return <div ref={element} className={'sf-worker sf-worker-' + worker.actor.acquisition_class + (worker.recent ? ' sf-recent' : '') + (leaving ? ' sf-leaving' : '')}
    style={{ left, top }} data-testid={'flow-worker-ring-' + worker.actor.worker_id}
    data-presentation-ordinal={worker.actor.presentation_ordinal} data-recently-released={worker.recent || undefined}>
    <b>{worker.actor.worker_id}</b><span className="sf-sr">{t(worker.recent ? 'detail.flow.recentlyActiveWorker' : worker.actor.acquisition_class === 'historical' ? 'detail.flow.historicalWorker' : 'detail.flow.liveWorker', { worker: worker.actor.worker_id })}</span>
  </div>
}

function Workers({ workers, recentWorkers, layoutKey }: { workers: WorkerView[]; recentWorkers: WorkerView[]; layoutKey: string }) {
  const [departing, setDeparting] = useState<WorkerView[]>([])
  const previous = useRef(workers)
  useEffect(() => {
    const current = new Set([...workers, ...recentWorkers].map(workerKey))
    const removed = previous.current.filter(w => !current.has(workerKey(w)))
    previous.current = workers
    if (removed.length && !reduced()) setDeparting(old => {
      const leaving = new Map(old.filter(w => !current.has(workerKey(w))).map(w => [workerKey(w), w]))
      for (const worker of removed) leaving.set(workerKey(worker), worker)
      return [...leaving.values()]
    })
  }, [workers, recentWorkers])
  useEffect(() => {
    if (!departing.length) return
    const timer = window.setTimeout(() => setDeparting([]), 190)
    return () => window.clearTimeout(timer)
  }, [departing])
  const ids = new Set([...workers, ...recentWorkers].map(workerKey))
  return <>{departing.filter(w => !ids.has(workerKey(w))).map(w =>
    <WorkerOutline key={'out-' + workerKey(w)} worker={w} leaving layoutKey={layoutKey} />)}
    {workers.map(w => <WorkerOutline key={workerKey(w)} worker={w} leaving={false} layoutKey={layoutKey} />)}
    {recentWorkers.map(w => <WorkerOutline key={'recent:' + w.actor.actor_id} worker={w} leaving={false} layoutKey={layoutKey} />)}</>
}

type FlowProps = { recordingId: string; active: boolean }

export function SegmentAcquisitionFlow(props: FlowProps) {
  // Worker IDs, presentation coordinates and pending animations are local to
  // one recording, even when the router reuses the detail page.
  return <RecordingFlow key={props.recordingId} {...props} />
}

function RecordingFlow({ recordingId, active }: FlowProps) {
  const { t } = useI18n()
  const { data, isError } = useAcquisitionFlow(recordingId, active)
  const box = useRef<HTMLDivElement>(null)
  const track = useRef<HTMLDivElement>(null)
  const timer = useRef<number | undefined>(undefined)
  const frame = useRef<number | undefined>(undefined)
  const programmatic = useRef(false)
  const pinnedRef = useRef(false)
  const held = useRef(false)
  const drag = useRef<{ x: number; left: number; moved: boolean } | null>(null)
  const [pinned, setPinned] = useState<AcquisitionFlowSegment[] | null>(null)
  const isPinned = Boolean(pinned)
  const pinWidth = useRef(0)
  const pinEnd = useRef(0)
  const [returnTail, setReturnTail] = useState<AcquisitionFlowSegment[]>([])
  const [seconds, setSeconds] = useState(5)
  const [returning, setReturning] = useState(false)
  const [selected, setSelected] = useState<string>()
  const [recentlySaved, setRecentlySaved] = useState<Map<string, number>>(() => new Map())
  const previousStates = useRef(new Map<string, string>())
  const [width, setWidth] = useState(0)
  const recent = useMemo(() => [...(data?.segments ?? [])].sort((a,b) => a.presentation_ordinal - b.presentation_ordinal).slice(-LIMIT), [data?.segments])
  useEffect(() => {
    const next = new Map(recent.map(segment => [identity(segment), segment.state]))
    const saved = recent.filter(segment => segment.state === 'present' && previousStates.current.get(identity(segment)) != null &&
      previousStates.current.get(identity(segment)) !== 'present').map(identity)
    previousStates.current = next
    if (!saved.length) return
    const until = performance.now() + 260
    setRecentlySaved(old => {
      const updated = new Map([...old].filter(([key]) => next.get(key) === 'present'))
      for (const key of saved) updated.set(key, until)
      return updated
    })
  }, [recent])
  useEffect(() => {
    if (!recentlySaved.size) return
    const due = Math.min(...recentlySaved.values())
    const id = window.setTimeout(() => {
      const now = Math.max(due, performance.now())
      setRecentlySaved(old => new Map([...old].filter(([, until]) => until > now)))
    }, Math.ceil(due - performance.now()))
    return () => window.clearTimeout(id)
  }, [recentlySaved])
  const segments = useMemo(() => {
    if (!pinned) return recent
    const latest = new Map(recent.map(s => [identity(s), s]))
    return [...pinned.map(s => latest.get(identity(s)) ?? s), ...returnTail]
  }, [pinned, recent, returnTail])
  useEffect(() => {
    if (!isPinned || !recent.length) return
    setPinned(old => {
      if (!old || !old.length) return old
      const last = old[old.length - 1]!.presentation_ordinal
      const extra = recent.filter(s => s.presentation_ordinal > last && s.presentation_ordinal <= pinEnd.current)
      return extra.length ? [...old, ...extra] : old
    })
  }, [recent, isPinned])
  const latest = useRef({ segments, recent })
  latest.current = { segments, recent }
  const workers = useMemo(() => {
    const indices = new Map(segments.map((s, i) => [s.presentation_ordinal, i]))
    const lanes = new Map<number, number>()
    return (data?.actors ?? []).flatMap(actor => {
      const index = actor.presentation_ordinal == null ? undefined : indices.get(actor.presentation_ordinal)
      if (index == null || actor.state !== 'fetching') return []
      const segment = segments[index]!
      if ((segment.state === 'present' && actor.acquisition_class !== 'historical') || segment.track_id !== actor.track_id || segment.source_epoch !== actor.source_epoch ||
          segment.discontinuity_sequence !== actor.discontinuity_sequence || segment.sequence !== actor.sequence) return []
      const lane = lanes.get(index) ?? 0
      lanes.set(index, lane + 1)
      return [{ actor, index, lane, recent: false }]
    })
  }, [segments, data?.actors])
  const recentWorkers = useMemo(() => {
    const indices = new Map(segments.map((segment, index) => [segment.presentation_ordinal, index]))
    const lanes = new Map<number, number>()
    return (data?.recent_workers ?? []).flatMap(actor => {
      const index = indices.get(actor.presentation_ordinal)
      if (index == null) return []
      const segment = segments[index]!
      if (segment.presentation_ordinal !== actor.presentation_ordinal || segment.track_id !== actor.track_id ||
          segment.source_epoch !== actor.source_epoch || segment.discontinuity_sequence !== actor.discontinuity_sequence || segment.sequence !== actor.sequence) return []
      const lane = lanes.get(index) ?? 0
      lanes.set(index, lane + 1)
      return [{ actor, index, lane, recent: true }]
    })
  }, [segments, data?.recent_workers])
  const actorAt = useMemo(() => new Map(workers.filter(w => segments[w.index]?.state !== 'present').map(w => [w.index, w.actor])), [workers, segments])
  const windows = useMemo(() => {
    if (data?.windows?.length) return data.windows
    return data?.window ? [{ ...data.window, id: 'live', kind: 'live' }] : []
  }, [data?.windows, data?.window])
  const [bounds, setBounds] = useState<{ id: string; left: number; width: number; start: boolean; end: boolean; kind: string; label?: string }[]>([])
  const updateBounds = () => {
    const el = box.current
    const row = track.current
    if (!el || !row) return
    const origin = row.getBoundingClientRect().left
    const viewport = el.getBoundingClientRect()
    const strip = row.querySelector<HTMLElement>('.sf-cells')
    if (!strip) return
    const edge = strip.getBoundingClientRect().left
    const next: typeof bounds = []
    for (const w of windows) {
      const covered = segments.flatMap((s,i) => {
        const matches = s.track_id === w.track_id && s.source_epoch === w.source_epoch &&
          s.discontinuity_sequence === w.discontinuity_sequence &&
          s.sequence >= w.first_sequence && s.sequence <= w.last_sequence
        return matches ? [i] : []
      })
      if (!covered.length) continue
      // A manifest can span a clipped page or interleaved tracks. Draw only
      // contiguous covered cells so a range never crosses unrelated segments.
      const runs: number[][] = []
      for (const index of covered) {
        const run = runs.at(-1)
        if (run && run[run.length - 1] === index - 1) run.push(index)
        else runs.push([index])
      }
      for (const run of runs) {
        const first = run[0]!
        const last = run[run.length - 1]!
        const startsWindow = segments[first]!.sequence === w.first_sequence
        const endsWindow = segments[last]!.sequence === w.last_sequence
        const a = edge + first * CELL + (startsWindow ? 4 : 0)
        const z = edge + (last + 1) * CELL - (endsWindow ? 4 : 0)
        const left = Math.max(a, viewport.left)
        const right = Math.min(z, viewport.right)
        if (right - left < 1) continue
        const id = w.id ?? JSON.stringify([w.track_id, w.source_epoch, w.discontinuity_sequence, w.first_sequence, w.last_sequence, w.kind])
        next.push({ id: id + ':' + first, kind: w.kind ?? 'live', label: w.label, left: left - origin, width: right - left,
          start: startsWindow && a >= viewport.left, end: endsWindow && z <= viewport.right })
      }
    }
    setBounds(old => JSON.stringify(old) === JSON.stringify(next) ? old : next)
  }
  const boundsUpdate = useRef(updateBounds)
  boundsUpdate.current = updateBounds
  const lastOrdinal = useRef<number | undefined>(undefined)
  const animationEnd = useRef(0)
  const ordinal = segments[segments.length - 1]?.presentation_ordinal
  useLayoutEffect(() => {
    const row = track.current
    const added = !isPinned && ordinal != null && lastOrdinal.current != null
      ? Math.min(LIMIT, Math.max(0, ordinal - lastOrdinal.current)) : 0
    lastOrdinal.current = ordinal
    if (!isPinned && box.current && !programmatic.current) box.current.scrollLeft = box.current.scrollWidth
    if (!added || !row || reduced() || typeof row.animate !== 'function') return
    animationEnd.current = performance.now() + 650
    const strip = row.querySelector<HTMLElement>('.sf-cells')
    if (!strip) return
    const transform = getComputedStyle(strip).transform
    const residual = transform === 'none' || typeof DOMMatrixReadOnly === 'undefined' ? 0 : new DOMMatrixReadOnly(transform).m41
    strip.getAnimations().forEach(animation => animation.cancel())
    strip.animate([{ transform: `translateX(${added * CELL + residual}px)` }, { transform: 'translateX(0)' }],
      { duration: 620, easing: 'cubic-bezier(.32,0,.18,1)' })
  }, [ordinal, isPinned, width])
  useLayoutEffect(() => {
    let raf = 0
    const sync = () => {
      boundsUpdate.current()
      if (performance.now() < animationEnd.current) raf = requestAnimationFrame(sync)
    }
    sync()
    return () => cancelAnimationFrame(raf)
  }, [segments, windows, pinned, width])
  const hasData = Boolean(data)
  useEffect(() => {
    const el = box.current
    if (!el) return
    const resize = () => setWidth(el.clientWidth)
    resize()
    const observer = typeof ResizeObserver !== 'undefined' ? new ResizeObserver(resize) : undefined
    observer?.observe(el)
    window.addEventListener('resize', resize)
    return () => { observer?.disconnect(); window.removeEventListener('resize', resize) }
  }, [hasData])
  useEffect(() => {
    const el = box.current
    if (!el) return
    const preventVertical = (event: WheelEvent) => {
      if (el.scrollWidth > el.clientWidth && Math.abs(event.deltaY) > Math.abs(event.deltaX)) event.preventDefault()
    }
    el.addEventListener('wheel', preventVertical, { passive: false })
    return () => el.removeEventListener('wheel', preventVertical)
  }, [hasData])
  const clearTimers = () => {
    if (timer.current != null) window.clearTimeout(timer.current)
    if (frame.current != null) cancelAnimationFrame(frame.current)
    timer.current = undefined
    frame.current = undefined
  }
  useEffect(() => () => clearTimers(), [])
  function returnLive() {
    clearTimers()
    const el = box.current
    if (!el) return
    programmatic.current = true
    setReturning(true)
    const last = latest.current.segments.at(-1)?.presentation_ordinal ?? 0
    setReturnTail(latest.current.recent.filter(s => s.presentation_ordinal > last))
    setSelected(undefined)
    const from = el.scrollLeft
    const start = performance.now()
    const duration = Math.min(1050, 430 + Math.max(0, el.scrollWidth - el.clientWidth - from) * .36)
    function step(now: number) {
      if (!el) return
      const p = reduced() ? 1 : Math.min(1, Math.max(0, (now - start) / duration))
      const end = Math.max(0, el.scrollWidth - el.clientWidth)
      el.scrollLeft = from + (end - from) * p * p * (3 - 2 * p)
      boundsUpdate.current()
      if (p < 1) frame.current = requestAnimationFrame(step)
      else {
        programmatic.current = false
        pinnedRef.current = false
        setPinned(null)
        setReturnTail([])
        setReturning(false)
      }
    }
    frame.current = requestAnimationFrame(step)
  }
  function schedule() {
    if (timer.current != null) window.clearTimeout(timer.current)
    setSeconds(5)
    if (held.current) return
    const deadline = Date.now() + RETURN_DELAY
    const tick = () => {
      if (held.current) return
      const remaining = deadline - Date.now()
      if (remaining <= 0) { returnLive(); return }
      setSeconds(Math.ceil(remaining / 1000))
      timer.current = window.setTimeout(tick, Math.min(250, remaining))
    }
    timer.current = window.setTimeout(tick, 250)
  }
  function browse() {
    clearTimers()
    programmatic.current = false
    setReturnTail([])
    setReturning(false)
    if (!pinnedRef.current) {
      pinnedRef.current = true
      pinEnd.current = (segments[segments.length - 1]?.presentation_ordinal ?? 0) + LIMIT
      pinWidth.current = Math.max(0, width - 32 - segments.length * CELL)
      setPinned(segments)
    }
    schedule()
  }
  const selectedIndex = segments.findIndex(s => identity(s) === selected)
  const selectedSegment = segments[selectedIndex]
  const selectedActor = actorAt.get(selectedIndex)
  const attempt = selectedActor?.attempt ?? selectedSegment?.attempt
  if (!data) return isError ? <p role="status" className="text-xs text-muted-foreground">{t('detail.flow.loadFailed')}</p> : null
  const counts = data.counts ?? {
    present: segments.filter(s => s.state === 'present').length,
    pending: segments.filter((s, index) => s.state === 'pending' && !s.retrying && !actorAt.has(index)).length,
    unresolved: segments.filter(s => s.state === 'unresolved').length,
    fetching: workers.length,
  }
  return <section className="sf-root" aria-label={t('detail.flow.title')} data-testid="segment-acquisition-flow">
    <header className="sf-header"><strong>{t('detail.flow.title')}</strong>
      <span className={'sf-status' + (pinned ? ' sf-browsing' : '')}>
        {returning ? t('detail.flow.returning') : pinned ? t('detail.flow.browsing', { seconds }) : data.live ? '● LIVE' : workers.length ? t('detail.flow.recovering') : t('detail.flow.ended')}
      </span></header>
    <div className="sf-stats">
      {(['present','pending','unresolved','fetching'] as const).map(key => <div key={key}>
        {t(('detail.flow.' + (key === 'unresolved' ? 'failed' : key)) as 'detail.flow.present')}
        <strong className={'sf-count-' + key}>{formatNumber(counts[key])}</strong></div>)}
    </div>
    <div className="sf-scroll" ref={box} tabIndex={0} aria-label={t('detail.flow.scrollLabel')} data-testid="flow-scroll"
      onWheel={e => { browse(); if (Math.abs(e.deltaY) > Math.abs(e.deltaX) && box.current && box.current.scrollWidth > box.current.clientWidth) box.current.scrollLeft += e.deltaY }}
      onPointerDown={e => {
        held.current = true
        if (e.pointerType === 'mouse' && e.button === 0 && box.current) drag.current = { x: e.clientX, left: box.current.scrollLeft, moved: false }
        browse()
      }}
      onPointerMove={e => {
        if (!drag.current || !box.current || !held.current) return
        if (Math.abs(e.clientX - drag.current.x) > 4) {
          drag.current.moved = true
          e.currentTarget.setPointerCapture(e.pointerId)
          box.current.scrollLeft = drag.current.left + drag.current.x - e.clientX
        }
      }}
      onClickCapture={e => { if (drag.current?.moved) { drag.current = null; e.preventDefault(); e.stopPropagation() } }}
      onPointerUp={() => { held.current = false; schedule() }}
      onPointerCancel={() => { held.current = false; drag.current = null; schedule() }}
      onPointerLeave={() => { if (held.current) { held.current = false; schedule() } }}
      onKeyDown={e => { drag.current = null; if (['ArrowLeft','ArrowRight','Home','End','PageUp','PageDown'].includes(e.key)) browse() }}
      onScroll={() => { boundsUpdate.current(); if (!programmatic.current && pinnedRef.current) schedule() }}>
      <div className="sf-track" ref={track} style={{ width: isPinned ? pinWidth.current + segments.length * CELL : Math.max(segments.length * CELL, Math.max(0, width - 32)) }}>
        <div className="sf-cells" style={{ width: segments.length * CELL }}
          onClick={event => {
            const button = (event.target as HTMLElement).closest<HTMLButtonElement>('button[data-ordinal]')
            const segment = button && segments.find(s => s.presentation_ordinal === Number(button.dataset.ordinal))
            if (segment) { browse(); setSelected(identity(segment)) }
          }}>
          {segments.map((segment, index) => <FlowCell key={identity(segment)} segment={segment}
            actor={actorAt.get(index)} selected={selected === identity(segment)} justSaved={segment.state === 'present' && recentlySaved.has(identity(segment))} />)}
          <Workers workers={workers} recentWorkers={recentWorkers} layoutKey={segments.length + ":" + width} />
        </div>
        <div className="sf-brackets" aria-hidden="true">
          {bounds.map(b => <div key={b.id} data-testid="flow-live-window" className={'sf-bracket sf-window-' + (b.kind === 'live' ? 'live' : 'other') + (b.start ? ' sf-start' : '') + (b.end ? ' sf-end' : '')}
            style={{ left: b.left, width: b.width }}>
            {b.width >= 48 && <span>{b.kind === 'live' ? t('detail.flow.liveWindowShort') : b.label ?? b.kind.toUpperCase()}</span>}
          </div>)}
        </div>
      </div>
    </div>
    <div className="sf-legend">
      {(['pending','present','fetching','retrying','failed'] as const).map(key => <span key={key}><i className={'sf-legend-' + key} />{t(('detail.flow.' + key) as 'detail.flow.present')}</span>)}
    </div>
    {selectedSegment && <div className="sf-info" role="status">{cellTitle(t, selectedSegment, selectedActor)}
      {selectedSegment.duration_ms != null && <> · {(selectedSegment.duration_ms / 1000).toFixed(2)} s</>}
      {attempt != null && attempt > 0 && <> · {t('detail.flow.attempt', { count: attempt })}</>}
      {selectedActor?.received_bytes != null && <> · {formatNumber(selectedActor.received_bytes)}
        {selectedActor.total_bytes != null && selectedActor.total_bytes > 0 &&
          <> / {formatNumber(selectedActor.total_bytes)} B · {Math.min(100, Math.floor(100 * selectedActor.received_bytes / selectedActor.total_bytes))}%</>}
        {!selectedActor.total_bytes && ' B'}</>}
    </div>}
  </section>
}
