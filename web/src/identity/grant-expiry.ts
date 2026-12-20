// Browser timers take signed 32-bit millisecond delays. The default 30-day
// capability already exceeds that range. Never treat a timer tick as proof
// of expiry: recheck the absolute signed deadline before ending playback.
export function scheduleGrantExpiry(deadline: number, expire: () => void): () => void {
  let timer: number | undefined
  function check() {
    const remaining = deadline - Date.now()
    if (!Number.isFinite(remaining) || remaining <= 0) {
      expire()
      return
    }
    timer = window.setTimeout(check, Math.min(remaining, 0x7fffffff))
  }
  check()
  return () => window.clearTimeout(timer)
}
