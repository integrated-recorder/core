import { afterEach, expect, it, vi } from 'vitest'
import { scheduleGrantExpiry } from './grant-expiry'

afterEach(() => {
  vi.useRealTimers()
})

it.each([1, 30, 366])('expires a %i-day playback grant exactly at its deadline', days => {
  vi.useFakeTimers()
  const expire = vi.fn()
  const duration = days * 86_400_000
  const cancel = scheduleGrantExpiry(Date.now() + duration, expire)
  vi.advanceTimersByTime(duration - 1)
  expect(expire).not.toHaveBeenCalled()
  vi.advanceTimersByTime(1)
  expect(expire).toHaveBeenCalledTimes(1)
  cancel()
})

it('cancels the rearmed timer when the playback scope changes', () => {
  vi.useFakeTimers()
  const expire = vi.fn()
  const cancel = scheduleGrantExpiry(Date.now() + 30 * 86_400_000, expire)
  vi.advanceTimersByTime(0x7fffffff)
  cancel()
  vi.advanceTimersByTime(30 * 86_400_000)
  expect(expire).not.toHaveBeenCalled()
})

it.each([0, Number.NaN])('fails closed for unusable deadline %s', deadline => {
  const expire = vi.fn()
  scheduleGrantExpiry(deadline, expire)()
  expect(expire).toHaveBeenCalledTimes(1)
})
