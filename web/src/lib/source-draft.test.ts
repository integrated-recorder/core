import { act, cleanup, renderHook } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { publicDraft, useDraftStore } from './source-draft'

afterEach(() => { cleanup(); vi.useRealTimers() })

describe('source handoff', () => {
  it('rejects URLs and unknown inputs and reconstructs only a public channel field', () => {
    const channel = 'a'.repeat(32)
    expect(publicDraft('/new', 'chzzk', 'https://chzzk.naver.com/' + channel)).toBeUndefined()
    expect(publicDraft('/new', 'soop', 'https://play.sooplive.com/user/1')).toBeUndefined()
    expect(publicDraft('/new', 'hls', 'https://media.example/live.m3u8?sig=test')).toBeUndefined()
    expect(publicDraft('/', 'other', channel)).toBeUndefined()
    const store = renderHook(useDraftStore)
    act(() => store.result.current.setDraft({
      destination: '/', choice: { adapterId: 'chzzk', field: 'secret', name: 'untrusted', value: channel },
    }))
    expect(store.result.current.draft).toEqual({
      destination: '/', choice: { adapterId: 'chzzk', field: 'channel', name: 'CHZZK', value: channel },
    })
    act(() => store.result.current.setDraft())
    expect(store.result.current.draft).toBeUndefined()
  })

  it('expires an unused channel in five minutes and loses it on account shell replacement', () => {
    vi.useFakeTimers()
    const store = renderHook(useDraftStore)
    const choice = publicDraft('/watches/new', 'soop', 'test_channel')
    act(() => store.result.current.setDraft(choice))
    expect(store.result.current.draft).toBeDefined()
    act(() => vi.advanceTimersByTime(5 * 60_000))
    expect(store.result.current.draft).toBeUndefined()
    act(() => store.result.current.setDraft(choice))
    store.unmount()
    expect(renderHook(useDraftStore).result.current.draft).toBeUndefined()
  })
})
