import { afterEach, describe, expect, it, vi } from 'vitest'
import { channelsAPI } from './channels'

describe('recording channels API', () => {
  afterEach(() => vi.unstubAllGlobals())

  it('searches channels with the paging contract and preserves legacy counts', async () => {
    const response = { items: [], total: 0, unclassified_count: 7, total_is_partial: true }
    const urls: string[] = []
    const request = vi.fn(async (input: RequestInfo | URL) => { urls.push(String(input)); return new Response(JSON.stringify(response), { status: 200, headers: { 'Content-Type': 'application/json' } }) })
    vi.stubGlobal('fetch', request)
    await expect(channelsAPI.list({ q: '한글 stream', limit: 30, cursor: 'next/a' })).resolves.toEqual(response)
    expect(urls[0]).toBe('/api/v2/channels?q=%ED%95%9C%EA%B8%80+stream&limit=30&cursor=next%2Fa')
  })
})
