import { expect, test, type Page } from '@playwright/test'
import { readFile } from 'node:fs/promises'
import { readFileSync } from 'node:fs'
import { join } from 'node:path'

const dataDir = process.env.IR_E2E_DATA_DIR
if (!dataDir) throw new Error('IR_E2E_DATA_DIR was not provided by Playwright config')

let sourceRoot: string
test.beforeAll(() => { sourceRoot = readFileSync(join(dataDir, 'e2e-source-url'), 'utf8').trim() })

async function recordStream(page: Page, sourceURL: string, kind: 'stream' | 'packet_stream' | 'mpegts') {
  await page.goto('/login')
  await page.getByLabel(/Account name|계정 이름/).fill('owner')
  await page.getByLabel(/Password|비밀번호/).fill('browser-e2e-strong-password')
  await page.getByRole('button', { name: /Sign in|로그인/ }).click()
  await expect(page).toHaveURL('/')
  await page.goto('/new')
  await page.getByRole('button', { name: /Direct source \(HLS and streams\)|직접 소스 \(HLS 및 스트림\)/ }).click()
  await page.getByLabel(/Source URL|소스 URL|HLS manifest URL/).fill(sourceURL)
  const format = page.getByLabel(/Source format|소스 형식/)
  await expect(format).toHaveValue(JSON.stringify('hls'))
  await format.selectOption(JSON.stringify(kind))
  if (kind !== 'mpegts') {
    await expect(page.getByRole('checkbox', { name: /Generate scene previews|장면 미리보기 생성/, includeHidden: true })).toHaveCount(0)
    await expect(page.getByRole('note')).toContainText(/Playback and previews are unavailable|재생과 미리보기는 지원하지 않습니다/)
  }
  await page.getByRole('button', { name: /Next|다음/ }).click()
  if (kind === 'stream') {
    await expect(page.getByText(/Continuous byte stream|연속 바이트 스트림/)).toBeVisible()
    await page.getByRole('button', { name: /^(Edit|수정)$/ }).click()
    await expect(page.getByLabel(/Source format|소스 형식/)).toHaveValue(JSON.stringify(kind))
    await expect(page.getByLabel(/Source URL|소스 URL/)).toHaveValue(sourceURL)
    await page.getByRole('button', { name: /Next|다음/ }).click()
    await expect(page.getByText(/Continuous byte stream|연속 바이트 스트림/)).toBeVisible()
  }
  const startRequest = page.waitForRequest(request => new URL(request.url()).pathname === '/api/recordings' && request.method() === 'POST')
  await page.getByRole('button', { name: /Start recording|녹화 시작/ }).click()
  expect((await startRequest).postDataJSON()).toMatchObject({
    adapter_id: 'hls', input: { manifest_url: sourceURL, format: kind },
    ...(kind !== 'mpegts' ? { preview_mode: 'disabled' } : {}),
  })
  await expect(page).toHaveURL(/\/recordings\/[a-f0-9]{32}$/)
  const id = page.url().split('/').at(-1)!
  let units = 0
  await expect.poll(async () => {
    const response = await page.request.get(`/api/recordings/${id}`)
    expect(response.status()).toBe(200)
    const body = await response.json() as { state: string; unit_kind?: string; segment_count?: number }
    units = body.segment_count ?? 0
    return body.state
  }).toBe('completed')
  const detail = await (await page.request.get(`/api/recordings/${id}`)).json() as { unit_kind: string }
  expect(detail.unit_kind).toBe({ stream: 'byte_extent', packet_stream: 'packet_batch', mpegts: 'mpegts_extent' }[kind])
  expect(units).toBeGreaterThan(0)
  await page.reload()
  return { id, units }
}

test('direct byte stream archives and downloads originals without a player', async ({ page }) => {
  const expected = await readFile(join(dataDir, 'e2e-source-stream'))
  const mediaRequests: string[] = []
  page.on('request', request => {
    const path = new URL(request.url()).pathname
    if (/\/api\/recordings\/[^/]+\/(play\/|previews|thumbnail)/.test(path)) mediaRequests.push(path)
  })
  const { id, units } = await recordStream(page, sourceRoot + '/stream/bytes', 'stream')
  const count = page.getByText(/^(Archive units|보관 단위)$/)
  await expect(count).toBeVisible()
  await expect(count.locator('..')).toContainText(String(units))
  await expect(page.getByText(/Playback and previews are unavailable|재생과 미리보기를 지원하지 않습니다/)).toBeVisible()
  await expect(page.locator('#vod-player video')).toHaveCount(0)
  await expect(page.getByRole('button', { name: /^(Play|재생)$/ })).toHaveCount(0)
  await expect(page.getByRole('button', { name: /Generate scene previews|장면 미리보기 생성/ })).toHaveCount(0)

  const downloadPromise = page.waitForEvent('download')
  await page.getByRole('link', { name: /Download original|원본 다운로드/ }).click()
  const download = await downloadPromise
  expect(download.suggestedFilename()).toBe(id + '.bin')
  const path = await download.path()
  expect(path).toBeTruthy()
  expect(await readFile(path!)).toEqual(expected)
  expect(mediaRequests).toEqual([])
})

test('packet batches preserve null packets, lengths and payload bytes', async ({ page }) => {
  const source = sourceRoot + '/stream/packets'
  const expected = await (await page.request.get(source)).body()
  const { id, units } = await recordStream(page, source, 'packet_stream')
  expect(units).toBeGreaterThan(1)
  await expect(page.locator('#vod-player video')).toHaveCount(0)
  const received = page.waitForEvent('download')
  await page.getByRole('link', { name: /Download original|원본 다운로드/ }).click()
  const download = await received
  expect(download.suggestedFilename()).toBe(id + '.packets')
  expect((await readFile((await download.path())!)).equals(expected)).toBe(true)
})

test('continuous MPEG-TS supports original download, browser decode and seek', async ({ page }) => {
  const available = readFileSync(join(dataDir, 'e2e-preview-available'), 'utf8') === 'true'
  if (process.env.IR_MPEGTS_FFMPEG_TEST === '1') expect(available).toBe(true)
  test.skip(!available, 'requires FFmpeg')
  const source = sourceRoot + '/stream/transport'
  const expected = await (await page.request.get(source)).body()
  if (process.env.IR_E2E_MPEGTS_FIXTURE) {
    expect(expected.equals(await readFile(process.env.IR_E2E_MPEGTS_FIXTURE))).toBe(true)
  }
  const { id, units } = await recordStream(page, source, 'mpegts')
  expect(units).toBeGreaterThan(1)
  const video = page.locator('#vod-player video')
  await expect(video).toBeVisible()
  await video.evaluate(node => { (node as HTMLVideoElement).muted = true })
  await expect.poll(() => video.evaluate(node => (node as HTMLVideoElement).videoWidth), { timeout: 20_000 }).toBe(320)
  await page.getByRole('button', { name: /^(재생|Play)$/ }).click()
  await expect.poll(() => video.evaluate(node => (node as HTMLVideoElement).currentTime)).toBeGreaterThan(0.2)
  await video.evaluate(node => { (node as HTMLVideoElement).currentTime = 5 })
  await expect.poll(() => video.evaluate(node => (node as HTMLVideoElement).currentTime)).toBeGreaterThan(5.2)
  const received = page.waitForEvent('download')
  await page.getByRole('link', { name: /Download original|원본 다운로드/ }).click()
  const download = await received
  expect(download.suggestedFilename()).toBe(id + '.ts')
  expect((await readFile((await download.path())!)).equals(expected)).toBe(true)
})
