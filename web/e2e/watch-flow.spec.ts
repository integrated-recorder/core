import { expect, test, type Page } from '@playwright/test'
import { readFileSync } from 'node:fs'
import { join } from 'node:path'

const dataDir = process.env.IR_E2E_DATA_DIR
if (!dataDir) throw new Error('IR_E2E_DATA_DIR was not provided by Playwright config')

// The test selectors below intentionally exercise the Korean catalog while
// the user's saved preference is `system`.
test.use({ locale: 'ko-KR' })

test('actual Go backend: Watch detects live, records segments, and resumes monitoring', async ({ page }) => {
  const sourceURL = readFileSync(join(dataDir!, 'e2e-source-url'), 'utf8').trim()
  const consoleErrors: string[] = []
  const pageErrors: string[] = []
  const watchCreateFailures: string[] = []
  let watchCreateBody: Record<string, unknown> | undefined
  page.on('console', message => { if (message.type() === 'error') consoleErrors.push(message.text()) })
  page.on('pageerror', error => pageErrors.push(error.message))
  page.on('response', async response => {
    if (response.request().method() !== 'POST' || !response.url().endsWith('/api/watches')) return
    if (response.ok()) return
    watchCreateFailures.push(`HTTP ${response.status()}: ${await response.text()}`)
  })
  page.on('request', request => {
    if (request.method() === 'POST' && new URL(request.url()).pathname === '/api/watches') {
      watchCreateBody = request.postDataJSON() as Record<string, unknown>
    }
  })

  await login(page)
  await page.goto('/watches/new')
  await expect(page.getByRole('heading', { name: '자동 녹화 추가' })).toBeVisible()
  await page.getByRole('button', { name: /Workflow Fixture/ }).click()
  await page.getByLabel('Fixture source URL').fill(sourceURL)
  await page.getByText('세부 설정', { exact: true }).click()
  await page.getByRole('checkbox', { name: '매번 같은 제목 사용' }).check()
  await page.getByLabel('녹화 제목').fill('Browser E2E automatic Watch')
  await page.getByLabel('방송 확인 주기 (초)').fill('2')
  const previewToggle = page.getByRole('checkbox', { name: '장면 미리보기 생성' })
  await expect(previewToggle).toBeChecked()
  await page.getByRole('button', { name: '자동 녹화 켜기' }).click()
  await expect.poll(() => watchCreateFailures.length > 0 || /\/watches\/[a-f0-9]{32}$/.test(page.url()), { timeout: 10_000 }).toBe(true)
  if (watchCreateFailures.length) throw new Error(`Watch creation failed: ${watchCreateFailures.join('; ')}`)
  expect(watchCreateBody).toMatchObject({ preview_mode: 'segment' })
  await expect(page).toHaveURL(/\/watches\/[a-f0-9]{32}$/)
  const watchID = page.url().split('/').at(-1)!
  const ruleLabel = `Workflow Fixture · #${watchID.slice(0, 8)}`
  await expect(page.getByRole('heading', { name: ruleLabel, exact: true })).toBeVisible()
  await expect(page.getByText(/고정 녹화 제목.*Browser E2E automatic Watch/)).toBeVisible()

  await expect.poll(async () => (await getJSON<WatchWire>(page, `/api/watches/${watchID}`)).state, { timeout: 15_000 }).toBe('offline')
  expect((await getJSON<WatchWire>(page, `/api/watches/${watchID}`)).input_secret_configured).toEqual({})

  await setSource(page, sourceURL, true, false)
  await expect.poll(async () => (await getJSON<WatchWire>(page, `/api/watches/${watchID}`)).state, { timeout: 20_000 }).toBe('recording')
  const liveWatch = await getJSON<WatchWire>(page, `/api/watches/${watchID}`)
  expect(liveWatch.current_recording_id).toMatch(/^[a-f0-9]{32}$/)
  const recordingID = liveWatch.current_recording_id!
  // The page may still be on its 10-second offline polling interval when the
  // external source fixture turns live. Force one normal UI refresh after the
  // API confirms the recording transition, then assert the rendered status.
  await page.getByRole('button', { name: '새로고침' }).click()
  await expect(page.getByText('녹화 중', { exact: true }).first()).toBeVisible()
  await expect.poll(async () => segmentCount(await getJSON<RecordingWire>(page, `/api/recordings/${recordingID}`)), { timeout: 20_000 }).toBeGreaterThan(0)
  const activeRecording = await getJSON<RecordingWire>(page, `/api/recordings/${recordingID}`)
  expect(activeRecording.state).toBe('recording')
  expect(segmentCount(activeRecording)).toBeGreaterThan(0)

  await setSource(page, sourceURL, false, true)
  await expect.poll(async () => (await getJSON<WatchWire>(page, `/api/watches/${watchID}`)).state, { timeout: 30_000 }).toBe('offline')
  const endedWatch = await getJSON<WatchWire>(page, `/api/watches/${watchID}`)
  expect(endedWatch.current_recording_id).toBeFalsy()
  const retainedRecording = await getJSON<RecordingWire>(page, `/api/recordings/${recordingID}`)
  expect(['completed', 'stopped']).toContain(retainedRecording.state)
  expect(segmentCount(retainedRecording)).toBeGreaterThan(0)
  const history = await getJSON<{ items: { id: string }[] }>(page, `/api/watches/${watchID}/recordings?limit=20`)
  expect(history.items.some(item => item.id === recordingID)).toBe(true)

  await page.goto('/watches')
  await expect(page.getByRole('heading', { name: '자동 녹화' })).toBeVisible()
  const row = page.getByRole('article').filter({ has: page.locator(`a[href="/watches/${watchID}"]`) })
  await expect(row).toContainText(ruleLabel)
  await expect(row.getByText('오프라인', { exact: true })).toBeVisible()
  for (const width of [320, 390, 768, 1024, 1280, 1440]) {
    await page.setViewportSize({ width, height: 900 })
    await expect(row.getByText(/마지막 확인/).filter({ visible: true })).toHaveCount(1)
    const layout = await row.evaluate(node => {
      const bounds = node.getBoundingClientRect()
      const controls = Array.from(node.querySelectorAll('button, a')).map(el => el.getBoundingClientRect())
      const header = node.parentElement!.previousElementSibling!
      const shifts = header.getBoundingClientRect().width
        ? Array.from(header.children).map((label, index) =>
          Math.abs(label.getBoundingClientRect().left - node.children[index].getBoundingClientRect().left))
        : []
      return {
        clipped: controls.filter(r => r.left < bounds.left - 1 || r.right > bounds.right + 1).length,
        shift: Math.max(0, ...shifts),
      }
    })
    expect(layout.clipped, `clipped controls at ${width}px`).toBe(0)
    expect(layout.shift, `header alignment at ${width}px`).toBeLessThanOrEqual(1)
  }
  expect(consoleErrors).toEqual([])
  expect(pageErrors).toEqual([])
})

type WatchWire = {
  id: string
  state: string
  current_recording_id?: string
  input_secret_configured: Record<string, boolean>
}
type RecordingWire = {
  id: string
  state: string
  segment_count?: number
  tracks?: Record<string, { segments?: unknown[] }>
}
type SessionWire = { needs_bootstrap: boolean; authenticated?: boolean }

async function login(page: Page) {
  await page.goto('/login')
  const session = await getJSON<SessionWire>(page, '/api/auth/session')
  if (session.authenticated) {
    await page.goto('/')
    return
  }
  if (session.needs_bootstrap) {
    throw new Error('The isolated backend E2E fixture must create its Owner before the browser test starts.')
  } else {
    await page.getByLabel(/계정 이름|Account name/).fill('owner')
    await page.getByLabel(/Password|비밀번호/).fill('browser-e2e-strong-password')
    await page.getByRole('button', { name: '로그인' }).click()
  }
  await expect(page).toHaveURL('/')
}

async function setSource(page: Page, sourceURL: string, online: boolean, endlist: boolean) {
  const response = await page.request.get(`${sourceURL}/e2e/set-online?value=${online}&endlist=${endlist}`)
  expect(response.status()).toBe(204)
}

async function getJSON<T>(page: Page, path: string): Promise<T> {
  const response = await page.request.get(path)
  if (!response.ok()) throw new Error(`GET ${path}: ${response.status()}`)
  return await response.json() as T
}

function segmentCount(recording: RecordingWire): number {
  if (typeof recording.segment_count === 'number') return recording.segment_count
  return Object.values(recording.tracks ?? {}).reduce((count, track) => count + (track.segments?.length ?? 0), 0)
}
