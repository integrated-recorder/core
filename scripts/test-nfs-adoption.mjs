// Disposable CI browser acceptance check. Credentials stay in this process.
import { createRequire } from 'node:module'
import assert from 'node:assert/strict'

const require = createRequire(new URL('../web/package.json', import.meta.url))
const { chromium } = require('@playwright/test')
const origin = process.env.IR_TEST_ORIGIN
const exported = process.env.IR_TEST_NFS_EXPORT
const step = process.env.IR_TEST_NFS_STEP
let stage = 'validate environment'

async function main() {
  const kerberos = step === 'adopt' && /^\/tmp\/ir-nfsv4\.[A-Za-z0-9]{8}\/pseudo\/export$/.test(exported ?? '')
  assert.match(origin ?? '', kerberos ? /^https:\/\/127\.0\.0\.1:\d+$/ : /^http:\/\/127\.0\.0\.1:\d+$/)
  if (!kerberos) assert.match(exported ?? '', /^\/tmp\/ir-nfs-adoption\.[A-Za-z0-9]{8}\/export$/)
  assert.ok(step === 'create' || step === 'adopt' || step === 'play')
  if (step === 'adopt') assert.match(process.env.IR_TEST_NFS_ID ?? '', /^si_[0-9a-f]{32}$/)
  const cookies = (process.env.IR_TEST_COOKIE ?? '').split(';').map(part => {
    const index = part.indexOf('=')
    assert.ok(index > 0)
    const name = part.slice(0, index).trim()
    return { name, value: part.slice(index + 1).trim(), url: origin, sameSite: 'Lax', httpOnly: name === 'ir_session' }
  })
  assert.deepEqual(cookies.map(cookie => cookie.name).sort(), ['ir_csrf', 'ir_session'])

  stage = 'launch Chrome'
  const browser = await chromium.launch({ ...(kerberos ? {} : { channel: 'chrome' }), headless: true,
    env: { HOME: process.env.HOME, PATH: process.env.PATH, LANG: 'C.UTF-8', TMPDIR: '/tmp' },
  })
  try {
    const context = await browser.newContext({ locale: 'en-US', ignoreHTTPSErrors: kerberos })
    await context.addCookies(cookies)
    const page = await context.newPage()
    page.setDefaultTimeout(120_000)
    if (step === 'play') {
      stage = 'open recorded H.264 video as Viewer'
      const id = process.env.IR_TEST_NFS_ID
      assert.match(id, /^[0-9a-f]{32}$/)
      await page.goto(origin + '/recordings/' + id, { waitUntil: 'domcontentloaded' })
      const video = page.locator('#vod-player video')
      await video.waitFor({ state: 'visible', timeout: 30_000 })
      stage = 'decode original frames'
      await page.waitForFunction(() => {
        const player = document.querySelector('#vod-player video')
        return player?.videoWidth === 160 && player.videoHeight === 90 && player.readyState >= 2
      }, null, { timeout: 30_000 })
      await video.evaluate(player => { player.muted = true })
      await page.getByRole('button', { name: /^(재생|Play)$/ }).click({ timeout: 10_000 })
      await page.waitForFunction(() => document.querySelector('#vod-player video')?.currentTime > 0.2, null, { timeout: 15_000 })
      stage = 'seek into the last recorded segment'
      await video.evaluate(player => { player.pause(); player.currentTime = 2.2 })
      await page.waitForFunction(() => {
        const player = document.querySelector('#vod-player video')
        return player && !player.seeking && !player.error && player.readyState >= 2 && Math.abs(player.currentTime - 2.2) < 0.1
      }, null, { timeout: 15_000 })
      await context.close()
      return
    }
    const prefix = origin + '/api/runtime/storage/instances'
    const matches = (response, url, method) => response.url() === url && response.request().method() === method
    stage = 'open storage locations'
    const [listing] = await Promise.all([
      page.waitForResponse(response => matches(response, prefix, 'GET')),
      page.goto(origin + '/storage/locations', { waitUntil: 'domcontentloaded' }),
    ])
    assert.ok(listing.ok())
    const instances = await listing.json()
    const targetName = 'Existing NFS archive'
    const card = name => page.locator('section').filter({ has: page.getByRole('heading', { name, exact: true }) }).last()
    const button = (scope, name) => scope.getByRole('button', { name })

    if (step === 'create') {
      stage = 'create NFS instance'
      assert.ok(instances.some(item => item.display_name === 'Unrelated archive' && item.provider_id === 'nfs'))
      assert.ok(!instances.some(item => item.display_name === targetName))
      await page.getByRole('button', { name: /^(Add instance|인스턴스 추가)$/ }).click()
      await page.getByLabel(/^(Display name|표시 이름)$/).fill(targetName)
      await page.getByLabel('Storage Provider').selectOption('nfs')
      const form = page.locator('form').filter({ has: button(page, /^(Create storage instance|저장소 인스턴스 만들기)$/) })
      await form.getByLabel(/^(NFS server|NFS 서버)/).fill('127.0.0.1')
      await form.getByLabel(/^(Export path|내보낸 경로)/).fill(exported)
      await form.getByLabel(/^(Subdirectory \(optional\)|하위 디렉터리 \(선택\))/).fill('archive')
      const [created] = await Promise.all([
        page.waitForResponse(response => matches(response, prefix, 'POST')),
        page.getByRole('button', { name: /^(Create storage instance|저장소 인스턴스 만들기)$/ }).click(),
      ])
      assert.ok(created.ok())
      assert.deepEqual(created.request().postDataJSON(), {
        display_name: targetName, provider_id: 'nfs',
        values: { server: '127.0.0.1', export: exported, directory: 'archive' }, secrets: {},
      })
      const instance = await created.json()
      assert.match(instance.id, /^si_[0-9a-f]{32}$/)
      assert.match(instance.desired_set_id, /^[0-9a-f]{64}$/)
      assert.equal(instance.provider_id, 'nfs')
      stage = 'probe NFS instance'
      const [probe] = await Promise.all([
        page.waitForResponse(response => matches(response, prefix + '/' + instance.id + '/probe', 'POST')),
        button(card(targetName), /^(Check connection|연결 검사)$/).click(),
      ])
      assert.ok(probe.ok())
      process.stdout.write(JSON.stringify({ id: instance.id, desired_set_id: instance.desired_set_id }) + '\n')
    } else {
      stage = 'locate saved NFS instance'
      const id = process.env.IR_TEST_NFS_ID
      const instance = instances.find(item => item.id === id)
      assert.ok(instance && instance.display_name === targetName && instance.provider_id === 'nfs')
      assert.match(instance.desired_set_id, /^[0-9a-f]{64}$/)
      await card(targetName).getByRole('heading', { name: targetName, exact: true }).waitFor()
      stage = 'confirm archive adoption'
      await button(card(targetName), /^(Adopt existing NFS archive|기존 NFS 보관 데이터 인계)$/).click()
      const dialog = page.getByRole('dialog')
      await dialog.getByText(targetName, { exact: false }).waitFor()
      const [adopted] = await Promise.all([
        page.waitForResponse(response => matches(response, prefix + '/' + id + '/adopt', 'POST')),
        button(dialog, /^(Confirm same archive and adopt|같은 보관 데이터 확인 후 인계)$/).click(),
      ])
      assert.deepEqual(adopted.request().postDataJSON(), {
        expected_set_id: instance.desired_set_id, confirm_same_archive: true,
      })
      stage = 'check adoption response HTTP ' + adopted.status()
      assert.ok(adopted.ok())
      assert.equal((await adopted.json()).primary.provider_id, 'nfs')
    }
    await context.close()
  } finally {
    await browser.close()
  }
}

main().catch(() => {
  // Avoid printing Playwright errors, which may include session details.
  process.stderr.write('NFS browser acceptance failed during ' + stage + '\n')
  process.exitCode = 1
})
