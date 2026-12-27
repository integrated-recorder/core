// Disposable CI browser fixture. The session is supplied only to this process.
import { createRequire } from 'node:module'
import assert from 'node:assert/strict'

const require = createRequire(new URL('../web/package.json', import.meta.url))
const { chromium } = require('@playwright/test')
const origin = process.env.IR_TEST_ORIGIN
const commit = process.env.IR_TEST_STABLE_COMMIT
assert.match(origin ?? '', /^http:\/\/127\.0\.0\.1:\d+$/)
assert.match(commit ?? '', /^[0-9a-f]{40}$/)
const cookies = (process.env.IR_TEST_OWNER_COOKIE ?? '').split(';').map(part => {
  const index = part.indexOf('=')
  assert.ok(index > 0, 'invalid session cookie')
  return {
    name: part.slice(0, index).trim(),
    value: part.slice(index + 1).trim(),
    url: origin,
    sameSite: 'Lax',
    httpOnly: part.slice(0, index).trim() === 'ir_session',
  }
})
assert.deepEqual(cookies.map(cookie => cookie.name).sort(), ['ir_csrf', 'ir_session'])

const browser = await chromium.launch({ channel: 'chrome', headless: true })
try {
  const context = await browser.newContext()
  await context.addCookies(cookies)
  const page = await context.newPage()
  page.setDefaultTimeout(120_000)
  await page.goto(origin + '/system/updates', { waitUntil: 'domcontentloaded' })
  for (const [operation, label, role] of [
    ['check', /^(Check for updates|업데이트 확인)$/, 'available_release'],
    ['stage', /^(Download and verify|다운로드 및 검증)$/, 'staged_release'],
    // The page is served by the prior installed generation until activation.
    ['activate', /^(Activate|활성화|Activate application update|앱 업데이트 활성화)$/, 'application'],
  ]) {
    const button = page.getByRole('button', { name: label })
    await button.waitFor({ state: 'visible' })
    const [response] = await Promise.all([
      page.waitForResponse(response =>
        response.url() === origin + '/api/runtime/update/' + operation &&
        response.request().method() === 'POST'),
      button.click(),
    ])
    assert.ok(response.ok(), operation + ' failed with HTTP ' + response.status())
    const status = await response.json()
    assert.equal(status.verification_state, 'verified', operation + ' verification')
    assert.equal(status[role]?.commit, commit, operation + ' release identity')
  }
  await context.close()
} finally {
  await browser.close()
}
