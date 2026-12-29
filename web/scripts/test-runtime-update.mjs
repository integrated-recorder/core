// Run by TestProductionAutomaticApplicationUpdateE2E. Build both Controls
// from the production UI. B has a disjoint asset namespace, so opening
// the old tab's previously unloaded system route exercises the Host fallback.
import assert from 'node:assert/strict'
import { readdir, writeFile } from 'node:fs/promises'
import { join, resolve } from 'node:path'
import { createInterface } from 'node:readline'
import { chromium, webkit } from '@playwright/test'
import { build } from 'vite'

async function buildOverlay(root, slot) {
  assert.ok(['control-a', 'control-b'].includes(slot))
  const ui = resolve('../internal/server/static/ui')
  const outDir = join(root, slot + '-ui')
  await build({ logLevel: 'error', build: { outDir, rollupOptions: { output: slot === 'control-a' ? {} : {
    entryFileNames: 'assets/next-[name]-[hash].js',
    chunkFileNames: 'assets/next-[name]-[hash].js',
  } } } })
  const Replace = {}
  for (const directory of [ui, outDir]) {
    for (const file of await readdir(directory, { recursive: true, withFileTypes: true })) {
      if (!file.isFile()) continue
      const path = join(file.parentPath, file.name)
      Replace[join(ui, path.slice(directory.length + 1))] = directory === ui ? '' : path
    }
  }
  await writeFile(join(root, slot + '-overlay.json'), JSON.stringify({ Replace }))
}

async function watch(name, url, id) {
  assert.equal(new URL(url).hostname, '127.0.0.1')
  assert.ok(['chrome', 'chromium', 'webkit'].includes(name))
  const browser = name === 'webkit' ? await webkit.launch() : await chromium.launch(name === 'chrome' ? { channel: 'chrome' } : {})
  try {
    const tab = await browser.newPage()
    const lines = createInterface({ input: process.stdin })[Symbol.asyncIterator]()
    const credential = await lines.next()
    assert.ok(!credential.done)
    await tab.goto(url + '/login')
    await tab.locator('#login').fill('acceptance-owner')
    await tab.locator('#password').fill(credential.value)
    await tab.locator('button[type=submit]').click()
    await tab.waitForURL(url + '/')
    let documents = 1, feeds = 0, afterSwitch = false, lazy = false
    const failures = []
    tab.on('pageerror', error => failures.push(error.name))
    tab.on('response', response => {
      const { pathname, searchParams } = new URL(response.url())
      if (response.request().resourceType() === 'document') documents++
      if (pathname.endsWith('/acquisition-flow') && searchParams.has('stream') && response.status() === 200) feeds++
      if (afterSwitch && /\/settings-[\w-]{8}\.js$/.test(pathname) && response.ok()) lazy = true
      if ([401, 403].includes(response.status()) || response.status() >= 500 || (pathname.startsWith('/static/ui/') && !response.ok())) failures.push(pathname + ' ' + response.status())
    })
    await tab.locator('a[href="/recordings/' + id + '"]:visible').first().click()
    const flow = tab.getByTestId('segment-acquisition-flow')
    await flow.locator('[data-sequence="4"]').first().waitFor()
    await tab.getByRole('button', { name: /^(편집|Edit)$/ }).click()
    const draft = tab.getByRole('textbox', { name: /^(태그 목록|Tag list)$/ })
    await draft.fill('update-continuity')
    assert.ok(feeds > 0)
    const initialFeeds = feeds
    await tab.evaluate(() => {
      const { document, MutationObserver } = globalThis
      const view = document.querySelector('[data-testid="segment-acquisition-flow"]')
      globalThis.flowLost = false
      new MutationObserver(() => { if (!view.isConnected) globalThis.flowLost = true }).observe(document.body, { childList: true, subtree: true })
    })
    process.stdout.write('ready\n')
    const latest = Number((await lines.next()).value)
    assert.ok(latest > 4)
    await flow.locator('[data-sequence="' + latest + '"]').first().waitFor()
    assert.equal(await tab.evaluate(() => globalThis.flowLost), false)
    assert.ok(feeds > initialFeeds, 'the live feed was not reconnected')
    assert.equal(await draft.inputValue(), 'update-continuity', 'unsaved edit discarded')
    const saved = tab.waitForResponse(r => new URL(r.url()).pathname === '/api/recordings/' + id + '/tags' && r.request().method() === 'PUT')
    await tab.getByRole('button', { name: /^(저장|Save)$/ }).click()
    assert.equal((await saved).status(), 200, 'pre-update session cannot save after the switch')
    await tab.getByText('update-continuity', { exact: true }).first().waitFor()
    afterSwitch = true
    await tab.locator('a[href="/system"]:visible').first().click()
    await tab.waitForURL(url + '/system')
    await tab.locator('a[href="/system/updates"]:visible').first().click()
    await tab.waitForURL(url + '/system/updates')
    const panel = tab.locator('#settings-panel-updates')
    await panel.getByRole('heading', { name: /^(자동 업데이트|Automatic updates)$/ }).waitFor()
    await panel.getByText(/^(마지막 적용|Last applied):\s*\S/).waitFor()
    assert.equal(lazy, true, 'old system chunk unavailable')
    assert.equal(documents, 1)
    assert.deepEqual(failures, [])
    console.log(JSON.stringify({ name, documents, feeds, latest, lazy }))
  } finally {
    await browser.close()
  }
}

const [mode, path, id] = process.argv.slice(2)
if (mode === '--build') await buildOverlay(path, id)
else await watch(mode, path, id)
