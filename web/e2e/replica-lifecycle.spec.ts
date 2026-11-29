import { expect, test, type Browser, type BrowserContext, type Page } from '@playwright/test'
import { readFile } from 'node:fs/promises'
import { dirname, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import { build } from 'vite'

const webRoot = resolve(dirname(fileURLToPath(import.meta.url)), '..')
const archiveID = 'arc_AAAAAAAAAAAAAAAAAAAAAA'
const recordingID = 'eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee'
const password = 'browser-e2e-strong-password'

async function authorityBundle(): Promise<string> {
  const outputs = await build({
    configFile: false, root: webRoot, logLevel: 'error',
    resolve: { alias: { '@': resolve(webRoot, 'src') } },
    build: {
      write: false, emptyOutDir: false,
      lib: { entry: resolve(webRoot, 'e2e/browser-playback-authority.ts'), name: 'IRCrossIdentityAuthorityTest', formats: ['iife'], fileName: 'replica-authority' },
      rollupOptions: { output: { inlineDynamicImports: true } },
    },
  })
  const chunks = (Array.isArray(outputs) ? outputs : [outputs]).flatMap(output => output.output)
  const chunk = chunks.find(item => item.type === 'chunk')
  if (!chunk || chunk.type !== 'chunk') throw new Error('replica authority fixture bundle was not built')
  return chunk.code
}

async function signIn(page: Page, url: string): Promise<void> {
  await page.goto(url)
  await page.locator('input[name="username"]').fill('owner')
  await page.getByLabel(/비밀번호/u).fill(password)
  await page.getByRole('button', { name: /로그인/u }).click()
  await expect(page).toHaveURL(/\/$/u)
}

async function createIdentity(page: Page, context: BrowserContext, nodeURL: string): Promise<{ phrase: string; identityID: string; nodeID: string }> {
  const cdp = await context.newCDPSession(page)
  await cdp.send('WebAuthn.enable')
  await cdp.send('WebAuthn.addVirtualAuthenticator', { options: {
    protocol: 'ctap2', transport: 'internal', hasResidentKey: true,
    hasUserVerification: true, isUserVerified: true, automaticPresenceSimulation: true,
  } })
  await page.goto(`${nodeURL}/account/security`)
  await page.getByRole('button', { name: '글로벌 신원 만들기' }).click()
  const words = page.getByRole('list', { name: '24개 복구 단어' })
  await expect(words.locator('li')).toHaveCount(24)
  const phrase = (await words.locator('li').allTextContents()).map(value => value.replace(/^\d+\.\s*/u, '')).join(' ')
  await page.getByRole('checkbox').check()
  await page.getByRole('button', { name: '첫 Passkey 등록' }).click()
  await expect(page.getByText('글로벌 신원과 첫 Passkey를 만들었습니다.', { exact: false })).toBeVisible()
  const createNode = page.getByRole('button', { name: '이 설치의 Node Key 만들기' })
  if (await createNode.isVisible().catch(() => false)) await createNode.click()
  await page.getByRole('button', { name: '일회용 등록 증명 발급' }).click()
  await expect(page.getByText('5분 동안 유효한 등록 증명을 만들었습니다.', { exact: true })).toBeVisible()
  const proof = JSON.parse(await page.getByLabel('Node 등록 증명 JSON').inputValue()) as { node_id: string }
  await page.getByLabel('24개 복구 단어').fill(phrase)
  await page.getByRole('button', { name: '복구 키로 Node 위임' }).click()
  await expect(page.getByText(new RegExp(`${proof.node_id} Node를 신원 이력에 위임했습니다.`, 'u'))).toBeVisible()
  const publish = page.waitForResponse(response => response.url().endsWith('/api/global-identity/history/publish') && response.request().method() === 'POST')
  await page.getByRole('button', { name: 'Discovery와 Witness에 서명 이력 게시' }).click()
  expect((await publish).status()).toBe(200)
  const status = await (await page.request.get(new URL('/api/global-identity/status', nodeURL).href)).json() as { identity: { identity_id: string } }
  return { phrase, identityID: status.identity.identity_id, nodeID: proof.node_id }
}

async function connectSameIdentityPeer(page: Page, identityID: string, nodeID: string): Promise<void> {
  const result = await page.evaluate(async ({ identityID, nodeID }) => {
    const session = await fetch('/api/auth/session', { credentials: 'same-origin' }).then(response => response.json()) as { csrf_token?: string }
    const response = await fetch('/api/peer-sessions', {
      method: 'POST', credentials: 'same-origin',
      headers: { 'Content-Type': 'application/json', 'X-CSRF-Token': session.csrf_token ?? '' },
      body: JSON.stringify({ identity_id: identityID, node_id: nodeID }),
    })
    return { status: response.status, body: await response.text() }
  }, { identityID, nodeID })
  expect(result.status, `authenticated same-identity peer API: ${result.status} ${result.body}`).toBe(204)
}

async function nodePage(browser: Browser, url: string): Promise<{ context: BrowserContext; page: Page }> {
  const context = await browser.newContext({ locale: 'ko-KR', ignoreHTTPSErrors: true })
  const page = await context.newPage()
  await signIn(page, `${url}/login`)
  return { context, page }
}

test('same-host processes: signed Offer → recipient inbox → explicit import persists active lease', async ({ browser }) => {
  test.setTimeout(240_000)
  const dataDir = process.env.IR_E2E_DATA_DIR
  if (!dataDir) throw new Error('isolated E2E data directory is missing')
  const nodeBURL = (await readFile(resolve(dataDir, 'e2e-node-b-https-url'), 'utf8')).trim()
  const nodeCURL = (await readFile(resolve(dataDir, 'e2e-node-c-https-url'), 'utf8')).trim()
  const bPID = Number((await readFile(resolve(dataDir, 'e2e-node-b-pid'), 'utf8')).trim())
  const cPID = Number((await readFile(resolve(dataDir, 'e2e-node-c-pid'), 'utf8')).trim())
  expect(bPID).toBeGreaterThan(0)
  expect(cPID).toBeGreaterThan(0)
  expect(cPID).not.toBe(bPID)

  const b = await nodePage(browser, nodeBURL)
  const c = await nodePage(browser, nodeCURL)
  try {
    const source = await createIdentity(b.page, b.context, nodeBURL)
    const cNodeResponse = await c.page.request.get(new URL('/api/node-identity/status', nodeCURL).href)
    expect(cNodeResponse.ok()).toBe(true)
    const cNode = await cNodeResponse.json() as { node: { node_id: string } }
    const bStatusResponse = await b.page.request.get(new URL('/api/global-identity/status', nodeBURL).href)
    expect(bStatusResponse.ok()).toBe(true)
    const bStatus = await bStatusResponse.json() as { identity: { identity_id: string; head_hash: string } }
    expect(bStatus.identity.identity_id).toBe(source.identityID)

    await c.page.goto(`${nodeCURL}/account/security`)
    await c.page.getByLabel('안정된 신원 ID').fill(source.identityID)
    await c.page.getByLabel('현재 이력 머리값').fill(bStatus.identity.head_hash)
    await c.page.getByRole('button', { name: '일회용 등록 증명 발급' }).click()
    await expect(c.page.getByText('5분 동안 유효한 등록 증명을 만들었습니다.', { exact: true })).toBeVisible()
    const enrollment = await c.page.getByLabel('Node 등록 증명 JSON').inputValue()
    expect((JSON.parse(enrollment) as { node_id: string }).node_id).toBe(cNode.node.node_id)

    await b.page.goto(`${nodeBURL}/account/security`)
    await b.page.getByLabel('24개 복구 단어').fill(source.phrase)
    await b.page.getByLabel('Node 등록 증명 JSON').fill(enrollment)
    await b.page.getByRole('button', { name: '복구 키로 Node 위임' }).click()
    await expect(b.page.getByText(new RegExp(`${cNode.node.node_id} Node를 신원 이력에 위임했습니다.`, 'u'))).toBeVisible()
    const historyResponse = await b.page.request.get(new URL('/api/global-identity/history', nodeBURL).href)
    expect(historyResponse.ok()).toBe(true)
    await c.page.getByLabel('서명된 신원 이력 JSON').setInputFiles({ name: 'delegated-history.json', mimeType: 'application/json', buffer: Buffer.from(JSON.stringify(await historyResponse.json())) })
    await c.page.getByRole('button', { name: '위임된 신원에 연결' }).click()
    await expect(c.page.getByText('서명과 Node 위임을 검증한 신원 이력을 가져왔습니다.', { exact: true })).toBeVisible()

    const bundle = await authorityBundle()
    await b.page.route('**/__e2e/replica-authority.js', route => route.fulfill({ status: 200, contentType: 'application/javascript; charset=utf-8', body: bundle }))
    await b.page.addScriptTag({ url: '/__e2e/replica-authority.js' })
    const authority = await b.page.evaluate(async ({ phrase, sourceNodeID, providerNodeID, archiveID }) => {
      const harness = (window as unknown as { IRCrossIdentityAuthorityTest: { createCrossIdentityPlaybackAuthority: (phrase: string, nodeID: string, archiveID: string, sourceNodeID?: string, providerNodeIDs?: string[]) => Promise<{ ownerSubjectID: string }> } }).IRCrossIdentityAuthorityTest
      return harness.createCrossIdentityPlaybackAuthority(phrase, providerNodeID, archiveID, sourceNodeID, [providerNodeID])
    }, { phrase: source.phrase, sourceNodeID: source.nodeID, providerNodeID: cNode.node.node_id, archiveID })

    await c.page.goto(`${nodeCURL}/account/security`)
    await c.page.getByLabel('동기화할 OwnerSubject ID').fill(authority.ownerSubjectID)
    await c.page.getByRole('button', { name: '서명 이력 동기화' }).click()
    await expect(c.page.getByText('모든 Discovery 제공자가 동의한 서명 OwnerSubject 이력을 가져왔습니다.', { exact: true })).toBeVisible()

    // Activate each process's lazy peer manager before the initiating
    // request. Production Runtime Host arms this after identity setup; this
    // direct-Control-Plane fixture starts before the browser creates the
    // Global Identity and therefore needs the normal inventory API to do so.
    for (const [label, page, url] of [['B', b.page, nodeBURL], ['C', c.page, nodeCURL]] as const) {
      const sessions = await page.request.get(new URL('/api/peer-sessions', url).href)
      expect(sessions.ok(), `Node ${label} peer manager readiness: ${sessions.status()} ${await sessions.text()}`).toBe(true)
    }
    await connectSameIdentityPeer(c.page, source.identityID, source.nodeID)
    await expect.poll(async () => {
      const [sourceResponse, targetResponse] = await Promise.all([
        b.page.request.get(new URL('/api/peer-sessions', nodeBURL).href),
        c.page.request.get(new URL('/api/peer-sessions', nodeCURL).href),
      ])
      if (!sourceResponse.ok() || !targetResponse.ok()) return false
      const [sourceState, targetState] = await Promise.all([sourceResponse.json(), targetResponse.json()]) as [
        { sessions: Array<{ identity_id: string; node_id: string }> },
        { sessions: Array<{ identity_id: string; node_id: string }> },
      ]
      return sourceState.sessions.some(item => item.identity_id === source.identityID && item.node_id === cNode.node.node_id) &&
        targetState.sessions.some(item => item.identity_id === source.identityID && item.node_id === source.nodeID)
    }, { timeout: 20_000 }).toBe(true)

    await b.page.goto(`${nodeBURL}/account/security`)
    await b.page.getByLabel('24개 복구 단어').fill(source.phrase)
    await b.page.getByLabel('암호화할 녹화 ID').fill(recordingID)
    await b.page.getByRole('button', { name: '봉인된 스냅샷 확인' }).click()
    await expect(b.page.getByText(new RegExp(`${archiveID} · snap_`, 'u'))).toBeVisible()
    await b.page.getByLabel('복제본을 보관할 위임 Node').selectOption(cNode.node.node_id)
    const offerPromise = b.page.waitForResponse(response => response.url().includes(`/api/recordings/${recordingID}/replicas/offers`) && response.request().method() === 'POST')
    await b.page.getByRole('button', { name: '암호화하고 서명된 복제 Offer 만들기' }).click()
    const offerResponse = await offerPromise
    expect(offerResponse.status(), `Offer API: ${offerResponse.status()} ${await offerResponse.text()}`).toBe(200)
    const offer = await offerResponse.json() as { lease: { lease_id: string; snapshot_id: string }; manifest: { objects: unknown[] } }
    expect(offer.manifest.objects.length).toBeGreaterThan(0)
    const sourceLeases = await (await b.page.request.get(new URL('/api/replica-leases', nodeBURL).href)).json() as { leases: Array<{ lease_id: string; status: string }> }
    expect(sourceLeases.leases.find(item => item.lease_id === offer.lease.lease_id)?.status).toBe('offered')

    await c.page.goto(`${nodeCURL}/account/security`)
    const before = await (await c.page.request.get(new URL('/api/replica-leases', nodeCURL).href)).json() as { leases: Array<{ lease_id: string }> }
    expect(before.leases.some(item => item.lease_id === offer.lease.lease_id)).toBe(false)
    await c.page.getByLabel('복제본 원본 Node').selectOption(source.nodeID)
    await c.page.getByLabel('수신 Archive ID').selectOption(archiveID)
    const inboxPromise = c.page.waitForResponse(response => response.url().includes(`/api/peer-archives/${source.nodeID}/replica-offers?`) && response.request().method() === 'GET')
    await c.page.getByRole('button', { name: '선택한 Node에서 대기 중인 Offer 찾기' }).click()
    expect((await inboxPromise).status()).toBe(200)
    await expect(c.page.getByText(offer.lease.lease_id, { exact: true })).toBeVisible()
    await c.page.getByRole('button', { name: '이 Offer 사용' }).click()
    const importPromise = c.page.waitForResponse(response => response.url().endsWith('/api/replica-imports') && response.request().method() === 'POST')
    await c.page.getByRole('button', { name: '서명 Offer 확인 및 암호문 가져오기' }).click()
    const importedResponse = await importPromise
    expect(importedResponse.status(), `Import API: ${importedResponse.status()} ${await importedResponse.text()}`).toBe(200)
    const imported = await importedResponse.json() as { lease: { lease_id: string; status: string }; snapshot_id: string; objects: number }
    expect(imported.lease).toMatchObject({ lease_id: offer.lease.lease_id, status: 'active' })
    expect(imported.snapshot_id).toBe(offer.lease.snapshot_id)
    expect(imported.objects).toBe(offer.manifest.objects.length)
    const targetLeases = await (await c.page.request.get(new URL('/api/replica-leases', nodeCURL).href)).json() as { leases: Array<{ lease_id: string; status: string; object_count: number; completed_objects: number }> }
    expect(targetLeases.leases.find(item => item.lease_id === offer.lease.lease_id)).toMatchObject({ status: 'active', object_count: offer.manifest.objects.length, completed_objects: offer.manifest.objects.length })
  } finally {
    await c.context.close()
    await b.context.close()
  }
})
