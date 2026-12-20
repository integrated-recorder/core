import { expect, test, type BrowserContext, type Page } from '@playwright/test'
import { readFile } from 'node:fs/promises'
import { dirname, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import { build } from 'vite'

const webRoot = resolve(dirname(fileURLToPath(import.meta.url)), '..')
const archiveID = 'arc_AAAAAAAAAAAAAAAAAAAAAA'
const password = 'browser-e2e-strong-password'

async function buildAuthorityBundle(): Promise<string> {
  const outputs = await build({
    configFile: false,
    root: webRoot,
    logLevel: 'error',
    resolve: { alias: { '@': resolve(webRoot, 'src') } },
    build: {
      write: false,
      emptyOutDir: false,
      lib: { entry: resolve(webRoot, 'e2e/browser-playback-authority.ts'), name: 'IRCrossIdentityAuthorityTest', formats: ['iife'], fileName: 'cross-identity-authority' },
      rollupOptions: { output: { inlineDynamicImports: true } },
    },
  })
  const chunks = (Array.isArray(outputs) ? outputs : [outputs]).flatMap(output => output.output)
  const bundle = chunks.find(chunk => chunk.type === 'chunk')
  if (!bundle || bundle.type !== 'chunk') throw new Error('cross-identity authority test bundle was not built')
  return bundle.code
}

async function addVirtualPasskey(context: BrowserContext, page: Page): Promise<void> {
  const cdp = await context.newCDPSession(page)
  await cdp.send('WebAuthn.enable')
  await cdp.send('WebAuthn.addVirtualAuthenticator', {
    options: {
      protocol: 'ctap2', transport: 'internal', hasResidentKey: true,
      hasUserVerification: true, isUserVerified: true, automaticPresenceSimulation: true,
    },
  })
}

async function signIn(page: Page, url = '/login'): Promise<void> {
  await page.goto(url)
  await page.locator('input[name="username"]').fill('owner')
  await page.getByLabel(/비밀번호/u).fill(password)
  await page.getByRole('button', { name: /로그인/u }).click()
  await expect(page).toHaveURL(/\/$/u)
}

async function gotoOn(page: Page, origin: string, path: string): Promise<void> {
  await page.goto(new URL(path, origin).href)
}

async function createIndependentIdentityAndNode(page: Page, origin?: string): Promise<{ phrase: string; identityID: string; nodeID: string }> {
  const base = origin ?? new URL(page.url()).origin
  await page.goto(`${base}/account/security`)
  await page.getByRole('button', { name: '글로벌 신원 만들기' }).click()
  const words = page.getByRole('list', { name: '24개 복구 단어' })
  await expect(words.locator('li')).toHaveCount(24)
  const phrase = (await words.locator('li').allTextContents()).map(item => item.replace(/^\d+\.\s*/u, '')).join(' ')
  expect(phrase.trim().split(/\s+/u)).toHaveLength(24)
  await page.getByRole('checkbox').check()
  await page.getByRole('button', { name: '첫 Passkey 등록' }).click()
  await expect(page.getByText('글로벌 신원과 첫 Passkey를 만들었습니다.', { exact: false })).toBeVisible()

  const createNodeButton = page.getByRole('button', { name: '이 설치의 Node Key 만들기' })
  if (await createNodeButton.isVisible().catch(() => false)) await createNodeButton.click()
  await page.getByRole('button', { name: '일회용 등록 증명 발급' }).click()
  await expect(page.getByText('5분 동안 유효한 등록 증명을 만들었습니다.', { exact: true })).toBeVisible()
  const proofText = await page.getByLabel('Node 등록 증명 JSON').inputValue()
  const proof = JSON.parse(proofText) as { node_id: string }
  await page.getByLabel('24개 복구 단어').fill(phrase)
  await page.getByRole('button', { name: '복구 키로 Node 위임' }).click()
  await expect(page.getByText(new RegExp(`${proof.node_id} Node를 신원 이력에 위임했습니다.`, 'u'))).toBeVisible()
  const publish = page.waitForResponse(response =>
    response.url().endsWith('/api/global-identity/history/publish') && response.request().method() === 'POST',
  )
  await page.getByRole('button', { name: 'Discovery와 Witness에 서명 이력 게시' }).click()
  const publishResponse = await publish
  expect(publishResponse.status(), `identity history publish failed: ${publishResponse.status()} ${await publishResponse.text()}`).toBe(200)
  await expect(page.getByText(/서명 이력을 \d+개 Discovery 제공자에 게시했고 Witness quorum도 확인했습니다\./u)).toBeVisible()

  const statusResponse = await page.request.get(`${base}/api/global-identity/status`)
  expect(statusResponse.ok()).toBe(true)
  const status = await statusResponse.json() as { identity: { identity_id: string } }
  return { phrase, identityID: status.identity.identity_id, nodeID: proof.node_id }
}

test('same-host process fixture: distinct identities authorize Pion peer playback, browser decrypts and revocation denies access', async ({ page, context, browser }) => {
  test.setTimeout(180_000)
  await addVirtualPasskey(context, page)
  const dataDir = process.env.IR_E2E_DATA_DIR
  if (!dataDir) throw new Error('isolated E2E data directory is missing')
  const nodeAURL = (await readFile(resolve(dataDir, 'e2e-https-url'), 'utf8')).trim()
  await signIn(page, `${nodeAURL}/login`)
  const nodeA = await createIndependentIdentityAndNode(page)

  const nodeBURL = (await readFile(resolve(dataDir, 'e2e-node-b-https-url'), 'utf8')).trim()
  const nodeAPID = Number((await readFile(resolve(dataDir, 'e2e-node-a-pid'), 'utf8')).trim())
  const nodeBPID = Number((await readFile(resolve(dataDir, 'e2e-node-b-pid'), 'utf8')).trim())
  expect(nodeAPID).toBeGreaterThan(0)
  expect(nodeBPID).toBeGreaterThan(0)
  expect(nodeBPID).not.toBe(nodeAPID)

  const nodeBContext = await browser.newContext({ locale: 'ko-KR', ignoreHTTPSErrors: true })
  const nodeB = await nodeBContext.newPage()
  try {
    await addVirtualPasskey(nodeBContext, nodeB)
    await signIn(nodeB, `${nodeBURL}/login`)
    const nodeBIdentity = await createIndependentIdentityAndNode(nodeB, nodeBURL)
    expect(nodeBIdentity.identityID).not.toBe(nodeA.identityID)
    expect(nodeBIdentity.nodeID).not.toBe(nodeA.nodeID)

    // Start the peer accept loop on B through its ordinary authenticated API.
    const peerStatus = await nodeB.request.get(new URL('/api/peer-sessions', nodeBURL).href)
    expect(peerStatus.ok(), `B peer session API: ${peerStatus.status()} ${await peerStatus.text()}`).toBe(true)

    const bundle = await buildAuthorityBundle()
    await nodeB.route('**/__e2e/cross-identity-authority.js', route => route.fulfill({ status: 200, contentType: 'application/javascript; charset=utf-8', body: bundle }))
    await nodeB.addScriptTag({ url: '/__e2e/cross-identity-authority.js' })
    const authority = await nodeB.evaluate(async ({ phrase, audienceNodeID, archiveID }) => {
      const harness = (window as unknown as { IRCrossIdentityAuthorityTest: { createCrossIdentityPlaybackAuthority: (phrase: string, nodeID: string, archiveID: string) => Promise<{ controllerIdentityID: string; ownerSubjectID: string; archiveID: string; grantHash: string; audienceNodeID: string }> } }).IRCrossIdentityAuthorityTest
      return harness.createCrossIdentityPlaybackAuthority(phrase, audienceNodeID, archiveID)
    }, { phrase: nodeBIdentity.phrase, audienceNodeID: nodeA.nodeID, archiveID })
    expect(authority.controllerIdentityID).toBe(nodeBIdentity.identityID)
    expect(authority.audienceNodeID).toBe(nodeA.nodeID)

    // A imports B's signed, provider-agreed authority history through the
    // normal settings UI, then initiates the authenticated Pion connection.
    await gotoOn(page, nodeAURL, '/account/security')
    await page.getByLabel('동기화할 OwnerSubject ID').fill(authority.ownerSubjectID)
    await page.getByRole('button', { name: '서명 이력 동기화' }).click()
    await expect(page.getByText('모든 Discovery 제공자가 동의한 서명 OwnerSubject 이력을 가져왔습니다.', { exact: true })).toBeVisible()
    await page.getByLabel('상대 Global Identity ID').fill(nodeBIdentity.identityID)
    await page.getByLabel('상대 Node ID').fill(nodeBIdentity.nodeID)
    const connectResponsePromise = page.waitForResponse(response =>
      response.url().endsWith('/api/peer-sessions') && response.request().method() === 'POST',
      { timeout: 30_000 },
    )
    await page.getByRole('button', { name: '다른 신원에 연결' }).click()
    const connectResponse = await connectResponsePromise
    if (connectResponse.status() === 409) {
      // A simultaneous authenticated incoming attach can win the race with
      // this outgoing Connect. Treat the UI response as successful only if
      // both managers now expose the same authenticated remote session.
      await expect.poll(async () => {
        const [aResponse, bResponse] = await Promise.all([
          page.request.get(new URL('/api/peer-sessions', nodeAURL).href),
          nodeB.request.get(new URL('/api/peer-sessions', nodeBURL).href),
        ])
        if (!aResponse.ok() || !bResponse.ok()) return false
        const [aState, bState] = await Promise.all([aResponse.json(), bResponse.json()]) as [
          { sessions: Array<{ identity_id: string; node_id: string }> },
          { sessions: Array<{ identity_id: string; node_id: string }> },
        ]
        return aState.sessions.some(session => session.identity_id === nodeBIdentity.identityID && session.node_id === nodeBIdentity.nodeID) &&
          bState.sessions.some(session => session.identity_id === nodeA.identityID && session.node_id === nodeA.nodeID)
      }, { timeout: 10_000, message: `409 peer connect must correspond to a mutually active A↔B session; response=${await connectResponse.text()}` }).toBe(true)
    } else {
      expect(connectResponse.status(), `peer connect response: ${await connectResponse.text()}`).toBe(204)
    }
    await expect(page.getByText('Node 연결이 인증되었습니다.', { exact: true })).toBeVisible({ timeout: 10_000 })

    await gotoOn(page, nodeAURL, '/recordings')
    const peerStateResponse = await page.request.get(new URL('/api/peer-sessions', nodeAURL).href)
    expect(peerStateResponse.ok(), `A peer session API: ${peerStateResponse.status()}`).toBe(true)
    const peerState = await peerStateResponse.json() as { sessions: Array<{ identity_id: string; node_id: string }> }
    expect(peerState.sessions.some(session => session.identity_id === nodeBIdentity.identityID && session.node_id === nodeBIdentity.nodeID),
      'authenticated A↔B peer session must still be available to product APIs before archive playback').toBe(true)
    const capabilityStateResponse = await page.request.get(new URL('/api/peer-archives/capabilities', nodeAURL).href)
    expect(capabilityStateResponse.ok(), `A archive capability API: ${capabilityStateResponse.status()} ${await capabilityStateResponse.text()}`).toBe(true)
    const capabilityState = await capabilityStateResponse.json() as { sessions: Array<{ identity_id: string; node_id: string }> }
    expect(capabilityState.sessions.some(session => session.identity_id === nodeBIdentity.identityID && session.node_id === nodeBIdentity.nodeID),
      `archive capability projection must include the active peer session; sessions=${JSON.stringify(capabilityState.sessions)}`).toBe(true)
    const browserDiagnostics: string[] = []
    page.on('pageerror', error => browserDiagnostics.push(`pageerror:${error.name}`))
    page.on('console', message => { if (message.type() === 'error') browserDiagnostics.push(`console:${message.text().slice(0, 180)}`) })
    page.on('response', response => {
      if (new URL(response.url()).pathname.startsWith('/api/')) browserDiagnostics.push(`http:${response.status()}:${new URL(response.url()).pathname}`)
    })
    const ciphertextResponses: Array<{ path: string; status: number }> = []
    page.on('response', response => {
      const path = new URL(response.url()).pathname
      if (path.includes('/snapshots/') && path.includes('/objects/')) ciphertextResponses.push({ path, status: response.status() })
    })
    await page.getByRole('button', { name: '스냅샷 목록 불러오기' }).click()
    await expect(page.getByText(/스냅샷 1 · 객체 4개/u)).toBeVisible()
    const passkeyResponses: Array<{ operation: string; status: number }> = []
    const observePasskeyResponse = (response: import('@playwright/test').Response) => {
      const path = new URL(response.url()).pathname
      const operation = path.endsWith('/login/options') ? 'passkey_options'
        : path.endsWith('/login/finish') ? 'passkey_finish'
          : path.endsWith('/global-identity/session') ? 'passkey_session'
            : path.endsWith('/session-key-epochs') ? 'key_epochs'
        : path.endsWith('/session-key-envelope') ? 'session_envelope'
          : path.includes('/api/peer-archives/') && path.includes('/manifest') ? 'manifest'
            : path.includes('/api/peer-archives/') && path.includes('/objects/') ? 'ciphertext_object' : ''
      if (operation) passkeyResponses.push({ operation, status: response.status() })
    }
    page.on('response', observePasskeyResponse)
    const passkeyButton = page.getByRole('button', { name: 'Passkey로 재생 키 받기' })
    await expect(passkeyButton).toBeEnabled()
    try {
      // The browser cannot unwrap the session key until both authenticated
      // peer responses arrive. Check those independently of the UI render.
      const [manifest, envelope] = await Promise.all([
        page.waitForResponse(r => new URL(r.url()).pathname.endsWith('/manifest')),
        page.waitForResponse(r => new URL(r.url()).pathname.endsWith('/session-key-envelope')),
        passkeyButton.click(),
      ])
      expect(manifest.status()).toBe(200)
      expect(envelope.status()).toBe(200)
      await expect(page.getByText('Passkey로 받은 임시 키를 브라우저에서 확인했습니다. 재생 버튼을 누르세요.', { exact: true })).toBeVisible({ timeout: 12_000 })
    } catch (cause) {
      const alerts = await page.getByRole('alert').allTextContents()
      throw new Error(`Passkey playback key acquisition failed; APIs=${JSON.stringify(passkeyResponses)} browser=${JSON.stringify(browserDiagnostics)} alerts=${JSON.stringify(alerts)}`, { cause })
    }
    page.off('response', observePasskeyResponse)
    const video = page.locator('video')
    await expect(video).toBeVisible()
    await video.evaluate(element => {
      const media = element as HTMLVideoElement
      media.muted = true
      void media.play().catch(() => undefined)
    })
    await page.waitForFunction(() => {
      const media = document.querySelector('video')
      return Boolean(media && media.readyState >= HTMLMediaElement.HAVE_METADATA && media.duration > 2.5)
    }, undefined, { timeout: 15_000 })
    const result = await video.evaluate(async element => {
      const media = element as HTMLVideoElement
      await new Promise<void>((resolve, reject) => {
        const timer = window.setTimeout(() => reject(new Error('cross-identity video did not advance')), 5_000)
        const check = () => {
          if (media.currentTime >= 0.2) { window.clearTimeout(timer); media.removeEventListener('timeupdate', check); resolve() }
        }
        media.addEventListener('timeupdate', check)
      })
      media.pause()
      const seeked = new Promise<void>(resolve => media.addEventListener('seeked', () => resolve(), { once: true }))
      media.currentTime = Math.min(2.2, media.duration - 0.2)
      await seeked
      return { duration: media.duration, currentTime: media.currentTime }
    })
    expect(result.duration).toBeGreaterThan(2.5)
    expect(result.currentTime).toBeGreaterThan(2)
    expect(ciphertextResponses).toHaveLength(4)
    expect(ciphertextResponses.every(response => response.status === 200)).toBe(true)
    expect(new Set(ciphertextResponses.map(response => response.path)).size).toBe(4)

    // Revoke on B with a normal signed event, then make A fetch and apply the
    // current agreed authority history. A's production capabilities API must
    // stop advertising the grant; a direct head request is supplemental proof
    // that the server rejects the revoked chain too.
    const revoked = await nodeB.evaluate(async ({ phrase, ownerSubjectID, grantHash }) => {
      const harness = (window as unknown as { IRCrossIdentityAuthorityTest: { revokeCrossIdentityPlaybackGrant: (phrase: string, subjectID: string, grantHash: string) => Promise<unknown> } }).IRCrossIdentityAuthorityTest
      await harness.revokeCrossIdentityPlaybackGrant(phrase, ownerSubjectID, grantHash)
      return true
    }, { phrase: nodeBIdentity.phrase, ownerSubjectID: authority.ownerSubjectID, grantHash: authority.grantHash })
    expect(revoked).toBe(true)
    await gotoOn(page, nodeAURL, '/account/security')
    await page.getByLabel('동기화할 OwnerSubject ID').fill(authority.ownerSubjectID)
    await page.getByRole('button', { name: '서명 이력 동기화' }).click()
    await expect(page.getByText('모든 Discovery 제공자가 동의한 서명 OwnerSubject 이력을 가져왔습니다.', { exact: true })).toBeVisible()
    const capabilitiesResponse = await page.request.get(new URL('/api/peer-archives/capabilities', nodeAURL).href)
    expect(capabilitiesResponse.ok()).toBe(true)
    const capabilities = await capabilitiesResponse.json() as { capabilities: Array<{ grant_hash: string }> }
    expect(capabilities.capabilities.some(item => item.grant_hash === authority.grantHash)).toBe(false)
    const denied = await page.request.get(new URL(`/api/peer-archives/${encodeURIComponent(nodeBIdentity.nodeID)}/head?owner_subject_id=${encodeURIComponent(authority.ownerSubjectID)}&archive_id=${encodeURIComponent(archiveID)}&grant_hash=${encodeURIComponent(authority.grantHash)}`, nodeAURL).href)
    expect([httpStatusForbidden, httpStatusNotFound]).toContain(denied.status())
  } finally {
    await nodeBContext.close()
  }
})

const httpStatusForbidden = 403
const httpStatusNotFound = 404
