import { devices, expect, test as base, webkit, type Locator, type Browser, type BrowserContext, type Page } from '@playwright/test'
import { createHash } from 'node:crypto'
import { open, readFile, readdir } from 'node:fs/promises'
import { resolve } from 'node:path'
import type { OwnerAuthoritySubject, PeerArchiveCapabilities } from '../src/types/api'

// Chrome owns the virtual WebAuthn authenticator. The receiving Recorder
// needs no CDP hooks and can exercise the full product UI in mobile WebKit.
const test = base.extend<{ receiver: Browser }>({
  receiver: async ({ browser }, provide) => {
    if (process.env.IR_E2E_WEBKIT_RECEIVER !== '1') return provide(browser)
    const mobile = await webkit.launch({ channel: 'webkit' })
    try {
      await provide(mobile)
    } finally {
      await mobile.close()
    }
  },
})

const recordingID = 'eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee'
const password = 'browser-e2e-strong-password'

async function verifyPlaybackAndSeek(video: Locator) {
  // The player can be visible before HLS attaches its MediaSource. Start
  // only once the current source has metadata, and propagate play failures.
  await video.scrollIntoViewIfNeeded()
  await expect.poll(() => video.evaluate(element => {
    const media = element as HTMLVideoElement
    return media.readyState >= HTMLMediaElement.HAVE_METADATA && media.duration > 2.5
  }), { timeout: 20_000 }).toBe(true)
  await video.evaluate(async element => {
    const media = element as HTMLVideoElement
    media.muted = true
    await media.play()
  })
  await expect.poll(() => video.evaluate(element => (element as HTMLVideoElement).currentTime)).toBeGreaterThan(0.2)
  await video.evaluate(element => {
    const media = element as HTMLVideoElement
    media.pause()
    media.currentTime = 2.25
  })
  await expect.poll(() => video.evaluate(element => {
    const media = element as HTMLVideoElement
    return !media.seeking && !media.error && media.readyState >= HTMLMediaElement.HAVE_CURRENT_DATA && Math.abs(media.currentTime - 2.25) < 0.15
  })).toBe(true)
}

async function grantReplicaAccess(page: Page, phrase: string, source: string, provider: string, archiveID: string, viewSnapshot?: string) {
  const recovery = page.getByLabel('24개 복구 단어')
  const controls = page.getByRole('group', { name: '아카이브 Capability 발급', exact: true })
  async function submit(label: string): Promise<OwnerAuthoritySubject> {
    const [response] = await Promise.all([
      page.waitForResponse(r => new URL(r.url()).pathname === '/api/owner-authority/events' && r.request().method() === 'POST'),
      page.getByRole('button', { name: label, exact: true }).click(),
    ])
    expect(response.ok(), label).toBe(true)
    await expect.poll(async () => (await recovery.inputValue()).length).toBe(0)
    return response.json()
  }

  await recovery.fill(phrase)
  const created = await submit('OwnerSubject 만들기')
  await recovery.fill(phrase)
  await controls.getByLabel('녹화 ID', { exact: true }).fill(recordingID)
  await controls.getByRole('button', { name: '봉인된 스냅샷 조회' }).click()
  await expect(controls.getByLabel('Archive ID', { exact: true })).toHaveValue(archiveID)
  const claimed = await submit('선택한 아카이브 연결')
  expect(claimed.archive_ids).toContain(archiveID)

  async function grant(node: string, actions: string[]) {
    await recovery.fill(phrase)
    await controls.getByLabel('대상 Identity 또는 Node ID').fill(node)
    // Exercise a least-privilege viewer without narrowing the independent
    // replication, restore or archive-wide tombstone grants.
    await controls.getByLabel('선택적 Snapshot ID').fill(actions.includes('보기') ? viewSnapshot ?? '' : '')
    for (const name of ['보기', '복제', '삭제 승인', '복호화 복원']) {
      await controls.getByRole('checkbox', { name, exact: true }).setChecked(actions.includes(name))
    }
    const updated = await submit('아카이브 Capability 발급')
    expect(updated.subject.subject_id).toBe(created.subject.subject_id)
    return updated
  }
  if (viewSnapshot) await grant(source, ['보기'])
  await grant(provider, ['보기'])
  await grant(source, ['복제', '삭제 승인'])
  await grant(provider, ['복제'])
  const updated = await grant(provider, ['복호화 복원'])
  const restore = updated.grants.find(g => g.audience.id === provider && g.archive_id === archiveID && g.actions.includes('archive.restore'))
  if (!restore) throw new Error('UI did not issue destination restore capability')
  return { ownerSubjectID: created.subject.subject_id, restoreGrantHash: restore.grant_hash }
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

async function connectSameIdentityPeer(page: Page, identityID: string, nodeID: string, expected = 204): Promise<void> {
  const result = await page.evaluate(async ({ identityID, nodeID }) => {
    const session = await fetch('/api/auth/session', { credentials: 'same-origin' }).then(response => response.json()) as { csrf_token?: string }
    const response = await fetch('/api/peer-sessions', {
      method: 'POST', credentials: 'same-origin',
      headers: { 'Content-Type': 'application/json', 'X-CSRF-Token': session.csrf_token ?? '' },
      body: JSON.stringify({ identity_id: identityID, node_id: nodeID }),
    })
    return { status: response.status, body: await response.text() }
  }, { identityID, nodeID })
  expect(result.status, `authenticated same-identity peer API: ${result.status}`).toBe(expected)
  if (expected === 502) expect(result.body).toContain('peer_connection_failed')
}

async function nodePage(browser: Browser, url: string): Promise<{ context: BrowserContext; page: Page }> {
  const context = await browser.newContext({
    ...(browser.browserType().name() === 'webkit' ? devices['iPhone 13'] : {}),
    locale: 'ko-KR', ignoreHTTPSErrors: true,
  })
  // Surface the stalled operation before the test-wide timeout starts
  // tearing down both browsers. Never log credential or request bodies.
  context.setDefaultTimeout(45_000)
  const page = await context.newPage()
  await signIn(page, `${url}/login`)
  return { context, page }
}

const transferScenario = process.env.IR_E2E_REKEY_TRANSFER === '1'

async function verifyTransfer(browser: Browser, sourcePage: Page, source: Awaited<ReturnType<typeof createIdentity>>,
  subjectID: string, archiveID: string, previousEpoch: string, dataDir: string) {
  const url = (await readFile(resolve(dataDir, 'e2e-https-url'), 'utf8')).trim()
  const recipient = await nodePage(browser, url)
  const destination = recipient.page
  async function download(page: Page, label: string) {
    const button = page.getByRole('button', { name: label, exact: true })
    await expect(button).toBeEnabled()
    const [file] = await Promise.all([
      // Verification reads every object over the authenticated peer channel.
      // Use the scenario deadline and fail immediately on a product alert.
      Promise.race([
        page.waitForEvent('download'),
        page.getByRole('alert').first().waitFor().then(() => { throw new Error(`Product rejected ${label}`) }),
      ]),
      button.click(),
    ])
    const path = await file.path()
    if (!path) throw new Error('signed file not downloaded')
    return { name: file.suggestedFilename(), mimeType: 'application/json', buffer: await readFile(path) }
  }
  async function syncSubject(page: Page): Promise<OwnerAuthoritySubject> {
    await page.goto(new URL('/account/security', page.url()).href)
    await page.getByLabel('동기화할 OwnerSubject ID').fill(subjectID)
    const [response] = await Promise.all([
      page.waitForResponse(r => new URL(r.url()).pathname === `/api/owner-authority/subjects/${subjectID}/sync` && r.request().method() === 'POST'),
      page.getByRole('button', { name: '서명 이력 동기화' }).click(),
    ])
    expect(response.ok()).toBe(true)
    await expect(page.getByText('모든 Discovery 제공자가 동의한 서명 OwnerSubject 이력을 가져왔습니다.', { exact: true })).toBeVisible()
    return response.json()
  }
  try {
    const next = await createIdentity(destination, recipient.context, url)
    expect(next.identityID).not.toBe(source.identityID)
    const original = sourcePage.getByLabel('24개 복구 단어')
    const incoming = destination.getByLabel('24개 복구 단어')
    const controls = sourcePage.getByRole('group', { name: '아카이브 Capability 발급', exact: true })
    // Recover publication from the persisted subject after navigation,
    // before supplying any recovery material or issuing a successor.
    const savedHead = await sourcePage.request.get(new URL(`/api/owner-authority/subjects/${subjectID}`, sourcePage.url()).href)
    expect(savedHead.status()).toBe(200)
    const saved = await savedHead.json() as OwnerAuthoritySubject
    await expect(original).toHaveValue('')
    const path = `/api/owner-authority/subjects/${subjectID}/republish`
    const [retry] = await Promise.all([
      sourcePage.waitForResponse(r => new URL(r.url()).pathname === path && r.request().method() === 'POST'),
      sourcePage.getByRole('button', { name: '저장된 서명 이력 다시 게시', exact: true }).click(),
    ])
    expect(retry.request().postData()).toBeNull()
    expect(retry.request().headers()['if-match']).toBe(`"${saved.head_hash}"`)
    expect(retry.status()).toBe(200)
    expect(await retry.json()).toMatchObject({ head_hash: saved.head_hash, sequence: saved.sequence, frozen: false })
    await expect(sourcePage.getByText(`${subjectID}의 서명 이력을 설정된 대상에 다시 게시했습니다.`)).toBeVisible()
    await original.fill(source.phrase)
    await controls.getByLabel('녹화 ID', { exact: true }).fill(recordingID)
    await controls.getByRole('button', { name: '봉인된 스냅샷 조회' }).click()
    await expect(controls.getByLabel('Archive ID', { exact: true })).toHaveValue(archiveID)
    for (const [nodeID, actions] of [[source.nodeID, ['복제', '아카이브 키 회전']], [next.nodeID, ['보기']]] as const) {
      await original.fill(source.phrase)
      await controls.getByLabel('대상 Identity 또는 Node ID').fill(nodeID)
      await controls.getByLabel('선택적 Snapshot ID').clear()
      for (const name of ['보기', '복제', '아카이브 키 회전']) {
        await controls.getByRole('checkbox', { name, exact: true }).setChecked(actions.some(action => action === name))
      }
      const response = sourcePage.waitForResponse(r => new URL(r.url()).pathname === '/api/owner-authority/events' && r.request().method() === 'POST')
      await controls.getByRole('button', { name: '아카이브 Capability 발급', exact: true }).click()
      const issued = await response
      if (issued.status() !== 200) {
        const code = (await issued.json().catch(() => null))?.error_code
        const reason = typeof code === 'string' && /^owner_authority_[a-z_]{1,48}$/.test(code) ? code : 'unknown'
        throw new Error(`Capability issuance (${nodeID === source.nodeID ? 'source' : 'recipient'}) failed: ${issued.status()} ${reason}`)
      }
      await expect.poll(async () => (await original.inputValue()).length).toBe(0)
    }
    const before = await syncSubject(destination)
    expect(before.subject.controller.id).toBe(source.identityID)
    expect(before.grants.length).toBeGreaterThan(0)
    async function connectRecipient() {
      await destination.getByLabel('상대 Global Identity ID').fill(source.identityID)
      await destination.getByLabel('상대 Node ID').fill(source.nodeID)
      const [connection] = await Promise.all([
        destination.waitForResponse(r => new URL(r.url()).pathname === '/api/peer-sessions' && r.request().method() === 'POST'),
        destination.getByRole('button', { name: '다른 신원에 연결' }).click(),
      ])
      // An incoming authenticated attach may win a simultaneous outbound connect.
      expect([204, 409]).toContain(connection.status())
      return connection.status()
    }
    const connectionStatus = await connectRecipient()
    async function connected(page: Page, remote: { identityID: string; nodeID: string }) {
      const response = await page.request.get(new URL('/api/peer-sessions', page.url()).href)
      expect(response.status()).toBe(200)
      const state = await response.json() as { sessions: Array<{ identity_id: string; node_id: string }> }
      return state.sessions.some(s => s.identity_id === remote.identityID && s.node_id === remote.nodeID)
    }
    await expect.poll(() => Promise.all([connected(destination, source), connected(sourcePage, next)])).toEqual([true, true])
    if (connectionStatus === 409) await destination.reload()
    const preparation = sourcePage.getByRole('region', { name: '소유권 이전 전 아카이브 재키잉' })
    await preparation.getByLabel('재키잉할 녹화 ID').fill(recordingID)
    await preparation.getByRole('button', { name: '봉인 Archive 조회' }).click()
    await preparation.getByLabel('현재 저장된 키 epoch').fill(previousEpoch)
    await preparation.getByLabel('수신 Global Identity ID').fill(next.identityID)
    await preparation.getByLabel('수신자 위임 Node ID').fill(next.nodeID)
    await original.fill(source.phrase)
    const prepared = await download(sourcePage, '이 Archive 기록 재키잉 및 준비 파일 다운로드')
    await destination.getByLabel('source가 만든 재키잉 준비 JSON').setInputFiles(prepared)
    await incoming.fill(next.phrase)
    // Record paths only. No query parameters, envelopes or key material.
    const reads: string[] = []
    function observeRead(raw: string, phase: string) {
      const path = new URL(raw).pathname
      if (path.startsWith('/api/peer-archives/') && /\/(manifest|key-envelope)$/u.test(path)) {
        reads.push(`${phase} ${path.split('/').at(-1)}`)
      }
    }
    destination.on('request', r => observeRead(r.url(), 'start'))
    destination.on('response', r => observeRead(r.url(), 'reply'))
    const evidence = await download(destination, '전체 Archive history 검증 후 evidence 다운로드')
    expect(reads).toEqual([
      'start key-envelope', 'reply key-envelope',
      'start manifest', 'reply manifest',
      'start manifest', 'reply manifest',
    ])
    const transfer = sourcePage.getByRole('region', { name: 'OwnerSubject 소유권 이전' })
    await transfer.getByLabel('수신 Global Identity ID').fill(next.identityID)
    await original.fill(source.phrase)
    const offer = await download(sourcePage, '서명된 이전 제안 다운로드')
    await destination.getByLabel('서명된 이전 제안 파일').setInputFiles(offer)
    await incoming.fill(next.phrase)
    const signed = await download(destination, '제안 검증 후 수락 서명 다운로드')
    await transfer.getByLabel('수신자가 서명한 수락 파일').setInputFiles(signed)
    await original.fill(source.phrase)
    await transfer.getByRole('button', { name: '양측 동의 검증 후 소유권 이전 적용' }).click()
    await expect(sourcePage.getByText(/양측 서명된 이전이 기록되었습니다/u)).toBeVisible()
    const locked = await syncSubject(destination)
    expect(locked.subject.controller.id).toBe(next.identityID)
    expect(locked.grants).toEqual([])
    expect(locked.rekey_required_archives).toEqual([archiveID])
    expect(locked.rekey_required_since_event_hash).toBe(locked.head_hash)
    await destination.getByLabel('검증된 Archive evidence JSON 파일들').setInputFiles(evidence)
    await incoming.fill(next.phrase)
    const result = destination.waitForResponse(r => new URL(r.url()).pathname === '/api/owner-authority/events' && r.request().method() === 'POST')
    await destination.getByRole('button', { name: '모든 pending Archive 완료 서명' }).click()
    const completed = await result
    if (!completed.ok()) {
      const body: unknown = await completed.json().catch(() => null)
      const code = body && typeof body === 'object' && 'error_code' in body ? body.error_code : undefined
      const safe = typeof code === 'string' && /^(owner_authority_[a-z_]+|archive_rekey_required|permission_denied|audit_unavailable)$/u.test(code)
      throw new Error(`Rekey completion failed (HTTP ${completed.status()}, ${safe ? code : 'unknown'})`)
    }
    const verified = await completed.json() as OwnerAuthoritySubject
    expect(verified.subject.controller.id).toBe(next.identityID)
    expect(verified.archive_ids).toContain(archiveID)
    expect(verified.rekey_required_archives).toEqual([])
    expect(verified.grants).toEqual([])
    expect(verified.head_hash).not.toBe(locked.head_hash)
    const former = await syncSubject(sourcePage)
    expect(former.head_hash).toBe(verified.head_hash)
    expect(former.subject.controller.id).toBe(next.identityID)
    expect(former.grants).toEqual([])
    // Observe both inventories while the old capability is no longer valid
    // and before any replacement grants could mask a retained session.
    await expect.poll(() => Promise.all([connected(destination, source), connected(sourcePage, next)])).toEqual([false, false])

    // Transfer alone never confers a session. The new owner explicitly
    // authorizes the supplier for replication and its own Node for viewing.
    const issuance = destination.getByRole('group', { name: '아카이브 Capability 발급', exact: true })
    for (const [target, action] of [[source.nodeID, '복제'], [next.nodeID, '보기']] as const) {
      await incoming.fill(next.phrase)
      await issuance.getByLabel('Archive ID', { exact: true }).fill(archiveID)
      await issuance.getByLabel('대상 Identity 또는 Node ID').fill(target)
      for (const name of ['보기', '복제', '삭제 승인', '복호화 복원', '아카이브 키 회전']) {
        await issuance.getByRole('checkbox', { name, exact: true }).setChecked(name === action)
      }
      const [issued] = await Promise.all([
        destination.waitForResponse(r => new URL(r.url()).pathname === '/api/owner-authority/events' && r.request().method() === 'POST'),
        issuance.getByRole('button', { name: '아카이브 Capability 발급', exact: true }).click(),
      ])
      expect(issued.status()).toBe(200)
      await expect.poll(async () => (await incoming.inputValue()).length).toBe(0)
    }
    const updated = await syncSubject(sourcePage)
    expect(updated.grants).toHaveLength(2)
    expect(await connectRecipient()).toBe(204)
    await expect.poll(() => Promise.all([connected(destination, source), connected(sourcePage, next)])).toEqual([true, true])
    const { verification } = JSON.parse(prepared.buffer.toString('utf8')) as {
      verification: { new_key_epoch: string; head_snapshot_id: string }
    }
    expect(BigInt(verification.new_key_epoch)).toBeGreaterThan(BigInt(previousEpoch))
    const management = await recipient.context.newPage()
    await destination.bringToFront()
    await destination.goto(`${url}/recordings`)
    const [head] = await Promise.all([
      destination.waitForResponse(r => new URL(r.url()).pathname.endsWith(`/peer-archives/${source.nodeID}/head`), { timeout: 20_000 }),
      destination.getByRole('button', { name: '스냅샷 목록 불러오기' }).click({ timeout: 15_000 }),
    ])
    expect(head.status()).toBe(200)
    await expect(destination.getByText(verification.head_snapshot_id, { exact: true }).first()).toBeVisible()
    const snapshotPath = `/api/peer-archives/${source.nodeID}/snapshots/${verification.head_snapshot_id}`
    let ciphertextURL = ''
    destination.on('response', response => {
      if (ciphertextURL || response.status() !== 200 || response.request().method() !== 'GET') return
      const read = new URL(response.url())
      if (read.origin === new URL(url).origin && read.pathname.startsWith(`${snapshotPath}/objects/`) &&
          read.searchParams.get('key_epoch') === verification.new_key_epoch) ciphertextURL = read.href
    })
    const [key, mediaManifest] = await Promise.all([
      destination.waitForResponse(r => new URL(r.url()).pathname.endsWith('/session-key-envelope'), { timeout: 30_000 }),
      destination.waitForResponse(r => new URL(r.url()).pathname === `${snapshotPath}/manifest`),
      destination.getByRole('button', { name: 'Passkey로 재생 키 받기' }).click(),
    ])
    expect(key.status()).toBe(200)
    await expect(destination.getByText(`확인된 키 Epoch: ${verification.new_key_epoch}`)).toBeVisible()
    const playback = destination.locator('video')
    await verifyPlaybackAndSeek(playback)
    expect(mediaManifest.status()).toBe(200)
    expect(Boolean(ciphertextURL)).toBe(true)
    const stale = new URL(mediaManifest.url())
    expect(stale.searchParams.get('key_epoch')).toBe(verification.new_key_epoch)
    stale.searchParams.set('key_epoch', previousEpoch)
    expect((await destination.request.get(stale.href)).status()).toBe(403)

    const supplier = updated.grants.find(g => g.audience.id === source.nodeID && g.actions.includes('archive.replicate'))
    if (!supplier) throw new Error('missing post-transfer supplier grant')
    // Keep the recipient player mounted. Navigation in that tab would
    // dispose its keys independently of the supplier revocation.
    await management.goto(`${url}/account/security`)
    await management.getByLabel('24개 복구 단어').fill(next.phrase)
    const row = management.locator('div').filter({
      has: management.locator(':scope > span').filter({ hasText: supplier.grant_hash }),
    })
    await expect(playback).toBeVisible()
    expect(await destination.evaluate(() => document.visibilityState)).toBe('visible')
    const currentView = async () => {
      const response = await destination.request.get(new URL('/api/peer-archives/capabilities', url).href)
      expect(response.status()).toBe(200)
      const state = await response.json() as PeerArchiveCapabilities
      const view = state.capabilities.find(item => item.archive_id === archiveID && item.owner_subject_id === subjectID)
      if (!view) throw new Error('Recipient view grant unexpectedly absent')
      return view.supplier_node_ids ?? []
    }
    expect(await currentView()).toContain(source.nodeID)
    management.once('dialog', dialog => dialog.accept())
    await row.getByRole('button', { name: '권한 폐기', exact: true }).click()
    await expect(management.getByText('Capability를 폐기했습니다.', { exact: true })).toBeVisible()
    expect(await currentView()).not.toContain(source.nodeID)
    await expect(playback).toBeHidden({ timeout: 15_000 })
    await expect(destination.getByText(`확인된 키 Epoch: ${verification.new_key_epoch}`)).toHaveCount(0)
    expect(await playback.evaluate(video => video.hasAttribute('src'))).toBe(false)
    expect(await destination.evaluate(() => document.visibilityState)).toBe('visible')
    // Replay the successful reads verbatim, including the exact ciphertext range.
    for (const readURL of [head.url(), mediaManifest.url(), ciphertextURL]) {
      const denied = await destination.request.get(readURL, { maxRedirects: 0 }).catch(() => {
        throw new Error('Post-revocation archive read failed before receiving an HTTP response')
      })
      expect(denied.status()).toBe(409)
      const body: unknown = await denied.json().catch(() => null)
      expect(Boolean(body && typeof body === 'object' && 'error_code' in body && body.error_code === 'peer_session_not_connected')).toBe(true)
    }
    // The new controller has no local Recording ID. Its own archive-wide
    // grant can authorize a decision, never a claim about old providers.
    const deletion = management.getByRole('group', { name: '아카이브 Capability 발급', exact: true })
    await management.getByLabel('24개 복구 단어').fill(next.phrase)
    await deletion.getByLabel('Archive ID', { exact: true }).fill(archiveID)
    await deletion.getByLabel('대상 Identity 또는 Node ID').fill(next.nodeID)
    for (const action of ['보기', '복제', '삭제 승인', '복호화 복원', '아카이브 키 회전']) {
      await deletion.getByRole('checkbox', { name: action, exact: true }).setChecked(action === '복제' || action === '삭제 승인')
    }
    const [issued] = await Promise.all([
      management.waitForResponse(r => new URL(r.url()).pathname === '/api/owner-authority/events' && r.request().method() === 'POST'),
      deletion.getByRole('button', { name: '아카이브 Capability 발급', exact: true }).click(),
    ])
    expect(issued.status()).toBe(200)
    await management.getByLabel('소유한 아카이브에서 선택').selectOption(archiveID)
    await expect(management.getByLabel('대상 녹화 ID', { exact: true })).toHaveValue('')
    management.once('dialog', dialog => dialog.accept())
    const [decision] = await Promise.all([
      management.waitForResponse(r => new URL(r.url()).pathname === '/api/replica-tombstones' && r.request().method() === 'POST'),
      management.getByRole('button', { name: '삭제 결정 기록 및 전달', exact: true }).click(),
    ])
    expect(decision.status()).toBe(200)
    expect(await decision.json()).toMatchObject({
      archive_id: archiveID, local_decision: 'durable', physical_deletion_performed: false, peers: [],
    })
    await expect(management.getByText(/원격 복제본 삭제는 확인되지 않았습니다/u)).toBeVisible()
    await management.reload()
    const reopened = await management.request.get(new URL('/api/replica-leases', url).href)
    expect(reopened.status()).toBe(200)
    expect((await reopened.json()).tombstones).toContainEqual(expect.objectContaining({ archive_id: archiveID, frozen: false }))
  } finally {
    await recipient.context.close()
  }
}

test(transferScenario ? 'real capture → replication → renewal → encrypted playback → local restore → rekey → recipient verification → transfer' : 'same-host processes: signed Offer → recipient inbox → import → encrypted playback → local restore → revoke → tombstone → node restart', async ({ browser, receiver, request }) => {
  test.setTimeout(transferScenario ? 360_000 : 240_000)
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
  const c = await nodePage(receiver, nodeCURL)
  try {
    const source = await createIdentity(b.page, b.context, nodeBURL)
    const captured = await b.page.request.get(new URL(`/api/recordings/${recordingID}/archive/snapshot`, nodeBURL).href)
    expect(captured.status()).toBe(200)
    const snapshot = await captured.json() as { archive_id: string; snapshot_id: string }
    expect(snapshot).toMatchObject({ recording_id: recordingID, object_count: 4 })
    const archiveID = snapshot.archive_id
    // The provider opens its lease store before a user creates the Node Key.
    await c.page.goto(`${nodeCURL}/account/security`)
    const created = c.page.waitForResponse(response => response.url().endsWith('/api/node-identity/create'))
    await c.page.getByRole('button', { name: '이 설치의 Node Key 만들기' }).click()
    expect((await created).status()).toBe(201)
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

    const viewSnapshot = receiver.browserType().name() === 'webkit' ? snapshot.snapshot_id : undefined
    const authority = await grantReplicaAccess(b.page, source.phrase, source.nodeID, cNode.node.node_id, archiveID, viewSnapshot)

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
      expect(sessions.ok(), `Node ${label} peer manager readiness: ${sessions.status()}`).toBe(true)
    }
    if (!transferScenario) await connectSameIdentityPeer(c.page, source.identityID, source.nodeID)
    const expectedRoute = process.env.IR_E2E_RELAY_ONLY === '1' ? 'relay' : 'direct'
    type ObservedSessions = { sessions: Array<{ identity_id: string; node_id: string; ice_route?: string }> }
    const expectConnected = () => expect.poll(async () => {
      const [sourceResponse, targetResponse] = await Promise.all([
        b.page.request.get(new URL('/api/peer-sessions', nodeBURL).href),
        c.page.request.get(new URL('/api/peer-sessions', nodeCURL).href),
      ])
      if (!sourceResponse.ok() || !targetResponse.ok()) return false
      const [sourceState, targetState] = await Promise.all([sourceResponse.json(), targetResponse.json()]) as [ObservedSessions, ObservedSessions]
      return sourceState.sessions.some(item => item.identity_id === source.identityID && item.node_id === cNode.node.node_id && item.ice_route === expectedRoute) &&
        targetState.sessions.some(item => item.identity_id === source.identityID && item.node_id === source.nodeID && item.ice_route === expectedRoute)
    }, { timeout: 20_000 }).toBe(true)

    const disconnectSource = async () => {
      const closed = await b.page.evaluate(async nodeID => {
        const auth = await fetch('/api/auth/session').then(r => r.json()) as { csrf_token: string }
        return (await fetch('/api/peer-sessions/' + encodeURIComponent(nodeID), {
          method: 'DELETE', headers: { 'X-CSRF-Token': auth.csrf_token },
        })).status
      }, cNode.node.node_id)
      expect(closed).toBe(204)
    }
    await expectConnected()
    if (transferScenario) {
      // DELETE removes the source session before returning. Never POST a
      // connection here. Both processes must converge again on their own.
      await disconnectSource()
      await expectConnected()
      console.info('replica lifecycle: automatic peer redial verified')
    }
    console.info('replica lifecycle: reciprocal ICE verified')
    await b.page.goto(`${nodeBURL}/account/security`)
    await b.page.getByLabel('24개 복구 단어').fill(source.phrase)
    await expect(b.page.getByText(expectedRoute === 'relay' ? 'TURN 중계' : '직접 연결', { exact: true }).first()).toBeVisible()
    await b.page.getByLabel('암호화할 녹화 ID').fill(recordingID)
    await b.page.getByRole('button', { name: '봉인된 스냅샷 확인' }).click()
    await expect(b.page.getByText(new RegExp(`${archiveID} · snap_`, 'u'))).toBeVisible()
    await b.page.getByLabel('복제본을 보관할 위임 Node').selectOption(cNode.node.node_id)
    const offerPromise = b.page.waitForResponse(response => response.url().includes(`/api/recordings/${recordingID}/replicas/offers`) && response.request().method() === 'POST')
    await b.page.getByRole('button', { name: '암호화하고 서명된 복제 Offer 만들기' }).click()
    console.info('replica lifecycle: source offer requested')
    const offerResponse = await offerPromise
    expect(offerResponse.status(), 'Offer API').toBe(200)
    const offer = await offerResponse.json() as { lease: { lease_id: string; snapshot_id: string; key_epoch: string }; manifest: { objects: unknown[] } }
    expect(offer.lease.snapshot_id).toBe(snapshot.snapshot_id)
    expect(offer.manifest.objects).toHaveLength(4)
    const sourceLeases = await (await b.page.request.get(new URL('/api/replica-leases', nodeBURL).href)).json() as { leases: Array<{ lease_id: string; status: string }> }
    expect(sourceLeases.leases.find(item => item.lease_id === offer.lease.lease_id)?.status).toBe('offered')

    await c.page.goto(`${nodeCURL}/account/security`)
    const before = await (await c.page.request.get(new URL('/api/replica-leases', nodeCURL).href)).json() as { leases: Array<{ lease_id: string }> }
    expect(before.leases.some(item => item.lease_id === offer.lease.lease_id)).toBe(false)
    const features = await c.page.evaluate(() => ({
      secure: window.isSecureContext, credentials: 'credentials' in navigator,
    }))
    console.info('replica lifecycle: offer persisted, receiver features', features)
    expect(features.secure).toBe(true)
    await c.page.getByLabel('복제본 원본 Node').selectOption(source.nodeID)
    await c.page.getByLabel('수신 Archive ID').selectOption(archiveID)
    const inboxPromise = c.page.waitForResponse(response => response.url().includes(`/api/peer-archives/${source.nodeID}/replica-offers?`) && response.request().method() === 'GET')
    await c.page.getByRole('button', { name: '선택한 Node에서 대기 중인 Offer 찾기' }).click()
    console.info('replica lifecycle: recipient inbox requested')
    const inboxResponse = await inboxPromise
    expect(inboxResponse.status()).toBe(200)
    const listed = (await inboxResponse.json() as { offers: Array<{ lease_id: string; offer_hash: string; key_epoch: string; expires_at: string }> }).offers
    const selected = listed.find(item => item.lease_id === offer.lease.lease_id)
    expect(selected?.offer_hash).toBeTruthy()
    await expect(c.page.getByText(`키 세대 ${selected?.key_epoch} · 최초 만료 ${selected?.expires_at}`, { exact: true })).toBeVisible()
    await expect(c.page.getByText(/소유자 승인 방식의 계약은/)).toBeVisible()
    await expect(c.page.getByText(offer.lease.lease_id, { exact: true })).toBeVisible()
    await c.page.getByRole('button', { name: '이 Offer 사용' }).click()
    // Selecting an offer in the inbox is not storage consent.
    const preview = await c.page.request.get(new URL('/api/replica-leases', nodeCURL).href)
    expect(preview.status()).toBe(200)
    const previewState = await preview.json() as typeof before
    expect(previewState.leases.some(item => item.lease_id === offer.lease.lease_id)).toBe(false)
    const importPromise = c.page.waitForResponse(response => response.url().endsWith('/api/replica-imports') && response.request().method() === 'POST')
    await c.page.getByRole('button', { name: '서명 Offer 확인 및 암호문 가져오기' }).click()
    const importedResponse = await importPromise
    expect(importedResponse.request().postDataJSON().expected_offer).toMatchObject({
      offer_hash: selected?.offer_hash, lease_id: offer.lease.lease_id, object_count: offer.manifest.objects.length,
    })
    expect(importedResponse.status(), `Import API: ${importedResponse.status()}`).toBe(200)
    const imported = await importedResponse.json() as { lease: { lease_id: string; status: string }; snapshot_id: string; objects: number }
    expect(imported.lease).toMatchObject({ lease_id: offer.lease.lease_id, status: 'active' })
    expect(imported.snapshot_id).toBe(offer.lease.snapshot_id)
    expect(imported.objects).toBe(offer.manifest.objects.length)
    const targetLeases = await (await c.page.request.get(new URL('/api/replica-leases', nodeCURL).href)).json() as { leases: Array<{ lease_id: string; status: string; object_count: number; completed_objects: number }> }
    expect(targetLeases.leases.find(item => item.lease_id === offer.lease.lease_id)).toMatchObject({ status: 'active', object_count: offer.manifest.objects.length, completed_objects: offer.manifest.objects.length })

    // Both parties must have committed the same active contract.
    const confirmed = await b.page.request.get(new URL('/api/replica-leases', nodeBURL).href)
    expect(confirmed.status()).toBe(200)
    const confirmedState = await confirmed.json() as typeof sourceLeases
    expect(confirmedState.leases.find(item => item.lease_id === offer.lease.lease_id)?.status).toBe('active')

    if (transferScenario) {
      // The provider has consented and both parties have committed the first term.
      // Only now enable the signed retention policy through the owner UI.
      if (!selected) throw new Error('missing accepted offer')
      const original = { lease_id: selected.lease_id, status: 'active', expires_at: selected.expires_at }
      expect(confirmedState.leases.find(item => item.lease_id === selected.lease_id)).toMatchObject(original)
      expect(targetLeases.leases.find(item => item.lease_id === selected.lease_id)).toMatchObject(original)
      await b.page.getByLabel('24개 복구 단어').fill(source.phrase)
      const policy = b.page.getByRole('region', { name: 'OwnerSubject 복제 보존 정책' })
      await policy.getByLabel('최소 복제본 수 (0–16)').fill('1')
      const [saved] = await Promise.all([
        b.page.waitForResponse(r => new URL(r.url()).pathname === '/api/owner-authority/events' && r.request().method() === 'POST'),
        policy.getByRole('button', { name: '서명된 정책 저장' }).click(),
      ])
      expect(saved.ok()).toBe(true)
      expect((await saved.json()).replication_policy.minimum_replicas).toBe('1')
      await c.page.getByLabel('동기화할 OwnerSubject ID').fill(authority.ownerSubjectID)
      const [sync] = await Promise.all([
        c.page.waitForResponse(r => new URL(r.url()).pathname === `/api/owner-authority/subjects/${authority.ownerSubjectID}/sync` && r.request().method() === 'POST'),
        c.page.getByRole('button', { name: '서명 이력 동기화' }).click(),
      ])
      expect(sync.ok()).toBe(true)
      expect((await sync.json()).replication_policy.minimum_replicas).toBe('1')
      async function committedExpiry(page: Page) {
        const response = await page.request.get(new URL('/api/replica-leases', page.url()).href)
        expect(response.ok()).toBe(true)
        const { leases } = await response.json() as { leases: Array<{ lease_id: string; expires_at: string; status: string }> }
        const matches = leases.filter(item => item.lease_id === offer.lease.lease_id)
        expect(matches).toHaveLength(1)
        expect(matches[0]).toMatchObject({ snapshot_id: offer.lease.snapshot_id, key_epoch: offer.lease.key_epoch })
        if (matches[0].status === 'renewing') {
          expect(matches[0].expires_at).toBe(selected?.expires_at)
          return null
        }
        expect(matches[0].status).toBe('active')
        return matches[0].expires_at
      }
      await expect.poll(async () => {
        const [left, right] = await Promise.all([committedExpiry(b.page), committedExpiry(c.page)])
        return left !== null && left === right && Date.parse(left) > Date.parse(selected.expires_at) + 86_400_000
      }, { timeout: 30_000 }).toBe(true)
      console.info('replica lifecycle: both nodes committed the extended term')
    }

    const providerObjects = resolve(dataDir, 'identity-peer-c', 'cross-replica', 'ciphertexts', 'objects')
    const storedObjects = (await readdir(providerObjects)).filter(name => name.endsWith('.irac'))
    expect(storedObjects).toHaveLength(offer.manifest.objects.length)

    // An acknowledged import can be retried after a lost response. An
    // active lease cannot silently reopen the transfer of a damaged file.
    let repairLease = ''
    if (!transferScenario && process.env.IR_E2E_RELAY_ONLY !== '1') {
      const repeatImport = async () => {
        const retry = c.page.waitForResponse(response => response.url().endsWith('/api/replica-imports') && response.request().method() === 'POST')
        await c.page.getByRole('button', { name: '서명 Offer 확인 및 암호문 가져오기' }).click()
        return retry
      }
      const replay = await repeatImport()
      expect(replay.status()).toBe(200)
      expect(await replay.json()).toMatchObject({ lease: { lease_id: offer.lease.lease_id, status: 'active' } })
      expect(storedObjects.length).toBeGreaterThan(0)
      const target = resolve(providerObjects, storedObjects[0])
      const digest = async () => createHash('sha256').update(await readFile(target)).digest('hex')
      const original = await digest()
      const file = await open(target, 'r+')
      try {
        const offset = (await file.stat()).size - 1
        const byte = Buffer.alloc(1)
        expect((await file.read(byte, 0, 1, offset)).bytesRead).toBe(1)
        byte[0] ^= 1
        expect((await file.write(byte, 0, 1, offset)).bytesWritten).toBe(1)
        await file.sync()
      } finally {
        await file.close()
      }
      const damaged = await digest()
      expect(damaged).not.toBe(original)
      const rejected = await repeatImport()
      expect(rejected.status()).toBe(502)
      expect(await digest()).toBe(damaged)

      // The owner explicitly issues a new lease with the same durable key
      // epoch. No key material is extracted from the initial HTTPS request.
      await b.page.reload()
      await b.page.getByLabel('암호화할 녹화 ID').fill(recordingID)
      await b.page.getByRole('button', { name: '봉인된 스냅샷 확인' }).click()
      await b.page.getByLabel('복제본을 보관할 위임 Node').selectOption(cNode.node.node_id)
      const repairOffer = b.page.waitForResponse(response => response.url().endsWith(`/api/recordings/${recordingID}/replicas/offers`) && response.request().method() === 'POST')
      await b.page.getByRole('button', { name: `손상 복구용 새 Offer 만들기 · 키 세대 ${selected?.key_epoch}` }).click()
      const repair = await repairOffer
      expect(repair.status()).toBe(200)
      expect(Object.keys(repair.request().postDataJSON()).sort()).toEqual(['grant_hash', 'key_epoch', 'lease_id', 'owner_subject_id', 'provider_node_id'])
      const replacement = await repair.json() as typeof offer
      expect(replacement.lease.snapshot_id).toBe(offer.lease.snapshot_id)
      expect(replacement.lease.key_epoch).toBe(offer.lease.key_epoch)
      repairLease = replacement.lease.lease_id
      expect(repairLease).not.toBe(offer.lease.lease_id)
      expect(await digest()).toBe(damaged)
      await c.page.getByRole('button', { name: '선택한 Node에서 대기 중인 Offer 찾기' }).click()
      await expect(c.page.getByText(repairLease, { exact: true })).toBeVisible()
      await c.page.getByRole('button', { name: '이 Offer 사용' }).click()
      const repaired = await repeatImport()
      expect(repaired.status()).toBe(200)
      expect(await repaired.json()).toMatchObject({
        lease: { lease_id: repairLease, status: 'active' }, snapshot_id: offer.lease.snapshot_id,
      })
      expect(await digest()).toBe(original)
      expect((await readdir(providerObjects)).filter(name => name.endsWith('.irac')).sort()).toEqual(storedObjects.sort())
    }

    const leasePanel = c.page.getByRole('region', { name: '복제 계약 현황' })
    for (const label of ['활성', '전송 완료 객체 4 / 4']) {
      const matches = leasePanel.getByText(label, { exact: true })
      await expect(matches).toHaveCount(repairLease ? 2 : 1)
      for (const item of await matches.all()) await expect(item).toBeVisible()
    }
    await expect(leasePanel).toContainText(offer.lease.lease_id)

    if (viewSnapshot) {
      // Reverse the read direction. C has no canonical recording. B must
      // retrieve the exact descriptor, signed envelope and ciphertext from
      // C's imported replica, even though B also has its own local original.
      const remote = `/api/peer-archives/${cNode.node.node_id}/snapshots/${viewSnapshot}`
      await b.page.goto(`${nodeBURL}/recordings`)
      const [descriptor] = await Promise.all([
        b.page.waitForResponse(r => new URL(r.url()).pathname === remote),
        b.page.getByRole('button', { name: '허용된 스냅샷 불러오기' }).click(),
      ])
      expect(descriptor.status()).toBe(200)
      await b.page.getByLabel('Global Identity 복구 문구').fill(source.phrase)
      const [key, media] = await Promise.all([
        b.page.waitForResponse(r => new URL(r.url()).pathname === remote + '/key-envelope'),
        b.page.waitForResponse(r => new URL(r.url()).pathname.startsWith(remote + '/objects/')),
        b.page.getByRole('button', { name: '복호화 재생' }).click(),
      ])
      expect(key.status()).toBe(200)
      expect(media.status()).toBe(200)
      await verifyPlaybackAndSeek(b.page.locator('video'))
      await b.page.goto(`${nodeBURL}/account/security`)
    }

    // Exercise the actual recipient product UI. The archive.view grant above
    // authorizes encrypted playback; the separately signed archive.restore
    // grant authorizes only this destination Node to publish a plaintext copy.
    const capabilityResponse = await c.page.request.get(new URL('/api/peer-archives/capabilities', nodeCURL).href)
    expect(capabilityResponse.ok()).toBe(true)
    const capabilityState = await capabilityResponse.json() as {
      capabilities: Array<{ archive_id: string; grant_hash: string; snapshot_id?: string }>
      restore_capabilities: Array<{ archive_id: string; grant_hash: string }>
    }
    expect(capabilityState.capabilities.some(item => item.archive_id === archiveID && item.snapshot_id === viewSnapshot)).toBe(true)
    expect(capabilityState.restore_capabilities.some(item => item.archive_id === archiveID && item.grant_hash === authority.restoreGrantHash)).toBe(true)

    await c.page.goto(`${nodeCURL}/recordings`)
    const loads: string[] = []
    c.page.on('request', request => {
      const path = new URL(request.url()).pathname
      if (/^\/api\/peer-archives\/[^/]+\/(head|snapshots\/[^/]+)$/u.test(path)) loads.push(path)
    })
    await c.page.getByRole('button', { name: viewSnapshot ? '허용된 스냅샷 불러오기' : '스냅샷 목록 불러오기' }).click()
    await expect(c.page.getByText(offer.lease.snapshot_id, { exact: true }).first()).toBeVisible()
    expect(loads.length).toBeGreaterThan(0)
    expect(loads.every(path => path.endsWith(viewSnapshot ? `/snapshots/${viewSnapshot}` : '/head'))).toBe(true)
    await c.page.getByLabel('Global Identity 복구 문구').fill(source.phrase)
    const encryptedObjects: Array<{ url: string; status: number }> = []
    c.page.on('response', response => {
      const path = new URL(response.url()).pathname
      if (path.includes('/api/peer-archives/') && path.includes('/objects/')) encryptedObjects.push({ url: response.url(), status: response.status() })
    })
    // Key discovery precedes two authenticated peer round trips. Observe
    // both responses separately from the browser's decryption/render step.
    const [manifest, envelope] = await Promise.all([
      c.page.waitForResponse(r => new URL(r.url()).pathname.endsWith(`/snapshots/${offer.lease.snapshot_id}/manifest`)),
      c.page.waitForResponse(r => new URL(r.url()).pathname.endsWith(`/snapshots/${offer.lease.snapshot_id}/key-envelope`)),
      c.page.getByRole('button', { name: '복호화 재생' }).click(),
    ] as const)
    expect(manifest.status()).toBe(200)
    expect(envelope.status()).toBe(200)
    await expect(c.page.getByText('복구 키가 브라우저에서 검증되었습니다. 재생 버튼을 누르세요.', { exact: true })).toBeVisible({ timeout: 15_000 })
    const video = c.page.locator('video')
    await expect(video).toBeVisible()
    await verifyPlaybackAndSeek(video)
    expect(encryptedObjects.length).toBeGreaterThan(0)
    expect(encryptedObjects.every(item => item.status === 200 && item.url.startsWith('https://'))).toBe(true)

    if (!transferScenario) {
      // Close the actual WebRTC session from the source. The receiver must
      // observe transport loss independently, before a new handshake.
      // A Playwright trace could retain the restore key. Keep only numeric
      // media state across detach/reattach so failed seeks are diagnosable.
      const transitions = await video.evaluateHandle(element => {
        const v = element as HTMLVideoElement
        const events: string[] = []
        const sample = (name: string) => {
          const ranges = Array.from({ length: v.buffered.length }, (_, i) => [v.buffered.start(i), v.buffered.end(i)])
          const rect = v.getBoundingClientRect()
          const visible = Math.max(0, Math.min(innerHeight, rect.bottom) - Math.max(0, rect.top))
          events.push(`${name} t=${v.currentTime} ready=${v.readyState} seeking=${v.seeking} ended=${v.ended} paused=${v.paused} error=${v.error?.code ?? 0} buffered=${JSON.stringify(ranges)} visible=${Math.round(visible)}/${Math.round(rect.height)}`)
          if (events.length > 32) events.shift()
        }
        const controller = new AbortController()
        for (const name of ['emptied', 'loadedmetadata', 'loadeddata', 'canplay', 'seeking', 'seeked', 'ended', 'error']) {
          v.addEventListener(name, () => sample(name), { signal: controller.signal })
        }
        sample('before-disconnect')
        return { events, sample, controller }
      })
      await disconnectSource()
      await expect(c.page.getByText('Recorder 연결이 끊겨', { exact: false })).toBeVisible({ timeout: 20_000 })
      await expect(video).toBeHidden()
      await connectSameIdentityPeer(c.page, source.identityID, source.nodeID)
      await expectConnected()
      await expect(c.page.getByText('Recorder 연결이 복구됐습니다.', { exact: false })).toBeVisible({ timeout: 15_000 })
      await expect(video).toBeHidden()
      const beforeResume = encryptedObjects.length
      await c.page.getByLabel('Global Identity 복구 문구').fill(source.phrase)
      const [renewedEnvelope] = await Promise.all([
        c.page.waitForResponse(r => new URL(r.url()).pathname.endsWith(`/snapshots/${offer.lease.snapshot_id}/key-envelope`)),
        c.page.getByRole('button', { name: '복호화 재생' }).click(),
      ])
      expect(renewedEnvelope.status()).toBe(200)
      await expect(video).toBeVisible()
      try {
        await expect(video).toBeInViewport({ ratio: 0.5 })
        await expect.poll(() => video.evaluate(element => {
          const media = element as HTMLVideoElement
          return !media.seeking && !media.error && media.readyState >= HTMLMediaElement.HAVE_CURRENT_DATA && Math.abs(media.currentTime - 2.25) < 0.15
        }), { timeout: 20_000 }).toBe(true)
      } finally {
        const samples = await transitions.evaluate(({ events, sample, controller }) => {
          controller.abort()
          sample('after-reconnect')
          return events
        })
        await transitions.dispose()
        console.log('Replica playback states', samples)
      }
      expect(encryptedObjects.length).toBeGreaterThan(beforeResume)
      expect(encryptedObjects.slice(beforeResume).every(item => item.status === 200 && item.url.startsWith('https://'))).toBe(true)
    }

    await c.page.getByRole('checkbox', { name: '이 장치에 평문 복사본을 저장하는 것을 확인합니다.' }).check()
    const checkPromise = c.page.waitForResponse(response => response.url().endsWith('/api/replica-restores/preflight') && response.request().method() === 'POST')
    const restoreResponsePromise = c.page.waitForResponse(response =>
      response.url().endsWith('/api/replica-restores') && response.request().method() === 'POST',
    )
    await c.page.getByRole('button', { name: '읽기 전용 복사본 복원' }).click()
    const check = await checkPromise
    expect(check.status()).toBe(200)
    expect(Object.keys(check.request().postDataJSON()).sort()).toEqual(['archive_id', 'confirm_plaintext_restore', 'grant_hash', 'key_epoch', 'owner_subject_id', 'snapshot_id'])
    expect(await check.json()).toMatchObject({ local_node_id: cNode.node.node_id, snapshot_id: offer.lease.snapshot_id, key_epoch: offer.lease.key_epoch })
    const restoreResponse = await restoreResponsePromise
    expect(restoreResponse.url()).toMatch(/^https:\/\//u)
    expect(restoreResponse.status(), `restore API status: ${restoreResponse.status()}`).toBe(200)
    const requestBody = restoreResponse.request().postDataJSON() as {
      archive_id: string; snapshot_id: string; grant_hash: string; confirm_plaintext_restore: boolean; data_key: string
    }
    const { data_key: dataKey, ...publicFields } = requestBody
    expect(publicFields).toMatchObject({ archive_id: archiveID, snapshot_id: offer.lease.snapshot_id, grant_hash: authority.restoreGrantHash, confirm_plaintext_restore: true })
    expect(/^[A-Za-z0-9_-]{43}$/u.test(dataKey)).toBe(true)
    expect((await restoreResponse.text()).includes(dataKey)).toBe(false)
    const restored = await restoreResponse.json() as { recording_id: string; archive_id: string; snapshot_id: string; read_only: boolean; playlist_url?: string }
    expect(restored).toMatchObject({ archive_id: archiveID, snapshot_id: offer.lease.snapshot_id, read_only: true })
    expect(restored.recording_id).toBeTruthy()
    expect(restored.playlist_url).toBe(`/api/restored-archives/${restored.recording_id}/play/index.m3u8`)

    await expect(c.page.getByText('불변 읽기 전용 복사본', { exact: true }).first()).toBeVisible()
    await expect(c.page.getByText(archiveID, { exact: true })).toBeVisible()
    await expect(c.page.getByText(offer.lease.snapshot_id, { exact: true }).first()).toBeVisible()
    if (!restored.playlist_url) throw new Error('Restored recording lacks a VOD playlist')
    const masterURL = new URL(restored.playlist_url, nodeCURL)
    const masterResponse = await c.page.request.get(masterURL.href)
    expect(masterURL.protocol).toBe('https:')
    expect(masterResponse.headers()['cache-control']).toContain('no-store')
    expect(masterResponse.status()).toBe(200)
    const master = await masterResponse.text()
    const trackPath = master.split(/\r?\n/u).find(line => line.endsWith('.m3u8'))
    expect(trackPath).toBeTruthy()
    const trackURL = new URL(trackPath!, masterURL)
    const trackResponse = await c.page.request.get(trackURL.href)
    expect(trackResponse.headers()['cache-control']).toContain('no-store')
    expect(trackResponse.status()).toBe(200)
    const trackPlaylist = await trackResponse.text()
    const objectNames = [...trackPlaylist.matchAll(/(?:\.\.\/)?objects\/([^/\s"\r\n]+\.payload)/gu)].map(match => match[1]!)
    expect(new Set(objectNames).size).toBe(4)
    const restoredHashes: string[] = []
    for (const objectName of objectNames) {
      const objectURL = new URL(`../objects/${objectName}`, trackURL)
      expect(objectURL.protocol).toBe('https:')
      const objectResponse = await c.page.request.get(objectURL.href)
      expect(objectResponse.headers()['cache-control']).toContain('no-store')
      expect(objectResponse.status()).toBe(200)
      const whole = await objectResponse.body()
      restoredHashes.push(createHash('sha256').update(whole).digest('hex'))
      const part = await c.page.request.get(objectURL.href, { headers: { Range: 'bytes=2-7' } })
      expect(part.status()).toBe(206)
      expect(part.headers()['content-range']).toBe(`bytes 2-7/${whole.length}`)
      expect(part.headers()['cache-control']).toContain('no-store')
      expect((await part.body()).equals(whole.subarray(2, 8))).toBe(true)
    }
    const expectedHashes = await Promise.all(['init.mp4', 'segment00.m4s', 'segment01.m4s', 'segment02.m4s'].map(async name =>
      createHash('sha256').update(await readFile(new URL(`./fixtures/peer-playback/${name}`, import.meta.url))).digest('hex'),
    ))
    // A known local recording ID and valid playlist URLs convey no access.
    const anonymous = await browser.newContext({ ignoreHTTPSErrors: true })
    try {
      for (const url of [masterURL, trackURL, new URL(`../objects/${objectNames[0]}`, trackURL)]) {
        const response = await anonymous.request.get(url.href, { maxRedirects: 0 })
        expect(response.status()).toBe(401)
      }
    } finally {
      await anonymous.close()
    }
    expect(restoredHashes.sort()).toEqual(expectedHashes.sort())

    // Both loss of the controller and explicit revocation must invalidate
    // the old restore grant, including on retries for a published copy.
    await b.page.goto(`${nodeBURL}/account/security`)
    if (transferScenario) {
      await verifyTransfer(browser, b.page, source, authority.ownerSubjectID, archiveID, offer.lease.key_epoch, dataDir)
    } else {
      await b.page.getByLabel('24개 복구 단어').fill(source.phrase)
      const grantRow = b.page.locator('div').filter({
        has: b.page.locator(':scope > span').filter({ hasText: authority.restoreGrantHash }),
      })
      b.page.once('dialog', dialog => dialog.accept())
      await grantRow.getByRole('button', { name: '권한 폐기', exact: true }).click()
      await expect(b.page.getByText('Capability를 폐기했습니다.', { exact: true })).toBeVisible()
    }
    await c.page.goto(`${nodeCURL}/account/security`)
    await c.page.getByLabel('동기화할 OwnerSubject ID').fill(authority.ownerSubjectID)
    await c.page.getByRole('button', { name: '서명 이력 동기화' }).click()
    await expect(c.page.getByText('모든 Discovery 제공자가 동의한 서명 OwnerSubject 이력을 가져왔습니다.', { exact: true })).toBeVisible()
    const refreshed = await c.page.request.get(capabilityResponse.url())
    expect(refreshed.status()).toBe(200)
    const grants = await refreshed.json() as typeof capabilityState
    expect(grants.capabilities.some(item => item.archive_id === archiveID)).toBe(!transferScenario)
    expect(grants.restore_capabilities.some(item => item.grant_hash === authority.restoreGrantHash)).toBe(false)

    // An idempotent retry for the existing copy must still pass current
    // authorization. Use only this isolated browser fixture's session.
    const rejected = await c.page.request.post(restoreResponse.url(), {
      headers: { 'X-CSRF-Token': restoreResponse.request().headers()['x-csrf-token']!, Origin: new URL(nodeCURL).origin },
      data: requestBody,
    })
    expect(rejected.status()).toBe(403)
    expect((await rejected.text()).includes('replica_restore_capability_invalid')).toBe(true)
    expect((await c.page.request.get(masterURL.href)).status()).toBe(200)

    // After the global restore grant is gone, the explicitly published
    // immutable local copy remains playable under this Node's local RBAC.
    await c.page.goto(`${nodeCURL}/recordings`)
    await c.page.getByRole('button', { name: '복원본 재생', exact: true }).click()
    const localVideo = c.page.locator('video')
    await expect(localVideo).toBeVisible()
    await verifyPlaybackAndSeek(localVideo)
    await c.page.getByRole('button', { name: '복원본 플레이어 닫기', exact: true }).click()
    await expect(localVideo).toHaveCount(0)
    if (transferScenario) return

    // Only the source has the signed delete grant. A receipt ends remote
    // replication authority without recalling an explicitly published copy.
    await b.page.goto(`${nodeBURL}/account/security`)
    await b.page.getByLabel('대상 녹화 ID', { exact: true }).fill(recordingID)
    await b.page.getByRole('button', { name: '아카이브 확인', exact: true }).click()
    const submit = b.page.getByRole('button', { name: '삭제 결정 기록 및 전달', exact: true })
    await expect(submit).toBeEnabled()
    b.page.once('dialog', dialog => dialog.accept())
    const decisionPromise = b.page.waitForResponse(response =>
      response.url().endsWith('/api/replica-tombstones') && response.request().method() === 'POST',
    )
    await submit.click()
    const decision = await decisionPromise
    expect(decision.status()).toBe(200)
    expect(await decision.json()).toMatchObject({
      archive_id: archiveID, local_decision: 'durable', physical_deletion_performed: false,
    })
    await expect.poll(async () => {
      const response = await c.page.request.get(new URL('/api/replica-leases', nodeCURL).href)
      const state = await response.json() as { tombstones: Array<{ archive_id: string; frozen: boolean }> }
      return state.tombstones.some(item => item.archive_id === archiveID && !item.frozen)
    }).toBe(true)
    for (const [page, base] of [[b.page, nodeBURL], [c.page, nodeCURL]] as const) {
      const report = await page.request.get(new URL('/api/replica-leases', base).href)
      expect(report.status()).toBe(200)
      const state = await report.json() as typeof sourceLeases
      expect(state.leases.find(item => item.lease_id === offer.lease.lease_id)?.status).toBe('deleted')
      if (repairLease) expect(state.leases.find(item => item.lease_id === repairLease)?.status).toBe('deleted')
    }
    // Inspect the isolated provider filesystem separately from its signed
    // observation. This checks unlink, not secure erasure on arbitrary peers.
    if (process.env.IR_E2E_RELAY_ONLY === '1') {
      expect(await readFile(resolve(dataDir, 'relay-observed'), 'utf8')).toBe('relayed')
    }
    const remaining = await readdir(providerObjects)
    expect(storedObjects.some(name => remaining.includes(name))).toBe(false)
    expect((await c.page.request.get(masterURL.href)).status()).toBe(200)

    // Revoking C blocks future access even before C learns the new head.
    // A local plaintext copy already authorized and published remains local.
    const connections = async (page: Page, base: string) => {
      const response = await page.request.get(new URL('/api/peer-sessions', base).href)
      expect(response.status()).toBe(200)
      const state = await response.json() as { sessions: Array<{ node_id: string }> }
      return state.sessions.map(session => session.node_id)
    }
    expect(await connections(b.page, nodeBURL)).toContain(cNode.node.node_id)
    await b.page.goto(`${nodeBURL}/account/security`)
    await b.page.getByLabel('24개 복구 단어').fill(source.phrase)
    b.page.once('dialog', dialog => dialog.accept())
    await b.page.locator('div.flex.items-center.justify-between.gap-2.text-xs')
      .filter({ hasText: cNode.node.node_id })
      .getByRole('button', { name: '위임 폐기' }).click()
    await expect(b.page.getByText(`${cNode.node.node_id} Node 위임을 폐기했습니다.`, { exact: false })).toBeVisible()
    expect(await connections(b.page, nodeBURL)).not.toContain(cNode.node.node_id)
    await expect.poll(() => connections(c.page, nodeCURL)).not.toContain(source.nodeID)
    await connectSameIdentityPeer(c.page, source.identityID, source.nodeID, 502)
    const revoked = await b.page.request.get(new URL('/api/global-identity/history', nodeBURL).href)
    expect(revoked.status()).toBe(200)
    await c.page.goto(`${nodeCURL}/account/security`)
    await c.page.getByLabel('서명된 신원 이력 JSON').setInputFiles({
      name: 'revoked.json', mimeType: 'application/json', buffer: await revoked.body(),
    })
    await c.page.getByRole('button', { name: '서명된 이력 동기화' }).click()
    await expect(c.page.getByText('서명과 Node 위임을 검증한 신원 이력을 가져왔습니다.', { exact: false })).toBeVisible()
    expect((await c.page.request.get(masterURL.href)).status()).toBe(200)

    const restart = await request.post('/__e2e/replica-peer/restart')
    expect(restart.status()).toBe(204)
    const nextPID = Number((await readFile(resolve(dataDir, 'e2e-node-c-pid'), 'utf8')).trim())
    expect(nextPID).toBeGreaterThan(0)
    expect(nextPID).not.toBe(cPID)
    const nextURL = (await readFile(resolve(dataDir, 'e2e-node-c-https-url'), 'utf8')).trim()
    const reopened = await nodePage(receiver, nextURL)
    try {
      const get = (path: string) => reopened.page.request.get(new URL(path, nextURL).href)
      const identity = await get('/api/global-identity/status')
      expect(identity.status()).toBe(200)
      expect((await identity.json()).identity.node_ids).not.toContain(cNode.node.node_id)
      const key = await get('/api/node-identity/status')
      expect((await key.json()).node.node_id).toBe(cNode.node.node_id)
      const peers = await get('/api/peer-sessions')
      expect(peers.status()).toBe(503)
      expect(await peers.text()).toContain('peer_sessions_unavailable')
      await connectSameIdentityPeer(reopened.page, source.identityID, source.nodeID, 503)
      expect(await connections(b.page, nodeBURL)).not.toContain(cNode.node.node_id)
      expect((await get(masterURL.pathname)).status()).toBe(200)
      const reopenedHashes = await Promise.all(objectNames.map(async name => {
        const object = await get(new URL(`../objects/${name}`, trackURL).pathname)
        expect(object.status()).toBe(200)
        return createHash('sha256').update(await object.body()).digest('hex')
      }))
      expect(reopenedHashes.sort()).toEqual(expectedHashes.sort())
    } finally {
      await reopened.context.close()
    }
  } finally {
    await c.context.close()
    await b.context.close()
  }
})
