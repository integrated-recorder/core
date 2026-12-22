import { expect, type Page } from '@playwright/test'

export async function verifyEncryptedTrackSwitch(page: Page, ciphertextResponses: Array<{ path: string; status: number }>) {
  const video = page.locator('video')
  expect(ciphertextResponses).toHaveLength(4)
  expect(ciphertextResponses.every(response => response.status === 200)).toBe(true)
  expect(new Set(ciphertextResponses.map(response => response.path)).size).toBe(4)

  // The second track has the same clear bytes, but different signed
  // coordinates. A stale player or clear-byte cache must not satisfy this.
  const tracks = page.getByRole('combobox', { name: '트랙', exact: true })
  await expect(tracks).toHaveValue('main')
  const initialPaths = new Set(ciphertextResponses.map(response => response.path))
  const source = await video.evaluate(element => element.currentSrc)
  await tracks.selectOption('second')
  await expect(tracks).toHaveValue('second')
  await expect.poll(() => video.evaluate((element, previous) =>
    element.currentSrc !== previous && !element.error && !element.seeking &&
    element.readyState >= HTMLMediaElement.HAVE_CURRENT_DATA &&
    Math.abs(element.currentTime - 2.2) < 0.15, source)).toBe(true)
  const switched = ciphertextResponses.slice(4)
  expect(switched.length).toBeGreaterThanOrEqual(2)
  expect(switched.every(response => response.status === 200 && !initialPaths.has(response.path))).toBe(true)
  await video.evaluate(element => element.play())
  await expect.poll(() => video.evaluate(element => element.currentTime)).toBeGreaterThan(2.4)
}
