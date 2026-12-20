import { defineConfig, devices } from '@playwright/test'

const e2eDataDir = process.env.IR_E2E_DATA_DIR
if (!e2eDataDir) throw new Error('Run through `npm run test:e2e` to create an isolated backend data directory.')
const browserChannel = process.env.IR_E2E_BROWSER_CHANNEL

export default defineConfig({
  testDir: './e2e',
  testMatch: ['replica-lifecycle.spec.ts'],
  fullyParallel: false,
  workers: 1,
  reporter: 'list',
  timeout: 240_000,
  expect: { timeout: 15_000 },
  // A trace can retain the one-time restore DEK in the HTTPS request body.
  use: { ...devices['Desktop Chrome'], locale: 'ko-KR', baseURL: 'http://localhost:4173', ignoreHTTPSErrors: true, trace: 'off' },
  projects: [{ name: 'chromium-replica-lifecycle-process-fixture', use: { ...devices['Desktop Chrome'], ...(browserChannel ? { channel: browserChannel } : {}), locale: 'ko-KR' } }],
  webServer: {
    command: 'exec node e2e/run-backend.mjs',
    url: 'http://127.0.0.1:4173/healthz',
    timeout: 180_000,
    gracefulShutdown: { signal: 'SIGTERM', timeout: 30_000 },
    reuseExistingServer: false,
    env: { IR_E2E_DATA_DIR: e2eDataDir, IR_E2E_SECOND_NODE: '1', IR_E2E_CROSS_IDENTITY: '1', IR_E2E_REPLICA_LIFECYCLE: '1' },
  },
})
