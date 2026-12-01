import { defineConfig, devices } from '@playwright/test'
const e2eDataDir = process.env.IR_E2E_DATA_DIR
if (!e2eDataDir) throw new Error('Run Playwright through `npm run test:e2e` so the isolated E2E data directory is shared with its server.')

export default defineConfig({
  testDir: './e2e',
  // First-run setup is a distinct production Host/Control/Engine process test
  // with its own private data directory and credential handoff.
  // Setup and legacy-migration scenarios are run by their owning native Host
  // runners with private isolated data directories.
  testIgnore: [
    '**/setup-first-run.spec.ts',
    '**/auth-migration.spec.ts',
    '**/global-identity.spec.ts',
    // This focused WebKit fixture is served by Vite in its own project and
    // is not part of the production-process Chrome E2E server.
    '**/peer-playback-webkit.spec.ts',
    // The QR decoder spec dynamically imports its TypeScript fixture from the
    // Vite dev server; the production-process E2E serves only built assets.
    '**/node-enrollment-qr.spec.ts',
    // Cross-identity playback owns two native Core processes and isolated
    // Discovery mirrors; run it only through playwright.cross-identity.config.ts.
    '**/cross-identity-playback.spec.ts',
    // Replica lifecycle owns a multi-process backend fixture with marker files;
    // run it only through playwright.replica-lifecycle.config.ts.
    '**/replica-lifecycle.spec.ts',
  ],
  fullyParallel: false,
  workers: 1,
  reporter: 'list',
  timeout: 90_000,
  use: { baseURL: 'http://127.0.0.1:4173', trace: 'retain-on-failure' },
  projects: [{ name: 'chrome', use: { ...devices['Desktop Chrome'], channel: 'chrome' } }],
  webServer: {
    // Keep the signal-handling Node runner as Playwright's direct child.
    // A shell command can be terminated while leaving its Node/Go descendants
    // behind, which skips the runner's owned-scratch cleanup.
    // Playwright launches webServer commands through a shell. `exec` replaces
    // that shell so gracefulShutdown reaches the signal-aware Node runner.
    command: 'exec node e2e/run-backend.mjs',
    url: 'http://127.0.0.1:4173/healthz',
    ignoreHTTPSErrors: true,
    timeout: 180_000,
    gracefulShutdown: { signal: 'SIGTERM', timeout: 30_000 },
    reuseExistingServer: false,
    env: { IR_E2E_DATA_DIR: e2eDataDir },
  },
})
