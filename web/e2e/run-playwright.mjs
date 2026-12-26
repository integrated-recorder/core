/* global console */
import { spawn, spawnSync } from 'node:child_process'
import { mkdirSync } from 'node:fs'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'
import process from 'node:process'
import { cleanupBuildDir, createBuildDir, isolatedViteBuildArgs } from './temp-build.mjs'

const webDir = dirname(fileURLToPath(import.meta.url))
const buildRoot = createBuildDir()
const dataDir = join(buildRoot, 'data')
const bundleDir = join(buildRoot, 'ui-bundle')
mkdirSync(dataDir, { mode: 0o700 })
let exitCode = 1
let child
let stopping = false
try {
  const build = spawnSync('npm', isolatedViteBuildArgs(bundleDir), { cwd: webDir, stdio: 'inherit' })
  if (build.error || build.status !== 0) {
    exitCode = build.status ?? 1
  } else {
    child = spawn('npx', ['playwright', 'test', ...process.argv.slice(2)], {
      env: { ...process.env, IR_E2E_DATA_DIR: dataDir, IR_E2E_UI_BUNDLE: bundleDir },
      stdio: 'inherit',
    })
    const stop = signal => {
      if (stopping) return
      stopping = true
      child.kill(signal)
    }
    process.on('SIGINT', () => stop('SIGINT'))
    process.on('SIGTERM', () => stop('SIGTERM'))
    exitCode = await new Promise((resolve, reject) => {
      child.once('error', reject)
      child.once('exit', (code, signal) => resolve(code ?? (signal ? 1 : 0)))
    })
  }
} catch (error) {
  console.error(error instanceof Error ? error.message : 'Playwright E2E runner failed.')
} finally {
  cleanupBuildDir(buildRoot)
}
process.exitCode = exitCode
