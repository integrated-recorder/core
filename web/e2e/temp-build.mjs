import { chmodSync, cpSync, existsSync, lstatSync, mkdtempSync, readFileSync, readdirSync, rmSync, rmdirSync, writeFileSync } from 'node:fs'
import { basename, dirname, join, relative, resolve, sep } from 'node:path'
import { tmpdir } from 'node:os'
import process from 'node:process'

// Keep /private/tmp/<root>/data/runtime/ipc/<engine socket> within Core's
// 100-byte socket limit. Previously marked roots must remain reclaimable.
const prefix = 'ir-e2e-build-'
const isBuildName = name => name.startsWith(prefix) || name.startsWith('integrated-recorder-e2e-build-')
const markerName = '.ir-e2e-build-owner.json'
const goBuildInputRoots = new Set(['go.mod', 'go.sum', 'cmd', 'internal', 'adapters', 'protocol'])
// Leave a short grace period for a detached `go build` child after the Node
// runner is killed; dead owners are otherwise reclaimed on the next E2E run.
const staleAfterMs = 5 * 60 * 1000

function ownedDirectory(path, parent) {
  const resolvedParent = resolve(parent)
  const resolvedPath = resolve(path)
  if (dirname(resolvedPath) !== resolvedParent || !isBuildName(basename(resolvedPath))) return false
  try {
    const info = lstatSync(resolvedPath)
    return info.isDirectory() && !info.isSymbolicLink() && info.uid === process.getuid?.()
  } catch {
    return false
  }
}

function readMarker(path) {
  try {
    const markerPath = join(path, markerName)
    const info = lstatSync(markerPath)
    if (!info.isFile() || info.isSymbolicLink() || info.uid !== process.getuid?.()) return null
    const marker = JSON.parse(readFileSync(markerPath, 'utf8'))
    if (marker.version !== 1 || !Number.isSafeInteger(marker.pid) || marker.pid < 1 ||
        !Number.isSafeInteger(marker.createdAtMs) || marker.createdAtMs < 1) return null
    return marker
  } catch {
    return null
  }
}

function processIsAlive(pid) {
  try {
    process.kill(pid, 0)
    return true
  } catch (error) {
    return error?.code !== 'ESRCH'
  }
}

function makeOwnedDirectoriesWritable(path) {
  let info
  try {
    info = lstatSync(path)
  } catch {
    return false
  }
  if (info.isSymbolicLink() || !info.isDirectory()) return true
  try {
    // Go's module cache is copied with read-only directories. Make only
    // directories below the marker-owned scratch root removable; never follow
    // a symlink into another application's files.
    chmodSync(path, 0o700)
    for (const name of readdirSync(path)) {
      if (!makeOwnedDirectoriesWritable(join(path, name))) return false
    }
    return true
  } catch {
    return false
  }
}

function removeOwnedDirectory(path, removeEntry = (target) => rmSync(target, { recursive: true, force: true, maxRetries: 5, retryDelay: 50 })) {
  const markerPath = join(path, markerName)
  let markerContents
  let entries
  try {
    markerContents = readFileSync(markerPath)
    if (!makeOwnedDirectoriesWritable(path)) return false
    entries = readdirSync(path)
  } catch {
    return false
  }
  for (const name of entries) {
    if (name === markerName) continue
    try {
      removeEntry(join(path, name))
    } catch {
      // Keep the ownership marker so a later invocation can retry safely.
      return false
    }
  }
  try {
    if (readdirSync(path).some(name => name !== markerName)) return false
    rmSync(markerPath, { force: true, maxRetries: 5, retryDelay: 50 })
    rmdirSync(path)
    return true
  } catch {
    // If removing the empty root fails, restore its marker when possible.
    try { writeFileSync(markerPath, markerContents, { flag: 'wx', mode: 0o600 }) } catch { /* best effort */ }
    return false
  }
}

export function createBuildDir(parent = tmpdir(), pid = process.pid, now = Date.now(), options = {}) {
  const root = resolve(parent)
  cleanupStaleBuildDirs(root, { now, isAlive: options.isAlive ?? processIsAlive })
  const path = mkdtempSync(join(root, prefix))
  try {
    writeFileSync(join(path, markerName), JSON.stringify({ version: 1, pid, createdAtMs: now }), { flag: 'wx', mode: 0o600 })
  } catch (error) {
    rmSync(path, { recursive: true, force: true, maxRetries: 5, retryDelay: 50 })
    throw error
  }
  return path
}

export function cleanupBuildDir(path, parent = tmpdir(), pid = process.pid, options = {}) {
  if (!ownedDirectory(path, parent)) return false
  const marker = readMarker(path)
  if (!marker || marker.pid !== pid) return false
  return removeOwnedDirectory(path, options.removeEntry)
}

export function cleanupStaleBuildDirs(parent = tmpdir(), { now = Date.now(), isAlive = processIsAlive } = {}) {
  const root = resolve(parent)
  let entries
  try {
    entries = readdirSync(root, { withFileTypes: true })
  } catch {
    return 0
  }
  let removed = 0
  for (const entry of entries) {
    if (!isBuildName(entry.name)) continue
    const path = join(root, entry.name)
    if (!ownedDirectory(path, root)) continue
    const marker = readMarker(path)
    if (!marker || now - marker.createdAtMs < staleAfterMs || isAlive(marker.pid)) continue
    if (removeOwnedDirectory(path)) removed++
    // Best effort: a later E2E run can retry the same owned orphan.
  }
  return removed
}

// npm's package build appends forwarded arguments to the Vite command. Keep
// the CLI override explicit so Vite's configured emptyOutDir never targets the
// source tree's embedded static assets.
export function isolatedViteBuildArgs(outputDir) {
  return ['run', 'build', '--', '--outDir', resolve(outputDir)]
}

// Copy only source inputs needed by the E2E Go binaries into a marker-owned
// root. The live repository's Git data and embedded UI tree are never copied.
// The browser fixture backend may opt into `web/e2e`, while all other web
// assets and node_modules remain excluded. Callers install the exact staged
// Vite bundle at the omitted UI path before invoking go build.
export function copyWorkspaceForBuild(sourceRoot, destination, buildRoot, { includeWebE2E = false } = {}) {
  const source = resolve(sourceRoot)
  const target = resolve(destination)
  const ownedRoot = resolve(buildRoot)
  if (!ownedDirectory(ownedRoot, dirname(ownedRoot)) || !readMarker(ownedRoot)) {
    throw new Error('E2E source copy requires a marked temporary build root')
  }
  const rel = relative(ownedRoot, target)
  if (!rel || rel === '..' || rel.startsWith(`..${sep}`) || resolve(target) === source || resolve(target).startsWith(`${source}${sep}`)) {
    throw new Error('E2E source copy destination is unsafe')
  }
  if (existsSync(target)) throw new Error('E2E source copy destination already exists')
  cpSync(source, target, {
    recursive: true,
    dereference: false,
    filter(path) {
      const pathRelative = relative(source, resolve(path))
      if (!pathRelative) return true
      const parts = pathRelative.split(sep)
      if (parts[0] === 'web') {
        if (!includeWebE2E) return false
        if (parts.length === 1) return true
        if (parts[1] !== 'e2e') return false
      } else if (parts.length === 1 && !goBuildInputRoots.has(parts[0])) return false
      if (parts.includes('.git') || parts.includes('node_modules')) return false
      return !(parts.length >= 4 && parts[0] === 'internal' && parts[1] === 'server' && parts[2] === 'static' && parts[3] === 'ui')
    },
  })
  return target
}
