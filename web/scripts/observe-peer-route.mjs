import { createInterface } from 'node:readline/promises'
import { setTimeout as delay } from 'node:timers/promises'
import { pathToFileURL } from 'node:url'

function check(ok) {
  if (!ok) throw new Error('Peer observation rejected')
}

function matches(value, pattern) {
  return typeof value === 'string' && pattern.test(value)
}

function checkTarget(sha, route) {
  check(matches(sha, /^[a-f0-9]{40}$/) && !/^0+$/.test(sha))
  check(route === 'direct' || route === 'relay')
}

export function parseArgs(args) {
  check(args.length === 4)
  const [sha, route, ...origins] = args
  checkTarget(sha, route)
  const urls = origins.map(value => {
    const url = new URL(value)
    check(url.protocol === 'https:' && (value === url.origin || value === url.origin + '/'))
    return url.origin
  })
  check(urls[0] !== urls[1])
  return { sha, route, urls }
}

function timestamp(value) {
  check(matches(value, /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,9})?Z$/))
  const ms = Date.parse(value)
  check(ms > 0 && new Date(ms).toISOString().slice(0, 19) === value.slice(0, 19))
  return ms
}

const nodePattern = /^nd_[A-Za-z0-9_-]{22}$/
const identityPattern = /^gi_[A-Za-z0-9_-]{22}$/

export function validatePair(pair, sha, route, now) {
  checkTarget(sha, route)
  check(Array.isArray(pair) && pair.length === 2 && Number.isFinite(now))
  return pair.map(({ system, node, global, peers }, index) => {
    const local = node.node.node_id
    const identity = global.identity
    const remote = pair[1 - index].node.node.node_id
    const other = pair[1 - index].global.identity
    check(system.commit === sha && node.created === true && matches(local, nodePattern) && local !== remote)
    check(global.initialized === true && identity.frozen === false && matches(identity.identity_id, identityPattern))
    check(matches(identity.head_hash, /^sha256:[a-f0-9]{64}$/))
    const members = identity.node_ids
    check(Array.isArray(members) && members.every(id => matches(id, nodePattern)))
    check(new Set(members).size === members.length && members.includes(local))
    if (identity.identity_id === other.identity_id) {
      check(members.includes(remote) && identity.head_hash === other.head_hash)
      check(Array.isArray(other.node_ids) && members.length === other.node_ids.length &&
        members.every(id => other.node_ids.includes(id)))
    }

    check(Array.isArray(peers.sessions))
    const sessions = peers.sessions.filter(session => {
      check(matches(session.node_id, nodePattern) && matches(session.identity_id, identityPattern))
      return session.node_id === remote
    })
    check(sessions.length === 1)
    const [session] = sessions
    check(session.identity_id === other.identity_id && session.ice_route === route)
    const connected = timestamp(session.connected_at)
    check(connected >= timestamp(system.started_at) && connected <= now)
    return [local, identity.identity_id, identity.head_hash, system.started_at, session.connected_at]
  })
}

export async function acquire(request, origin) {
  async function read(path) {
    const url = origin + '/api/' + path
    const response = await request.get(url, {
      maxRedirects: 0, timeout: 10000, headers: { 'Cache-Control': 'no-cache, no-store' },
    })
    try {
      const headers = response.headers()
      check(response.status() === 200 && response.url() === url)
      check(matches(headers['content-type'], /^application\/json(?:;|$)/i))
      check(headers.age === undefined || headers.age === '0')
      return await response.json()
    } finally {
      await response.dispose()
    }
  }
  const [system, node, global, peers] = await Promise.all([
    read('system/info'), read('node-identity/status'), read('global-identity/status'), read('peer-sessions'),
  ])
  return { system, node, global, peers }
}

export async function observe(sample, sha, route, pause = delay) {
  let baseline
  for (let i = 0; i < 3; i++) {
    if (i) await pause(5000)
    const pair = await sample()
    const snapshot = JSON.stringify(validatePair(pair, sha, route, Date.now()))
    baseline ??= snapshot
    check(snapshot === baseline)
  }
}

async function main() {
  const { sha, route, urls } = parseArgs(process.argv.slice(2))
  check(process.stdin.isTTY && process.stdout.isTTY)
  const { chromium } = await import('@playwright/test')
  const browser = await chromium.launch({ headless: false })
  try {
    const requests = []
    for (const origin of urls) {
      const context = await browser.newContext()
      const page = await context.newPage()
      await page.goto(origin)
      check(new URL(page.url()).origin === origin)
      requests.push(context.request)
    }
    const terminal = createInterface({ input: process.stdin, output: process.stdout })
    try {
      check(await terminal.question('Verify both trusted origins, sign in with QA accounts and connect the peers. Type READY to sample: ') === 'READY')
    } finally {
      terminal.close()
    }
    await observe(() => Promise.all(requests.map((request, i) => acquire(request, urls[i]))), sha, route)
  } finally {
    await browser.close()
  }
  console.log(JSON.stringify({ observed_at: new Date().toISOString(), commit: sha, reciprocal_route: route, samples: 3 }))
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  process.exitCode = 1
  try {
    await main()
    process.exitCode = 0
  } catch {
    console.error('Observation failed. Check arguments, interactive login, build, identity and peer route.')
  }
}
