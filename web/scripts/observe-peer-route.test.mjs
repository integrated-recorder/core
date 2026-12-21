import assert from 'node:assert/strict'
import test from 'node:test'
import { acquire, observe, parseArgs, validatePair } from './observe-peer-route.mjs'

const sha = 'a'.repeat(40)
const origins = ['https://a.invalid', 'https://b.invalid']
const nodes = ['a', 'b'].map(c => 'nd_' + c.repeat(22))
const ids = ['a', 'b'].map(c => 'gi_' + c.repeat(22))

function fixture(shared = false, route = 'direct') {
  return nodes.map((node_id, i) => ({
    system: { commit: sha, started_at: '2025-01-01T00:00:00Z' },
    node: { created: true, node: { node_id } },
    global: { initialized: true, identity: {
      identity_id: ids[shared ? 0 : i], frozen: false, head_hash: 'sha256:' + 'a'.repeat(64),
      node_ids: shared ? [...nodes] : [node_id],
    } },
    peers: { sessions: [{
      node_id: nodes[1-i], identity_id: ids[shared ? 0 : 1-i],
      connected_at: '2025-01-02T00:00:00.123456789Z', ice_route: route,
    }] },
  }))
}

test('requires full revision, known route and distinct bare HTTPS origins', () => {
  assert.deepEqual(parseArgs([sha, 'relay', ...origins]).urls, origins)
  for (const invalid of [origins[1] + '/', 'http://a.invalid', 'https://user@a.invalid', origins[0] + '/x']) {
    assert.throws(() => parseArgs([sha, 'relay', invalid, origins[1]]))
  }
  assert.throws(() => parseArgs([sha.slice(1), 'relay', ...origins]))
  assert.throws(() => parseArgs([sha, 'unknown', ...origins]))
})

test('accepts shared and separate identities, rejects one-sided inconsistencies', () => {
  const validate = pair => validatePair(pair, sha, 'direct', Date.now())
  validate(fixture())
  validate(fixture(true))
  for (const mutate of [
    side => side.system.commit = 'b'.repeat(40),
    side => side.node.node.node_id = nodes[1],
    side => side.global.identity.frozen = true,
    side => side.global.identity.node_ids.pop(),
    side => side.global.identity.node_ids.push('nd_' + 'c'.repeat(22)),
    side => side.global.identity.head_hash = 'sha256:' + 'b'.repeat(64),
    side => side.peers.sessions.push(side.peers.sessions[0]),
    side => side.peers.sessions = [],
    side => side.peers.sessions[0].node_id = nodes[0],
    side => side.peers.sessions[0].identity_id = ids[1],
    side => side.peers.sessions[0].ice_route = 'relay',
    ...['bad', '2025-02-30T00:00:00Z', '2024-01-01T00:00:00Z', '2999-01-01T00:00:00Z']
      .map(value => side => side.peers.sessions[0].connected_at = value),
  ]) {
    const pair = fixture(true)
    mutate(pair[0])
    assert.throws(() => validate(pair))
  }
})

test('samples three times and rejects reconnects', async () => {
  const pause = async () => {}
  let count = 0
  await observe(() => {
    count++
    return fixture(false, 'relay')
  }, sha, 'relay', pause)
  assert.equal(count, 3)
  const pair = fixture()
  await assert.rejects(observe(() => pair, sha, 'direct', async () => {
    pair[1].peers.sessions[0].connected_at = '2025-01-03T00:00:00Z'
  }))
})

test('reads four authenticated endpoints without redirects and rejects stale or failed responses', async () => {
  const side = fixture()[0]
  const paths = { 'system/info': side.system, 'node-identity/status': side.node,
    'global-identity/status': side.global, 'peer-sessions': side.peers }
  const read = overrides => acquire({
    async get(url, options) {
      assert.equal(options.maxRedirects, 0)
      const body = paths[url.slice((origins[0] + '/api/').length)]
      return {
        url: () => url, status: () => 200, headers: () => ({ 'content-type': 'application/json' }),
        json: () => body, dispose: async () => {}, ...overrides,
      }
    },
  }, origins[0])
  assert.deepEqual(await read({}), side)
  for (const failure of [
    { status: () => 302 }, { status: () => 401 }, { url: () => origins[1] },
    { headers: () => ({ 'content-type': 'application/json', age: '10' }) },
    { json: () => { throw new Error('malformed') } },
  ]) await assert.rejects(read(failure))
})
