import { beforeEach, afterEach, describe, expect, it, vi } from 'vitest'
import { webcrypto } from 'node:crypto'
import { ed25519 } from '@noble/curves/ed25519.js'
import {
  createRecoveryMaterial,
  decodeRecoveryFile,
  decodeRecoveryFileBlob,
  deriveRecoveryKeys,
  encodeRecoveryFile,
  recoveryEntropyFromMnemonic,
  recoveryMnemonic,
  signRecoveryMessage,
  signIdentityGenesis,
  signIdentitySuccessor,
  canonicalIdentityJSON,
  legacyIdentityHistoryDigest,
  legacyOwnerSubjectHistoryDigest,
  signLegacyIdentityWitnessTransition,
} from './recovery'

const vectorEntropy = new Uint8Array(32)
const vectorMnemonic = 'abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon art'

describe('global identity offline recovery', () => {
  beforeEach(() => vi.stubGlobal('crypto', webcrypto as unknown as Crypto))
  afterEach(() => vi.unstubAllGlobals())

  it('round-trips the same 256-bit entropy through a 24-word BIP-39 phrase', () => {
    expect(recoveryMnemonic(vectorEntropy)).toBe(vectorMnemonic)
    expect(recoveryEntropyFromMnemonic(vectorMnemonic)).toEqual(vectorEntropy)
    expect(recoveryEntropyFromMnemonic(`${vectorMnemonic.toUpperCase()}  `)).toEqual(vectorEntropy)
    expect(() => recoveryEntropyFromMnemonic(`${vectorMnemonic.slice(0, -3)}bad`)).toThrow()
  })

  it('round-trips the same entropy in the checksummed versioned binary recovery file', async () => {
    const file = await encodeRecoveryFile(vectorEntropy)
    expect(Buffer.from(file).toString('hex')).toBe('49525243010000000000000000000000000000000000000000000000000000000000000000901d12b3ef6adbcf44ebb376697cb159')
    expect(await decodeRecoveryFile(file)).toEqual(vectorEntropy)
    const corrupted = Uint8Array.from(file)
    corrupted[12] ^= 1
    await expect(decodeRecoveryFile(corrupted)).rejects.toThrow(/checksum/u)
    const unsupported = Uint8Array.from(file)
    unsupported[4] = 2
    await expect(decodeRecoveryFile(unsupported)).rejects.toThrow(/version/u)
    await expect(decodeRecoveryFile(file.subarray(0, file.length - 1))).rejects.toThrow(/length/u)
  })

  it('clears the temporary recovery-file buffer after decoding and after failure', async () => {
    const encoded = await encodeRecoveryFile(vectorEntropy)
    const validBacking = encoded.buffer.slice(encoded.byteOffset, encoded.byteOffset + encoded.byteLength)
    const validFile = { size: encoded.byteLength, arrayBuffer: async () => validBacking } as unknown as Blob
    expect(await decodeRecoveryFileBlob(validFile)).toEqual(vectorEntropy)
    expect(new Uint8Array(validBacking).every(value => value === 0)).toBe(true)

    const invalidBackingBytes = Uint8Array.from(encoded)
    invalidBackingBytes[0] ^= 1
    const invalidBacking = invalidBackingBytes.buffer
    const invalidFile = { size: encoded.byteLength, arrayBuffer: async () => invalidBacking } as unknown as Blob
    await expect(decodeRecoveryFileBlob(invalidFile)).rejects.toThrow()
    expect(new Uint8Array(invalidBacking).every(value => value === 0)).toBe(true)

    const readOversizedFile = vi.fn(async () => new ArrayBuffer(encoded.byteLength + 1))
    const oversizedFile = { size: encoded.byteLength + 1, arrayBuffer: readOversizedFile } as unknown as Blob
    await expect(decodeRecoveryFileBlob(oversizedFile)).rejects.toThrow(/length/u)
    expect(readOversizedFile).not.toHaveBeenCalled()
  })

  it('uses distinct HKDF labels and reproduces the public cross-language key vector', async () => {
    const keys = await deriveRecoveryKeys(vectorEntropy)
    try {
      expect(Buffer.from(keys.signingSeed).toString('hex')).toBe('4a42772013744ac49444cabe191141fb5a6051362dffc26dd9849051deb13fa3')
      expect(Buffer.from(keys.signingPublicKey).toString('base64url')).toBe('-purqCj6vOJ3KIQHs7yX2Jw39v94byHCppGn2aSEjIw')
      expect(Buffer.from(keys.encryptionPrivateKey).toString('hex')).toBe('624215aa9467ad5f2a32526cca20ff0e5faa5cba638f90ff13ce913f3df7718e')
      expect(Buffer.from(keys.encryptionPublicKey).toString('base64url')).toBe('z-xHbQnvbzfevTP7fJ0n7HZSJGSORyKXPpL7PRNdAlc')
      expect(keys.identityId).toBe('gi_FZHpkMERS415hhqLqd6caA')
      expect(keys.signerKeyId).toBe('ik_kQ-SpHzCPkqIJN1PafegM7LIw7TNIsLeIjH6TqpLUZU')

      const message = new TextEncoder().encode('test-only signed genesis proof')
      const signature = signRecoveryMessage(message, keys.signingSeed)
      expect(ed25519.verify(signature, message, keys.signingPublicKey)).toBe(true)
      const challenge = Buffer.alloc(32, 7).toString('base64url')
      const credentialID = Buffer.from('credential-for-test').toString('base64url')
      const genesis = signIdentityGenesis(keys, challenge, credentialID, new Date('2026-01-02T03:04:05.000Z'))
      const canonical = new TextDecoder().decode(genesis.canonicalEvent)
      expect(canonical).toContain(`"credential_id":"${credentialID}"`)
      expect(canonical.indexOf('event_version')).toBeLessThan(canonical.indexOf('identity_id'))
      const signedEventBytes = new Uint8Array([...new TextEncoder().encode('IR/identity-event/v1/sign\0'), ...genesis.canonicalEvent])
      expect(ed25519.verify(genesis.signature, signedEventBytes, keys.signingPublicKey)).toBe(true)
      const successor = signIdentitySuccessor(keys, 'credential_revoke', '1', `sha256:${'a'.repeat(64)}`, { credential_id: credentialID }, new Date('2026-01-02T03:05:05.000Z'))
      expect(new TextDecoder().decode(successor.canonicalEvent)).toContain('credential_revoke')
      expect(keys.signingSeed).not.toEqual(keys.encryptionPrivateKey)
    } finally {
      keys.destroy()
    }
    expect(keys.signingSeed.every(byte => byte === 0)).toBe(true)
    expect(keys.encryptionPrivateKey.every(byte => byte === 0)).toBe(true)
  })

  it('creates a recovery phrase and file from browser CSPRNG entropy only', async () => {
    const material = await createRecoveryMaterial()
    try {
      expect(material.entropy).toHaveLength(32)
      expect(material.mnemonic.trim().split(/\s+/u)).toHaveLength(24)
      expect(recoveryEntropyFromMnemonic(material.mnemonic)).toEqual(material.entropy)
      expect(await decodeRecoveryFile(material.file)).toEqual(material.entropy)
    } finally {
      material.entropy.fill(0)
      material.file.fill(0)
    }
  })

  it('exports a canonical recovery-root-signed legacy witness transition bound to the exact history', async () => {
    const keys = await deriveRecoveryKeys(vectorEntropy)
    const history = {
      events: [{ canonical_event: 'eyJ2ZXJzaW9uIjoxfQ', signature: 'signature' }],
      identity_id: keys.identityId,
      format: 'ir.identity.history/1' as const,
    }
    try {
      const historyHash = await legacyIdentityHistoryDigest(history)
      expect(historyHash).toBe(await legacyIdentityHistoryDigest({
        format: history.format,
        identity_id: history.identity_id,
        events: history.events,
      }))
      const transition = signLegacyIdentityWitnessTransition(keys, {
        subject_kind: 'global_identity',
        subject_id: keys.identityId,
        sequence: '7',
        head_hash: `sha256:${'a'.repeat(64)}`,
        history_sha256: historyHash,
        issued_at: '2026-01-02T03:04:05Z',
      })
      expect(transition).toMatchObject({
        transition_version: 'ir.identity.witness.legacy-transition/1',
        subject_kind: 'global_identity',
        subject_id: keys.identityId,
        sequence: '7',
        head_hash: `sha256:${'a'.repeat(64)}`,
        history_sha256: historyHash,
        issued_at: '2026-01-02T03:04:05Z',
      })
      expect(Object.keys(transition).sort()).toEqual([
        'head_hash', 'history_sha256', 'issued_at', 'sequence', 'signature', 'subject_id', 'subject_kind', 'transition_version',
      ])
      const { signature, ...payload } = transition
      const signedBytes = new Uint8Array([
        ...new TextEncoder().encode('IR/identity-witness-legacy-transition/v1/sign\0'),
        ...new TextEncoder().encode(canonicalIdentityJSON(payload)),
      ])
      const signatureBytes = Uint8Array.from(Buffer.from(signature, 'base64url'))
      expect(ed25519.verify(signatureBytes, signedBytes, keys.signingPublicKey)).toBe(true)
      expect(ed25519.verify(signatureBytes, new TextEncoder().encode(`${new TextDecoder().decode(signedBytes)}x`), keys.signingPublicKey)).toBe(false)
      expect(() => signLegacyIdentityWitnessTransition(keys, {
        subject_kind: 'global_identity',
        subject_id: keys.identityId,
        sequence: '07',
        head_hash: `sha256:${'a'.repeat(64)}`,
        history_sha256: historyHash,
        issued_at: '2026-01-02T03:04:05.000Z',
      })).toThrow(/fields/u)
    } finally {
      keys.destroy()
    }
    expect(keys.signingSeed.every(byte => byte === 0)).toBe(true)
    expect(keys.encryptionPrivateKey.every(byte => byte === 0)).toBe(true)
  })

  it('hashes the OwnerSubject witness projection and signs an os_ subject with its controller recovery root', async () => {
    const keys = await deriveRecoveryKeys(vectorEntropy)
    const subjectID = 'os_abcdefghijklmnopqrstuv'
    const events = [{ event: { event_version: 'ir.owner-authority.event/1', sequence: '1' }, signature: 'AQ==' }]
    try {
      const digest = await legacyOwnerSubjectHistoryDigest({
        identity_id: keys.identityId,
        subject_id: subjectID,
        events,
        fork_events: null,
      })
      const expectedProjection = {
        schema_version: '1', identity_id: keys.identityId, subject_id: subjectID, events, fork_events: [],
      }
      const expectedBytes = new TextEncoder().encode(canonicalIdentityJSON(expectedProjection))
      const expectedDigestBytes = new Uint8Array(await webcrypto.subtle.digest('SHA-256', expectedBytes))
      expect(digest).toBe(`sha256:${[...expectedDigestBytes].map(byte => byte.toString(16).padStart(2, '0')).join('')}`)
      expect(digest).toBe(await legacyOwnerSubjectHistoryDigest({
        identity_id: keys.identityId, subject_id: subjectID, events, fork_events: [],
      }))
      const transition = signLegacyIdentityWitnessTransition(keys, {
        subject_kind: 'owner_subject',
        subject_id: subjectID,
        sequence: '1',
        head_hash: `sha256:${'b'.repeat(64)}`,
        history_sha256: digest,
        issued_at: '2026-01-02T03:04:05Z',
      })
      expect(transition.subject_id).toBe(subjectID)
      expect(transition.subject_id).not.toBe(keys.identityId)
      expect(transition.subject_kind).toBe('owner_subject')
      const { signature, ...payload } = transition
      const signedBytes = new Uint8Array([
        ...new TextEncoder().encode('IR/identity-witness-legacy-transition/v1/sign\0'),
        ...new TextEncoder().encode(canonicalIdentityJSON(payload)),
      ])
      expect(ed25519.verify(Uint8Array.from(Buffer.from(signature, 'base64url')), signedBytes, keys.signingPublicKey)).toBe(true)
    } finally { keys.destroy() }
  })

  it('rejects values that cannot be represented in canonical identity event JSON', async () => {
    const keys = await deriveRecoveryKeys(vectorEntropy)
    try {
      expect(() => signIdentitySuccessor(keys, 'credential_add', '1', `sha256:${'b'.repeat(64)}`, { unsupported: undefined as unknown as string })).toThrow(/unsupported value/u)
      expect(() => signIdentitySuccessor(keys, 'credential_add', '1', `sha256:${'b'.repeat(64)}`, { invalid_key: 'x', 'not-valid': 'x' })).toThrow(/property/u)
      expect(() => signIdentitySuccessor(keys, 'credential_add', '1', `sha256:${'b'.repeat(64)}`, { value: '\ud800' })).toThrow(/surrogate/u)
      expect(() => signIdentitySuccessor(keys, 'credential_add', '1', `sha256:${'b'.repeat(64)}`, { value: 1 } as unknown as Record<string, string>)).toThrow(/unsupported value/u)
    } finally { keys.destroy() }
  })
})
