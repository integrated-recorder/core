import { useCallback, useEffect, useRef, useState } from 'react'
import { useInfiniteQuery, useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { globalIdentityAPI, peerArchivesAPI, replicaRestoresAPI } from '@/api'
import { APIError } from '@/api/client'
import { RecordingPlayer } from '@/components/recording/player'
import { Button } from '@/components/ui/button'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { Input } from '@/components/ui/input'
import { errorMessage } from '@/lib/errors'
import { useI18n } from '@/i18n/provider'
import { scheduleGrantExpiry } from '@/identity/grant-expiry'
import { decodeRecoveryFileBlob, deriveRecoveryKeys, recoveryEntropyFromMnemonic } from '@/identity/recovery'
import { createSessionDEKKeyPair, openArchiveDEK, openSessionDEKEnvelope, type KeyEnvelope, type SessionDEKBinding } from '@/identity/cryptoarchive'
import { createPeerArchiveFragmentLoader, createPeerPlaybackPlan, decryptPeerPlaybackObject, verifyPeerArchiveManifest, type PeerPlaybackPlan } from '@/identity/peer-playback'
import { hasTimedArchiveUnits, validArchiveUnitLayout } from '@/identity/archive-coordinate'
import { serializeAssertionCredential, webAuthnRequestOptions, base64UrlBytes } from '@/identity/webauthn'
import type { PeerArchiveCapabilities, PeerArchiveHead, ReplicaManifest, RestoredArchiveCopy } from '@/types/api'

const maxPeerArchiveHeadFanout = 16

function isDocumentHidden() {
  return document.visibilityState === 'hidden'
}

type PlaybackScope = {
  localNodeID: string
  identityID: string
  nodeID: string
  ownerSubjectID: string
  archiveID: string
  grantHash: string
  snapshotID: string
  keyEpoch: string
}
type PlaybackAuthorization = Omit<PlaybackScope, 'keyEpoch'>

function permitsPlayback(data: PeerArchiveCapabilities | undefined, scope: PlaybackAuthorization, restoreHash?: string) {
  if (!data || !scope.localNodeID || data.local_node_id !== scope.localNodeID) return false
  const peers = data.sessions.filter(peer => peer.node_id === scope.nodeID)
  const now = Date.now()
  const matches = (item: ArchiveGrant, hash: string) =>
    item.owner_subject_id === scope.ownerSubjectID && item.archive_id === scope.archiveID &&
    item.grant_hash === hash && (item.snapshot_id === undefined || item.snapshot_id === scope.snapshotID) &&
    Date.parse(item.expires_at) > now
  return peers.length > 0 && peers.every(peer => peer.identity_id === scope.identityID) &&
    data.capabilities.some(item => matches(item, scope.grantHash) && permitsSupplier(item, scope.nodeID)) &&
    (restoreHash === undefined || data.restore_capabilities?.some(item => matches(item, restoreHash)) === true)
}

type PlaybackBookmark = PlaybackScope & { track: string; position: number }

function playbackPosition(video: HTMLVideoElement | null, startPosition: number) {
  // Attaching a new HLS source resets currentTime before its initial seek.
  if (video && !video.ended && video.readyState === 0 && video.currentTime === 0) return startPosition
  return video && !video.ended && Number.isFinite(video.currentTime) && video.currentTime > 0 ? video.currentTime : 0
}

type ArchiveGrant = PeerArchiveCapabilities['capabilities'][number]
type ResolvedArchiveHead = PeerArchiveHead & {
  peerIdentityID: string
  providers: PeerArchiveCapabilities['sessions']
  unavailableReplicaCount: number
}

function isSafeRestoredPlaylistURL(copy: RestoredArchiveCopy) {
  return /^rec_[A-Za-z0-9_-]{21}[AQgw]$/u.test(copy.recording_id) &&
    copy.playlist_url === `/api/restored-archives/${copy.recording_id}/play/index.m3u8`
}

function isSafeRestoredOriginalURL(copy: RestoredArchiveCopy) {
  return copy.read_only === true && /^rec_[A-Za-z0-9_-]{21}[AQgw]$/u.test(copy.recording_id) &&
    copy.original_url === `/api/restored-archives/${copy.recording_id}/original`
}

function playbackDeadline(grant: ArchiveGrant, node: string) {
  const until = grant.supplier_valid_until?.[node]
  return typeof until === 'string' ? Math.min(Date.parse(until), Date.parse(grant.expires_at)) : Number.NaN
}

function permitsSupplier(grant: ArchiveGrant, node: string) {
  return Array.isArray(grant.supplier_node_ids) && grant.supplier_node_ids.includes(node) && playbackDeadline(grant, node) > Date.now()
}

function uniquePeerSessions(sessions: PeerArchiveCapabilities['sessions']) {
  const peers = new Map<string, PeerArchiveCapabilities['sessions'][number]>()
  for (const session of sessions) {
    const existing = peers.get(session.node_id)
    if (existing && existing.identity_id !== session.identity_id) {
      throw new Error('A connected Node ID is associated with multiple Global Identities.')
    }
    peers.set(session.node_id, session)
  }
  return [...peers.values()].sort((left, right) => left.node_id.localeCompare(right.node_id))
}

async function resolvePeerArchiveHead(
  sessions: PeerArchiveCapabilities['sessions'],
  grant: ArchiveGrant,
): Promise<ResolvedArchiveHead> {
  const peers = uniquePeerSessions(sessions)
  if (peers.length === 0) throw new Error('No connected archive replica is available.')
  if (peers.length > maxPeerArchiveHeadFanout) throw new Error('Too many connected archive replicas to verify safely.')

  const results = await Promise.allSettled(peers.map(async session => {
    const response = await peerArchivesAPI.head(session.node_id, grant.owner_subject_id, grant.archive_id, grant.grant_hash)
    return { response, session }
  }))
  const heads = results.flatMap(result => result.status === 'fulfilled' ? [result.value] : [])
  if (heads.length === 0) throw new Error('No connected archive replica returned a verified snapshot.')

  const first = heads[0]
  if (!first) throw new Error('No connected archive replica returned a verified snapshot.')
  const firstSnapshot = first.response.snapshot
  if (heads.some(item => item.response.node_id !== item.session.node_id ||
    item.response.snapshot.content.archive_id !== grant.archive_id ||
    item.response.snapshot.snapshot_id !== firstSnapshot.snapshot_id ||
    item.response.snapshot.content_hash !== firstSnapshot.content_hash ||
    item.response.snapshot.sequence !== firstSnapshot.sequence ||
    item.response.snapshot.previous_snapshot_id !== firstSnapshot.previous_snapshot_id)) {
    throw new Error('Connected archive replicas disagree about the current immutable snapshot.')
  }
  return {
    ...first.response,
    peerIdentityID: first.session.identity_id,
    providers: heads.map(item => item.session),
    unavailableReplicaCount: results.length - heads.length,
  }
}

const snapshotIDPattern = /^snap_[0-9a-f]{64}$/u

function validScopedSnapshot(snapshot: PeerArchiveHead['snapshot'], id: string) {
  return (snapshot.schema_version === 1 || snapshot.schema_version === 2) &&
    snapshot.content_hash === `sha256:${id.slice(5)}` &&
    Number.isSafeInteger(snapshot.sequence) && snapshot.sequence > 0 &&
    (snapshot.sequence === 1 ? snapshot.previous_snapshot_id === undefined :
      typeof snapshot.previous_snapshot_id === 'string' && snapshotIDPattern.test(snapshot.previous_snapshot_id) && snapshot.previous_snapshot_id !== id) &&
    validArchiveUnitLayout(snapshot.content.objects) &&
    (snapshot.schema_version >= 2 || !snapshot.content.objects.some(object => object.coordinate.unit_kind)) &&
    snapshot.content.objects.every(object => Number.isFinite(object.duration) && object.duration >= 0)
}

async function resolvePeerArchiveSnapshot(
  sessions: PeerArchiveCapabilities['sessions'],
  grant: ArchiveGrant,
  snapshotID: string,
  expectedSequence?: number,
): Promise<ResolvedArchiveHead> {
  if (grant.snapshot_id !== undefined && (snapshotID !== grant.snapshot_id || !snapshotIDPattern.test(snapshotID))) {
    throw new Error('Invalid snapshot scope.')
  }
  const peers = uniquePeerSessions(sessions)
  if (peers.length === 0 || peers.length > maxPeerArchiveHeadFanout) throw new Error('No connected archive replica is available.')

  const results = await Promise.allSettled(peers.map(async session => {
    const response = await peerArchivesAPI.snapshot(session.node_id, grant.owner_subject_id, grant.archive_id, grant.grant_hash, snapshotID)
    return { response, session }
  }))
  const snapshots = results.flatMap(result => result.status === 'fulfilled' ? [result.value] : [])
  if (snapshots.length === 0) throw new Error('No connected archive replica returned the requested historical snapshot.')
  const first = snapshots[0]
  if (!first) throw new Error('No connected archive replica returned the requested historical snapshot.')
  // A conflicting response must not be counted as an unreachable peer.
  if (snapshots.some(item => item.response.node_id !== item.session.node_id ||
    item.response.snapshot.snapshot_id !== snapshotID ||
    item.response.snapshot.content.archive_id !== grant.archive_id ||
    item.response.snapshot.content_hash !== first.response.snapshot.content_hash ||
    item.response.snapshot.sequence !== (expectedSequence ?? first.response.snapshot.sequence) ||
    (grant.snapshot_id !== undefined && !validScopedSnapshot(item.response.snapshot, snapshotID)) ||
    item.response.snapshot.previous_snapshot_id !== first.response.snapshot.previous_snapshot_id)) {
    throw new Error('Connected archive replicas disagree about the immutable snapshot history.')
  }
  return { ...first.response, peerIdentityID: first.session.identity_id, providers: snapshots.map(item => item.session), unavailableReplicaCount: results.length - snapshots.length }
}

export function RemoteArchiveBrowser({ hideEmptyRestores = false, canExport = false }: { hideEmptyRestores?: boolean; canExport?: boolean } = {}) {
  const { t } = useI18n()
  const [nodeID, setNodeID] = useState('')
  const [loadedSnapshot, setSelectedSnapshot] = useState<ResolvedArchiveHead | null>(null)
  const [snapshotLoading, setSnapshotLoading] = useState(false)
  const [grantHash, setGrantHash] = useState('')
  const [playbackKeyEpoch, setPlaybackKeyEpoch] = useState('')
  const [inputReceiver, setInputReceiver] = useState<string>()
  const [recoveryPhrase, setRecoveryPhrase] = useState('')
  const [recoveryFile, setRecoveryFile] = useState<File | null>(null)
  const recoveryInput = useRef<HTMLInputElement | null>(null)
  const bindRecoveryInput = useCallback((input: HTMLInputElement | null) => {
    if (recoveryInput.current) recoveryInput.current.value = ''
    recoveryInput.current = input
  }, [])
  const [trackID, setTrackID] = useState('')
  const [playbackPlan, setPlaybackPlan] = useState<PeerPlaybackPlan | null>(null)
  const [playbackError, setPlaybackError] = useState('')
  const [playbackMessage, setPlaybackMessage] = useState('')
  const [authorizing, setAuthorizing] = useState<PlaybackAuthorization | null>(null)
  const [peerRecoveryPending, setPeerRecoveryPending] = useState(false)
  const [restoreConsent, setRestoreConsent] = useState('')
  const restoreRequest = useRef<AbortController | null>(null)
  const [restorePending, setRestorePending] = useState(false)
  const [restoreError, setRestoreError] = useState('')
  const [playingCopy, setPlayingCopy] = useState<string | null>(null)
  const [restoredCopy, setRestoredCopy] = useState<RestoredArchiveCopy | null>(null)
  const videoRef = useRef<HTMLVideoElement>(null)
  const hlsRef = useRef<{ destroy: () => void } | null>(null)
  const playlistURLRef = useRef('')
  const dekRef = useRef<Uint8Array | null>(null)
  const canExportRef = useRef(canExport)
  canExportRef.current = canExport
  const restoreOnlyGrantRef = useRef('')
  const playbackAttemptRef = useRef(0)
  const recoveryKeysRef = useRef<Awaited<ReturnType<typeof deriveRecoveryKeys>> | null>(null)
  const sessionKeyPairRef = useRef<ReturnType<typeof createSessionDEKKeyPair> | null>(null)
  const playbackScopeRef = useRef<PlaybackScope | null>(null)
  const peerRecoveryScopeRef = useRef<PlaybackBookmark | null>(null)
  const trackStartRef = useRef(0)
  const trackPlayerRef = useRef<((track: string, position: number) => void) | null>(null)
  // Authorization reveals the player below the form. Bring it into view
  // once per explicit unlock, never on capability polls or peer reconnects.
  useEffect(() => {
    if (playbackPlan) videoRef.current?.scrollIntoView?.({ block: 'nearest' })
  }, [playbackPlan])
  const headRequestRef = useRef(0)
  const queryClient = useQueryClient()
  const capabilities = useQuery({
    queryKey: ['peerArchives', 'capabilities'],
    queryFn: peerArchivesAPI.capabilities,
    staleTime: 0,
    refetchInterval: 5_000,
    refetchIntervalInBackground: false,
    retry: false,
  })
  const restoredCopiesQuery = useInfiniteQuery({
    queryKey: ['restoredArchives'],
    initialPageParam: '',
    queryFn: ({ pageParam }) => replicaRestoresAPI.list(pageParam),
    getNextPageParam: (page, _pages, after) => page.next_cursor && page.next_cursor > after
      && page.next_cursor === page.restored_archives.at(-1)?.recording_id ? page.next_cursor : undefined,
    staleTime: 30_000,
    retry: false,
  })
  const refetchCapabilities = capabilities.refetch
  const head = useMutation({
    mutationFn: (input: { sessions: PeerArchiveCapabilities['sessions']; grant: ArchiveGrant }) =>
      input.grant.snapshot_id === undefined
        ? resolvePeerArchiveHead(input.sessions, input.grant)
        : resolvePeerArchiveSnapshot(input.sessions, input.grant, input.grant.snapshot_id),
  })
  const destination = capabilities.data?.local_node_id
  const grants = capabilities.data?.capabilities ?? []
  const selectedGrant = grants.find(item => item.grant_hash === grantHash) ?? grants[0]
  const sessions = (capabilities.data?.sessions ?? []).filter(peer => selectedGrant && permitsSupplier(selectedGrant, peer.node_id))
  // A refreshed grant list can change the default while a head request is in flight.
  const scoped = selectedGrant?.snapshot_id !== undefined
  const selectedSnapshot = selectedGrant?.grant_hash === grantHash &&
    (!scoped || selectedGrant.snapshot_id === loadedSnapshot?.snapshot.snapshot_id) ? loadedSnapshot : null
  const selectedNodeSessions = sessions.filter(session => session.node_id === nodeID)
  const selectedPeerConnected = Boolean(selectedSnapshot && selectedNodeSessions.length > 0 &&
    new Set(selectedNodeSessions.map(session => session.identity_id)).size === 1 &&
    selectedNodeSessions[0]?.identity_id === selectedSnapshot.peerIdentityID)
  const selectedGrantActive = Boolean(selectedGrant && grants.some(grant => grant.owner_subject_id === selectedGrant.owner_subject_id &&
    grant.archive_id === selectedGrant.archive_id && grant.grant_hash === selectedGrant.grant_hash && Date.parse(grant.expires_at) > Date.now()))
  const selectedRestoreGrant = capabilities.data?.restore_capabilities?.find(item =>
    item.owner_subject_id === selectedGrant?.owner_subject_id && item.archive_id === selectedGrant?.archive_id &&
    (!item.snapshot_id || item.snapshot_id === selectedSnapshot?.snapshot.snapshot_id) && Date.parse(item.expires_at) > Date.now())
  // Another attempt would discard a pending reconnect's bookmark and accept
  // credentials that the current playback session will never consume.
  const playbackBusy = Boolean(authorizing || playbackPlan || playbackKeyEpoch)
  const timedPlaybackAvailable = Boolean(selectedSnapshot?.snapshot.content.objects.length &&
    selectedSnapshot.snapshot.content.objects.every(object => hasTimedArchiveUnits(object.coordinate)))
  const canAccessSnapshot = !snapshotLoading && !capabilities.error && selectedPeerConnected && selectedGrantActive && Boolean(selectedSnapshot && nodeID && destination)
  const canStartPlayback = canAccessSnapshot && timedPlaybackAvailable
  const canRestoreNative = canAccessSnapshot && !timedPlaybackAvailable && canExport && Boolean(selectedRestoreGrant) &&
    Boolean(selectedSnapshot?.snapshot.content.objects.length) && window.isSecureContext && window.location.protocol === 'https:'
  const canUnlock = canStartPlayback || canRestoreNative

  const clearRecoveryFile = useCallback(() => {
    if (recoveryInput.current) recoveryInput.current.value = ''
    setRecoveryFile(null)
  }, [])
  const clearRecoveryInputs = useCallback(() => {
    setInputReceiver(undefined)
    setRecoveryPhrase('')
    clearRecoveryFile()
  }, [clearRecoveryFile])

  // Credentials may be entered before an authorization attempt exists.
  const hasRecoveryInput = Boolean(recoveryPhrase || recoveryFile)
  useEffect(() => {
    if (!hasRecoveryInput) return
    if (!destination || inputReceiver !== destination || !selectedGrant || !selectedPeerConnected || capabilities.error) {
      clearRecoveryInputs()
      return
    }
    return scheduleGrantExpiry(playbackDeadline(selectedGrant, nodeID), clearRecoveryInputs)
  }, [hasRecoveryInput, inputReceiver, destination, nodeID, selectedGrant, selectedPeerConnected, capabilities.error, clearRecoveryInputs])

  const clearPlayback = useCallback(() => {
    clearRecoveryInputs()
    // Abort is best effort. Publication may already have committed on the
    // server. Never let an old request update a later playback session.
    restoreRequest.current?.abort()
    restoreRequest.current = null
    setRestorePending(false)
    playbackAttemptRef.current++
    playbackScopeRef.current = null
    restoreOnlyGrantRef.current = ''
    setAuthorizing(null)
    trackStartRef.current = 0
    trackPlayerRef.current = null
    const previous = hlsRef.current
    hlsRef.current = null
    previous?.destroy()
    if (videoRef.current) {
      videoRef.current.pause()
      videoRef.current.removeAttribute('src')
      videoRef.current.load()
    }
    if (playlistURLRef.current) URL.revokeObjectURL(playlistURLRef.current)
    playlistURLRef.current = ''
    dekRef.current?.fill(0)
    dekRef.current = null
    recoveryKeysRef.current?.destroy()
    recoveryKeysRef.current = null
    sessionKeyPairRef.current?.destroy()
    sessionKeyPairRef.current = null
    peerRecoveryScopeRef.current = null
    setPeerRecoveryPending(false)
    setPlaybackPlan(null)
    setTrackID('')
    setPlaybackKeyEpoch('')
    setRestoreConsent('')
  }, [clearRecoveryInputs])

  // Localhost can expose WebCrypto over HTTP. Sending a DEK requires TLS.
  const restoreHTTPS = window.isSecureContext && window.location.protocol === 'https:'
  const restoreScope = canExport && canAccessSnapshot && (playbackPlan || restoreOnlyGrantRef.current) && selectedRestoreGrant && destination && playbackKeyEpoch
    ? JSON.stringify([destination, nodeID, selectedSnapshot?.peerIdentityID, selectedGrant?.grant_hash,
      selectedRestoreGrant.owner_subject_id, selectedRestoreGrant.archive_id, selectedRestoreGrant.grant_hash,
      selectedSnapshot?.snapshot.snapshot_id, playbackKeyEpoch])
    : ''
  const restoreConfirmed = Boolean(restoreScope && restoreConsent === restoreScope)

  const restoreSelectedSnapshot = async () => {
    const snapshot = selectedSnapshot?.snapshot
    const dek = dekRef.current
    const grant = selectedRestoreGrant
    if (!snapshot || !dek || !grant?.grant_hash || !playbackKeyEpoch || !restoreHTTPS || !restoreConfirmed || restoreRequest.current) return
    const scope = playbackScopeRef.current
    if (!scope || scope.localNodeID !== destination || scope.snapshotID !== snapshot.snapshot_id || scope.keyEpoch !== playbackKeyEpoch ||
      scope.ownerSubjectID !== grant.owner_subject_id || scope.archiveID !== grant.archive_id ||
      scope.grantHash !== selectedGrant?.grant_hash || scope.nodeID !== nodeID ||
      scope.identityID !== selectedSnapshot?.peerIdentityID || isDocumentHidden()) return
    // Query state changes synchronously; the effect that aborts the request
    // may still be waiting for React to render when preflight resolves.
    const stillCurrent = () => {
      const latest = queryClient.getQueryState<PeerArchiveCapabilities>(['peerArchives', 'capabilities'])
      return canExportRef.current && !isDocumentHidden() && playbackScopeRef.current === scope && dekRef.current === dek &&
        Date.parse(grant.expires_at) > Date.now() && Date.parse(selectedGrant.expires_at) > Date.now() &&
        !latest?.error && permitsPlayback(latest?.data, scope, grant.grant_hash)
    }
    const deny = () => {
      clearPlayback()
      setPlaybackMessage('')
      setPlaybackError(t('identity.remotePlaybackAuthorizationUnavailable'))
    }
    const request = new AbortController()
    restoreRequest.current = request
    setRestorePending(true)
    setRestoreError('')
    setRestoredCopy(null)
    try {
      // The periodic list is for browsing. Refresh before serializing the
      // DEK, even if the list still advertises the confirmed grant.
      const current = await peerArchivesAPI.capabilities()
      if (restoreRequest.current !== request) return
      if (!permitsPlayback(current, scope, grant.grant_hash) || !stillCurrent()) return deny()
      const intent = {
        owner_subject_id: grant.owner_subject_id, grant_hash: grant.grant_hash,
        archive_id: scope.archiveID, snapshot_id: scope.snapshotID,
        key_epoch: scope.keyEpoch, confirm_plaintext_restore: true,
      } as const
      const checked = await replicaRestoresAPI.preflight(intent, request.signal)
      if (restoreRequest.current !== request) return
      if (!stillCurrent() || checked.local_node_id !== destination || checked.snapshot_id !== scope.snapshotID ||
        checked.key_epoch !== scope.keyEpoch) return deny()
      const result = await replicaRestoresAPI.restore({ ...intent, data_key: base64UrlBytes(dek) }, request.signal)
      if (restoreRequest.current !== request) return
      if (result.archive_id !== snapshot.content.archive_id || result.snapshot_id !== snapshot.snapshot_id || result.read_only !== true ||
        !result.recording_id || (result.playlist_url !== undefined && !isSafeRestoredPlaylistURL(result)) ||
        (result.original_url !== undefined && !isSafeRestoredOriginalURL(result))) {
        throw new TypeError('restored archive response is invalid')
      }
      restoreRequest.current = null
      setRestoredCopy(result)
      void restoredCopiesQuery.refetch()
      setPlaybackMessage(t('identity.remoteArchiveRestored'))
      clearPlayback()
    } catch (cause) {
      if (restoreRequest.current !== request) return
      restoreRequest.current = null
      setRestoreError(errorMessage(cause))
      clearPlayback()
    }
  }

  useEffect(() => {
    const clearSensitivePlayback = () => {
      const hasPlaybackState = Boolean(authorizing || peerRecoveryScopeRef.current || playbackScopeRef.current || dekRef.current || recoveryKeysRef.current || sessionKeyPairRef.current)
      if (hasPlaybackState || hasRecoveryInput) {
        clearPlayback()
        setPlaybackMessage('')
        setPlaybackError(t('identity.remotePlaybackPageHidden'))
      }
    }
    const handleVisibility = () => {
      if (document.visibilityState === 'hidden') {
        clearSensitivePlayback()
      } else if (document.visibilityState === 'visible') {
        void refetchCapabilities()
      }
    }
    const handlePageHide = () => clearSensitivePlayback()
    document.addEventListener('visibilitychange', handleVisibility)
    window.addEventListener('pagehide', handlePageHide)
    return () => {
      document.removeEventListener('visibilitychange', handleVisibility)
      window.removeEventListener('pagehide', handlePageHide)
    }
  }, [authorizing, refetchCapabilities, clearPlayback, hasRecoveryInput, t])

  useEffect(() => {
    const active = playbackScopeRef.current
    const scope = active ?? authorizing ?? peerRecoveryScopeRef.current
    if (!scope) return

    // A bookmark must pass the same checks as a playing session, including
    // after a peer returns but before the user has reauthorized playback.
    const connected = capabilities.data?.sessions.some(peer => peer.node_id === scope.nodeID)
    const grantStillActive = (capabilities.data?.capabilities ?? []).some(grant =>
      grant.owner_subject_id === scope.ownerSubjectID && grant.archive_id === scope.archiveID &&
      (!connected || permitsSupplier(grant, scope.nodeID)) && grant.grant_hash === scope.grantHash && (grant.snapshot_id === undefined || grant.snapshot_id === scope.snapshotID) && Date.parse(grant.expires_at) > Date.now())
    const identities = new Set((capabilities.data?.sessions ?? [])
      .filter(session => session.node_id === scope.nodeID).map(session => session.identity_id))
    const ambiguous = identities.size > 1 || (identities.size === 1 && !identities.has(scope.identityID))
    const receiverChanged = capabilities.data?.local_node_id !== scope.localNodeID
    if (capabilities.error || receiverChanged || !grantStillActive || ambiguous) {
      clearPlayback()
      setPlaybackMessage('')
      setPlaybackError(capabilities.error || receiverChanged ? t('identity.remotePlaybackAuthorizationUnavailable')
        : !grantStillActive ? t('identity.remotePlaybackGrantEnded') : t('identity.remotePlaybackPeerAmbiguous'))
    } else if (identities.size === 0) {
      if (authorizing && !active) clearPlayback()
      if (active) {
        const restoreOnly = Boolean(restoreOnlyGrantRef.current)
        const position = playbackPosition(videoRef.current, trackStartRef.current)
        clearPlayback()
        if (!restoreOnly) peerRecoveryScopeRef.current = { ...active, track: trackID, position }
      }
      setPlaybackMessage('')
      setPeerRecoveryPending(Boolean(peerRecoveryScopeRef.current))
      setPlaybackError(t('identity.remotePlaybackPeerDisconnected'))
    } else if (!active && peerRecoveryPending) {
      setPeerRecoveryPending(false)
      setPlaybackError('')
      setPlaybackMessage(t('identity.remotePlaybackPeerReconnected'))
    }
  }, [authorizing, capabilities.data, capabilities.dataUpdatedAt, capabilities.error, clearPlayback, peerRecoveryPending, playbackPlan, t, trackID])

  useEffect(() => {
    const restoreHash = restoreOnlyGrantRef.current
    if (!restoreHash) return
    const scope = playbackScopeRef.current ?? authorizing
    if (!canExport || !scope || capabilities.error || !permitsPlayback(capabilities.data, scope, restoreHash)) {
      clearPlayback()
      setPlaybackMessage('')
      setPlaybackError(t('identity.remotePlaybackAuthorizationUnavailable'))
      return
    }
    const grant = capabilities.data?.restore_capabilities?.find(item => item.grant_hash === restoreHash)
    if (!grant) return
    return scheduleGrantExpiry(Date.parse(grant.expires_at), () => {
      clearPlayback()
      setPlaybackMessage('')
      setPlaybackError(t('identity.remotePlaybackAuthorizationUnavailable'))
    })
  }, [authorizing, canExport, capabilities.data, capabilities.error, clearPlayback, playbackKeyEpoch, t])

  useEffect(() => {
    if (!canExport && (restoreConsent || restoreRequest.current)) {
      clearPlayback()
      setPlaybackMessage('')
      setPlaybackError(t('identity.remotePlaybackAuthorizationUnavailable'))
    }
  }, [canExport, clearPlayback, restoreConsent, t])

  // Handle a peer disconnect first, so clearing an interrupted restore
  // preserves just the playback bookmark, never restore consent or the key.
  useEffect(() => {
    if (!restoreConsent) return
    const invalidate = () => {
      setRestoreConsent('')
      if (restoreRequest.current) {
        clearPlayback()
        setPlaybackMessage('')
        setPlaybackError(t('identity.remotePlaybackAuthorizationUnavailable'))
      }
    }
    if (!restoreConfirmed || !selectedRestoreGrant) {
      invalidate()
      return
    }
    return scheduleGrantExpiry(Date.parse(selectedRestoreGrant.expires_at), invalidate)
  }, [clearPlayback, restoreConfirmed, restoreConsent, selectedRestoreGrant, t])

  useEffect(() => {
    const scope = playbackScopeRef.current ?? authorizing
    if (!scope) return
    const grant = (capabilities.data?.capabilities ?? []).find(item =>
      item.owner_subject_id === scope.ownerSubjectID && item.archive_id === scope.archiveID && item.grant_hash === scope.grantHash)
    if (!grant) return // The capability watcher above handles revocation.
    const attempt = playbackAttemptRef.current
    return scheduleGrantExpiry(playbackDeadline(grant, scope.nodeID), () => {
      if (playbackAttemptRef.current !== attempt) return
      clearPlayback()
      setPlaybackMessage('')
      setPlaybackError(t('identity.remotePlaybackGrantEnded'))
    })
  }, [authorizing, capabilities.data, clearPlayback, playbackPlan, t])

  useEffect(() => () => {
    restoreRequest.current?.abort()
    restoreRequest.current = null
    headRequestRef.current++
    playbackAttemptRef.current++
    trackStartRef.current = 0
    trackPlayerRef.current = null
    const previous = hlsRef.current
    hlsRef.current = null
    previous?.destroy()
    if (videoRef.current) { videoRef.current.pause(); videoRef.current.removeAttribute('src') }
    if (playlistURLRef.current) URL.revokeObjectURL(playlistURLRef.current)
    dekRef.current?.fill(0)
    dekRef.current = null
    recoveryKeysRef.current?.destroy()
    recoveryKeysRef.current = null
    sessionKeyPairRef.current?.destroy()
    sessionKeyPairRef.current = null
  }, [])

  const loadSnapshot = () => {
    if (!selectedGrant || sessions.length === 0) return
    clearPlayback()
    setGrantHash(selectedGrant.grant_hash)
    setSnapshotLoading(false)
    setSelectedSnapshot(null)
    setNodeID('')
    setPlaybackError('')
    setPlaybackMessage('')
    head.reset()
    const requestID = ++headRequestRef.current
    void head.mutateAsync({ sessions, grant: selectedGrant })
      .then(result => {
        if (requestID !== headRequestRef.current) return
        setSelectedSnapshot(result)
        setNodeID(result.node_id)
      })
      .catch(cause => {
        if (requestID !== headRequestRef.current) return
        const message = cause instanceof Error && cause.message.includes('disagree')
          ? t('identity.remoteArchiveReplicaConflict') : errorMessage(cause)
        setPlaybackError(message)
      })
  }

  const loadPreviousSnapshot = () => {
    const previousID = selectedSnapshot?.snapshot.previous_snapshot_id
    const expectedSequence = selectedSnapshot ? selectedSnapshot.snapshot.sequence - 1 : 0
    if (scoped || !previousID || expectedSequence < 1 || !selectedGrant || sessions.length === 0 || snapshotLoading) return
    clearPlayback()
    setPlaybackError('')
    setPlaybackMessage('')
    const requestID = ++headRequestRef.current
    setSnapshotLoading(true)
    void resolvePeerArchiveSnapshot(sessions, selectedGrant, previousID, expectedSequence)
      .then(result => {
        if (requestID !== headRequestRef.current) return
        setSelectedSnapshot(result)
        setNodeID(result.node_id)
      })
      .catch(cause => {
        if (requestID !== headRequestRef.current) return
        setPlaybackError(cause instanceof Error && cause.message.includes('disagree')
          ? t('identity.remoteArchiveReplicaConflict') : errorMessage(cause))
      })
      .finally(() => { if (requestID === headRequestRef.current) setSnapshotLoading(false) })
  }

  // Bind authorization before the first await. A lost session or revoked
  // grant must retire the attempt even if it returns before unwrap finishes.
  const beginPlayback = (scope: PlaybackAuthorization) => {
    const bookmark = peerRecoveryScopeRef.current
    // The initiating handler retains its current render's inputs while the form is cleared.
    clearPlayback()
    setAuthorizing(scope)
    setPlaybackError('')
    setPlaybackMessage('')
    return { bookmark, attemptID: playbackAttemptRef.current, initial: scope }
  }

  const assertProvider = (scope: PlaybackAuthorization, attemptID: number) => {
    const current = queryClient.getQueryState<PeerArchiveCapabilities>(['peerArchives', 'capabilities'])
    if (attemptID !== playbackAttemptRef.current || isDocumentHidden() || current?.error ||
      !permitsPlayback(current?.data, scope, restoreOnlyGrantRef.current || undefined) ||
      (Boolean(restoreOnlyGrantRef.current) && !canExportRef.current)) {
      throw new Error(t('identity.remotePlaybackAuthorizationUnavailable'))
    }
  }

  // Only discovery can move to another metadata-agreeing provider. Once an
  // epoch is selected, all reads and key material belong to that one scope.
  const selectProvider = async (source: ResolvedArchiveHead, grant: ArchiveGrant, attemptID: number,
    lookup: typeof peerArchivesAPI.keyEpochs, bookmark: PlaybackBookmark | null, recoveryIdentity?: string): Promise<PlaybackScope> => {
    const snapshotID = source.snapshot.snapshot_id
    // Reauthorizing a bookmark must never silently start a different playback session.
    if (!destination || (bookmark && (bookmark.localNodeID !== destination || bookmark.ownerSubjectID !== grant.owner_subject_id || bookmark.archiveID !== grant.archive_id ||
      bookmark.grantHash !== grant.grant_hash || bookmark.snapshotID !== snapshotID ||
      bookmark.nodeID !== source.node_id || bookmark.identityID !== source.peerIdentityID))) {
      throw new Error(t('identity.remotePlaybackAuthorizationUnavailable'))
    }
    const providers = source.providers.filter(peer =>
      (!bookmark || (peer.node_id === bookmark.nodeID && peer.identity_id === bookmark.identityID)) &&
      (recoveryIdentity === undefined || peer.identity_id === recoveryIdentity))
    if (!providers.length) throw new Error(t('identity.remotePlaybackWrongRecovery'))
    for (const peer of providers) {
      const scope = {
        localNodeID: destination, identityID: peer.identity_id, nodeID: peer.node_id, ownerSubjectID: grant.owner_subject_id,
        archiveID: grant.archive_id, grantHash: grant.grant_hash, snapshotID,
      }
      assertProvider(scope, attemptID)
      setAuthorizing(scope)
      let response
      try {
        response = await lookup(scope.nodeID, scope.ownerSubjectID, scope.archiveID, scope.grantHash, snapshotID)
      } catch (cause) {
        assertProvider(scope, attemptID)
        // 503 can mean local identity or authority is unavailable. Only
        // an explicit peer timeout permits trying another matching source.
        if (cause instanceof APIError && cause.status === 504 && cause.errorCode === 'peer_archive_timeout') continue
        throw cause
      }
      assertProvider(scope, attemptID)
      if (response.node_id !== scope.nodeID || response.archive_id !== scope.archiveID || response.snapshot_id !== snapshotID ||
        !Array.isArray(response.key_epochs) || response.key_epochs.length > 64) {
        throw new TypeError('remote archive key epoch response is invalid')
      }
      let previous = 1n << 64n
      for (const epoch of response.key_epochs) {
        if (typeof epoch !== 'string' || !/^[1-9][0-9]{0,19}$/u.test(epoch) || BigInt(epoch) >= previous) {
          throw new TypeError('remote archive key epoch list is invalid')
        }
        previous = BigInt(epoch)
      }
      const keyEpoch = response.key_epochs[0]
      if (bookmark && keyEpoch !== bookmark.keyEpoch) throw new Error(t('identity.remotePlaybackNoKeyEpoch'))
      if (!keyEpoch) continue
      setSelectedSnapshot({ ...source, node_id: scope.nodeID, peerIdentityID: scope.identityID })
      setNodeID(scope.nodeID)
      return { ...scope, keyEpoch }
    }
    throw new Error(t('identity.remotePlaybackNoKeyEpoch'))
  }

  const installPlayback = async (scope: PlaybackScope, dek: Uint8Array, attemptID: number, bookmark: PlaybackBookmark | null, manifest: ReplicaManifest, keySource: 'recovery' | 'passkey' = 'recovery') => {
    const assertCurrentAttempt = () => assertProvider(scope, attemptID)
    const snapshot = selectedSnapshot?.snapshot
    if (!snapshot) throw new Error(t('identity.remotePlaybackUnavailable'))
    assertCurrentAttempt()
    if (restoreOnlyGrantRef.current) {
      verifyPeerArchiveManifest(snapshot, manifest)
      assertCurrentAttempt()
      dekRef.current = dek
      playbackScopeRef.current = scope
      setAuthorizing(null)
      setPlaybackKeyEpoch(scope.keyEpoch)
      setPlaybackMessage(t('identity.remoteArchiveRestoreUnlocked'))
      return
    }
    const plan = createPeerPlaybackPlan(snapshot, manifest)
    const firstTrack = plan.tracks[0]
    if (!firstTrack) throw new TypeError('remote archive has no playable tracks')
    const video = videoRef.current
    if (!video) throw new Error(t('identity.remotePlaybackUnavailable'))
    const HlsModule = (await import('hls.js')).default
    assertCurrentAttempt()
    if (!HlsModule.isSupported()) throw new Error(t('identity.remotePlaybackMSEUnsupported'))
    const loadObject = async (objectID: string, signal: AbortSignal) => {
      assertCurrentAttempt()
      const object = plan.objects.get(objectID)
      if (!object) throw new TypeError('remote archive object is not in the verified manifest')
      const plaintext = await decryptPeerPlaybackObject(object, dek, (requestedID, offset, length, abortSignal) => {
        assertCurrentAttempt()
        if (requestedID !== objectID) throw new TypeError('remote archive object reference changed')
        return peerArchivesAPI.ciphertextRange(scope.nodeID, scope.ownerSubjectID, scope.archiveID, scope.grantHash, scope.snapshotID, scope.keyEpoch, objectID, offset, length, abortSignal)
      }, signal)
      try {
        assertCurrentAttempt()
        return plaintext
      } catch (error) {
        plaintext.fill(0)
        throw error
      }
    }
    // Only retain a position across disconnects. Never retain the old DEK
    // or reuse a bookmark for a different provider, grant, snapshot or epoch.
    const resume = bookmark && bookmark.localNodeID === scope.localNodeID && bookmark.nodeID === scope.nodeID && bookmark.identityID === scope.identityID &&
      bookmark.ownerSubjectID === scope.ownerSubjectID && bookmark.archiveID === scope.archiveID &&
      bookmark.grantHash === scope.grantHash && bookmark.snapshotID === scope.snapshotID &&
      bookmark.keyEpoch === scope.keyEpoch && plan.tracks.includes(bookmark.track) ? bookmark : null
    const playTrack = (track: string, position: number) => {
      assertCurrentAttempt()
      if (playbackScopeRef.current !== scope || dekRef.current !== dek || !plan.tracks.includes(track)) return
      const previous = hlsRef.current
      hlsRef.current = null
      previous?.destroy()
      if (playlistURLRef.current) URL.revokeObjectURL(playlistURLRef.current)
      playlistURLRef.current = URL.createObjectURL(new Blob([plan.playlist(track)], { type: 'application/vnd.apple.mpegurl' }))
      const hls = new HlsModule({
        enableWorker: true, lowLatencyMode: false, maxBufferLength: 20, startPosition: position,
        fLoader: createPeerArchiveFragmentLoader(loadObject),
      })
      hlsRef.current = hls
      trackStartRef.current = position
      setTrackID(track)
      hls.on(HlsModule.Events.ERROR, (_event, data) => {
        if (!data.fatal || hlsRef.current !== hls) return
        clearPlayback()
        setPlaybackMessage('')
        setPlaybackError(t('identity.remotePlaybackFailed'))
      })
      hls.attachMedia(video)
      if (hlsRef.current === hls) hls.loadSource(playlistURLRef.current)
    }
    dekRef.current = dek
    playbackScopeRef.current = scope
    setAuthorizing(null)
    setPlaybackKeyEpoch(scope.keyEpoch)
    setPlaybackPlan(plan)
    trackPlayerRef.current = playTrack
    playTrack(resume?.track ?? firstTrack, resume?.position ?? 0)
    if (playbackScopeRef.current !== scope) return
    setPlaybackMessage(t(keySource === 'passkey' ? 'identity.remotePlaybackPasskeyReady' : 'identity.remotePlaybackReady'))
  }

  const startPlayback = async () => {
    if (playbackBusy || !canUnlock || !destination || !nodeID || !selectedGrant || !selectedSnapshot) return
    const { bookmark, attemptID, initial } = beginPlayback({
      localNodeID: destination, identityID: selectedSnapshot.peerIdentityID, nodeID, ownerSubjectID: selectedGrant.owner_subject_id,
      archiveID: selectedGrant.archive_id, grantHash: selectedGrant.grant_hash, snapshotID: selectedSnapshot.snapshot.snapshot_id,
    })
    if (!timedPlaybackAvailable && selectedRestoreGrant) restoreOnlyGrantRef.current = selectedRestoreGrant.grant_hash
    let entropy: Uint8Array | null = null
    let keys: Awaited<ReturnType<typeof deriveRecoveryKeys>> | null = null
    let dek: Uint8Array | null = null
    try {
      if (!window.isSecureContext || !globalThis.crypto?.subtle) throw new Error(t('identity.remotePlaybackNeedsHTTPS'))
      assertProvider(initial, attemptID)
      if (inputReceiver !== destination || (!recoveryFile && !recoveryPhrase.trim())) throw new Error(t('identity.remotePlaybackRecoveryRequired'))
      entropy = recoveryFile
        ? await decodeRecoveryFileBlob(recoveryFile)
        : recoveryEntropyFromMnemonic(recoveryPhrase)
      assertProvider(initial, attemptID)
      keys = await deriveRecoveryKeys(entropy)
      if (attemptID !== playbackAttemptRef.current || isDocumentHidden()) {
        keys.destroy()
        keys = null
        throw new Error(t('identity.remotePlaybackAuthorizationUnavailable'))
      }
      recoveryKeysRef.current = keys
      entropy.fill(0)
      entropy = null
      const scope = await selectProvider(selectedSnapshot, selectedGrant, attemptID, peerArchivesAPI.keyEpochs, bookmark, keys.identityId)
      assertProvider(scope, attemptID)
      const { nodeID: supplier, ownerSubjectID, archiveID, grantHash: hash, snapshotID, keyEpoch } = scope
      const [manifest, envelope] = await Promise.all([
        peerArchivesAPI.manifest(supplier, ownerSubjectID, archiveID, hash, snapshotID, keyEpoch),
        peerArchivesAPI.keyEnvelope(supplier, ownerSubjectID, archiveID, hash, snapshotID, keyEpoch),
      ])
      assertProvider(scope, attemptID)
      if (manifest.snapshot_id !== snapshotID || manifest.archive_id !== archiveID || manifest.key_epoch !== keyEpoch) {
        throw new TypeError('remote replica manifest binding is invalid')
      }
      dek = await openArchiveDEK(envelope as KeyEnvelope, {
        archiveId: archiveID, keyEpoch, signerKeyId: keys.signerKeyId,
        signerPublicKey: keys.signingPublicKey, recipientPrivateKey: keys.encryptionPrivateKey,
      })
      assertProvider(scope, attemptID)
      dekRef.current = dek
      await installPlayback(scope, dek, attemptID, bookmark, manifest)
      dek = null
    } catch (cause) {
      if (attemptID === playbackAttemptRef.current) {
        clearPlayback()
        setPlaybackError(cause instanceof Error && cause.message.startsWith('remote archive')
          ? t('identity.remotePlaybackFailed') : errorMessage(cause))
      }
      const failedDEK = dek as Uint8Array | null
      failedDEK?.fill(0)
      dek = null
    } finally {
      entropy?.fill(0)
      if (keys && recoveryKeysRef.current === keys) {
        keys.destroy()
        recoveryKeysRef.current = null
      }
    }
  }

  const startPlaybackWithPasskey = async () => {
    if (playbackBusy || !canUnlock || !destination || !nodeID || !selectedGrant || !selectedSnapshot) return
    const { bookmark, attemptID, initial } = beginPlayback({
      localNodeID: destination, identityID: selectedSnapshot.peerIdentityID, nodeID, ownerSubjectID: selectedGrant.owner_subject_id,
      archiveID: selectedGrant.archive_id, grantHash: selectedGrant.grant_hash, snapshotID: selectedSnapshot.snapshot.snapshot_id,
    })
    if (!timedPlaybackAvailable && selectedRestoreGrant) restoreOnlyGrantRef.current = selectedRestoreGrant.grant_hash
    let dek: Uint8Array | null = null
    let keyPair: ReturnType<typeof createSessionDEKKeyPair> | null = null
    try {
      if (!window.isSecureContext || !globalThis.crypto?.subtle) throw new Error(t('identity.remotePlaybackNeedsHTTPS'))
      assertProvider(initial, attemptID)
      const activeKeyPair = createSessionDEKKeyPair()
      keyPair = activeKeyPair
      sessionKeyPairRef.current = activeKeyPair
      const options = await globalIdentityAPI.loginOptions(base64UrlBytes(activeKeyPair.publicKey))
      assertProvider(initial, attemptID)
      const credential = await navigator.credentials.get({ publicKey: webAuthnRequestOptions(options) })
      assertProvider(initial, attemptID)
      await globalIdentityAPI.loginFinish(serializeAssertionCredential(credential))
      assertProvider(initial, attemptID)
      const passkeySession = await globalIdentityAPI.session()
      assertProvider(initial, attemptID)
      if (!passkeySession.authenticated || !passkeySession.identity_id || !passkeySession.global_csrf_token || !passkeySession.playback_key_bound) {
        throw new Error(t('identity.remotePlaybackPasskeyUnavailable'))
      }

      const snapshot = selectedSnapshot.snapshot
      const scope = await selectProvider(selectedSnapshot, selectedGrant, attemptID, globalIdentityAPI.sessionKeyEpochs, bookmark)
      assertProvider(scope, attemptID)
      const { nodeID: supplier, keyEpoch: epoch } = scope
      const [manifest, envelope] = await Promise.all([
        peerArchivesAPI.manifest(supplier, selectedGrant.owner_subject_id, selectedGrant.archive_id, selectedGrant.grant_hash, snapshot.snapshot_id, epoch),
        globalIdentityAPI.sessionDEKEnvelope(
          supplier, selectedGrant.owner_subject_id, selectedGrant.archive_id, selectedGrant.grant_hash,
          snapshot.snapshot_id, epoch, passkeySession.global_csrf_token,
        ),
      ])
      assertProvider(scope, attemptID)
      if (manifest.snapshot_id !== snapshot.snapshot_id || manifest.archive_id !== snapshot.content.archive_id || manifest.key_epoch !== epoch) {
        throw new TypeError('remote replica manifest binding is invalid')
      }
      const binding: SessionDEKBinding = {
        archiveId: snapshot.content.archive_id,
        snapshotId: snapshot.snapshot_id,
        keyEpoch: epoch,
        ownerSubjectId: selectedGrant.owner_subject_id,
        grantHash: selectedGrant.grant_hash,
        supplierNodeId: supplier,
      }
      dek = await openSessionDEKEnvelope(envelope, activeKeyPair.privateKey, binding)
      if (attemptID !== playbackAttemptRef.current || isDocumentHidden()) {
        dek.fill(0)
        dek = null
        throw new Error(t('identity.remotePlaybackAuthorizationUnavailable'))
      }
      dekRef.current = dek
      await installPlayback(scope, dek, attemptID, bookmark, manifest, 'passkey')
      dek = null
    } catch (cause) {
      if (attemptID === playbackAttemptRef.current) {
        clearPlayback()
        setPlaybackError(cause instanceof Error && cause.message.startsWith('remote archive')
          ? t('identity.remotePlaybackFailed') : errorMessage(cause))
      }
      const failedDEK = dek as Uint8Array | null
      failedDEK?.fill(0)
      dek = null
    } finally {
      if (keyPair && sessionKeyPairRef.current === keyPair) {
        keyPair.destroy()
        sessionKeyPairRef.current = null
      }
    }
  }

  const changeTrack = (value: string) => {
    try {
      trackPlayerRef.current?.(value, playbackPosition(videoRef.current, trackStartRef.current))
    } catch {
      clearPlayback()
      setPlaybackMessage('')
      setPlaybackError(t('identity.remotePlaybackFailed'))
    }
  }

  const restoredArchives = restoredCopiesQuery.data?.pages.flatMap(page => page.restored_archives) ?? []
  const emptyRestores = restoredCopiesQuery.isSuccess && restoredArchives.length === 0 && !restoredCopiesQuery.hasNextPage
  const restoredCopiesSection = emptyRestores && hideEmptyRestores ? null : emptyRestores
    ? <details className="mb-4 rounded-lg border border-border bg-card px-4 py-3">
        <summary className="cursor-pointer text-sm font-medium">
          {t('identity.restoredArchivesTitle')} <span className="ml-1 text-xs font-normal text-muted-foreground">{t('identity.restoredArchivesEmpty')}</span>
        </summary>
        <p className="mt-2 text-xs text-muted-foreground">{t('identity.restoredArchivesHelp')}</p>
      </details>
    : <Card className="mb-4">
    <CardHeader><CardTitle>{t('identity.restoredArchivesTitle')}</CardTitle><p className="text-xs text-muted-foreground">{t('identity.restoredArchivesHelp')}</p></CardHeader>
    <CardContent className="space-y-3">
      {restoredCopiesQuery.isLoading && <p role="status" className="text-sm text-muted-foreground">{t('common.loading')}</p>}
      {restoredCopiesQuery.error && <p role="alert" className="text-sm text-destructive">{errorMessage(restoredCopiesQuery.error)}</p>}
      {restoredArchives.filter(copy => copy.read_only === true).map(copy => <div key={`${copy.archive_id}:${copy.snapshot_id}`} className="space-y-1 rounded-md border border-border p-3 text-xs">
        <p className="font-medium">{t('identity.restoredArchiveReadOnly')}</p>
        <p className="break-all">{t('identity.restoredArchiveID')}: <span className="font-mono">{copy.archive_id}</span></p>
        <p className="break-all">{copy.sequence !== undefined ? `#${copy.sequence} · ` : ''}<span className="font-mono">{copy.snapshot_id}</span></p>
        {copy.previous_snapshot_id && <p className="break-all text-muted-foreground">{t('identity.restoredArchivePrevious')}: <span className="font-mono">{copy.previous_snapshot_id}</span></p>}
        {isSafeRestoredPlaylistURL(copy)
          ? <>
            <div className="flex flex-wrap items-center gap-3">
              <Button type="button" variant="outline" size="sm" aria-expanded={playingCopy === copy.recording_id}
                onClick={() => setPlayingCopy(current => current === copy.recording_id ? null : copy.recording_id)}>
                {playingCopy === copy.recording_id ? t('identity.closeRestoredPlayer') : t('identity.playRestoredCopy')}
              </Button>
              <a className="text-primary underline" href={copy.playlist_url}>{t('identity.remoteArchiveRestoredPlaylist')}</a>
            </div>
            {playingCopy === copy.recording_id && <RecordingPlayer recordingId={copy.recording_id} restored />}
          </>
          : <p className="text-muted-foreground">{t('identity.remoteArchiveRestorePlaybackUnavailable')}</p>}
        {canExport && isSafeRestoredOriginalURL(copy) && <a className="text-primary underline" href={copy.original_url} download>{t('identity.remoteArchiveDownloadOriginal')}</a>}
      </div>)}
      {restoredCopiesQuery.hasNextPage && <Button type="button" variant="outline" disabled={restoredCopiesQuery.isFetching}
        onClick={() => void restoredCopiesQuery.fetchNextPage()}>{t('identity.moreRestoredArchives')}</Button>}
    </CardContent>
  </Card>

  if (capabilities.isLoading) return restoredCopiesSection
  if (capabilities.error && !playbackPlan) return <>{restoredCopiesSection}<Card className="mb-4"><CardContent className="pt-5 text-sm text-destructive" role="alert">{errorMessage(capabilities.error)}</CardContent></Card></>
  if (grants.length === 0 && !playbackPlan) {
    return <>{restoredCopiesSection}{playbackError ? <Card className="mb-4"><CardContent className="pt-5 text-sm text-destructive" role="alert">{playbackError}</CardContent></Card> : null}</>
  }

  return <>{restoredCopiesSection}<Card className="mb-4">
    <CardHeader><CardTitle>{t('identity.remoteArchiveBrowse')}</CardTitle><p className="text-xs text-muted-foreground">{t('identity.remoteArchiveHelp')}</p></CardHeader>
    <CardContent className="space-y-3">
      <div className="grid gap-3">
        <label className="block space-y-1.5 text-sm">{t('identity.remoteArchiveCapability')}<select className="flex h-9 w-full rounded-md border border-input bg-background px-3 py-1 text-sm" value={selectedGrant?.grant_hash ?? ''} onChange={event => { headRequestRef.current++; clearPlayback(); setSnapshotLoading(false); setSelectedSnapshot(null); setNodeID(''); setPlaybackError(''); setGrantHash(event.target.value); head.reset() }}>
          {grants.map(item => <option key={item.grant_hash} value={item.grant_hash}>{item.archive_id} · {item.owner_subject_id}{item.snapshot_id !== undefined && ` · ${t('identity.remoteArchiveScope', { id: item.snapshot_id })}`}</option>)}
        </select></label>
      </div>
      {sessions.length === 0 && <p className="text-xs text-muted-foreground">{t('identity.remoteArchiveNoConnectedReplicas')}</p>}
      <Button type="button" variant="outline" size="sm" disabled={sessions.length === 0 || !selectedGrant || head.isPending} onClick={loadSnapshot}>
        {head.isPending ? t('common.loading') : t(scoped ? 'identity.remoteArchiveLoadExact' : 'identity.remoteArchiveLoad')}
      </Button>
      {playbackError && !selectedSnapshot && <p role="alert" className="text-sm text-destructive">{playbackError}</p>}
      {selectedSnapshot && <>
        {selectedSnapshot.unavailableReplicaCount ? <p role="status" className="text-xs text-amber-700 dark:text-amber-300">{t('identity.remoteArchivePartialReplicas', { checked: selectedSnapshot.providers.length, total: selectedSnapshot.providers.length + selectedSnapshot.unavailableReplicaCount })}</p> : null}
        <div className="max-h-80 space-y-2 overflow-y-auto rounded-md border border-border bg-muted/30 p-3 text-xs">
          <p>{t(scoped ? 'identity.remoteArchiveExactSequence' : 'identity.remoteArchiveSequence', { sequence: selectedSnapshot.snapshot.sequence, count: selectedSnapshot.snapshot.content.objects.length })}</p>
          <p className="break-all font-mono">{selectedSnapshot.snapshot.snapshot_id}</p>
          <div className="flex flex-wrap gap-2">
            {!scoped && selectedSnapshot.snapshot.previous_snapshot_id && <Button type="button" variant="outline" size="sm" disabled={snapshotLoading || head.isPending} onClick={loadPreviousSnapshot}>{snapshotLoading ? t('common.loading') : t('identity.remoteArchivePrevious')}</Button>}
            {!scoped && head.data && selectedSnapshot.snapshot.snapshot_id !== head.data.snapshot.snapshot_id && <Button type="button" variant="outline" size="sm" disabled={snapshotLoading || head.isPending} onClick={loadSnapshot}>{t('identity.remoteArchiveLatest')}</Button>}
          </div>
          <ol aria-label={t('identity.remoteArchiveObjects')} className="space-y-1">
            {selectedSnapshot.snapshot.content.objects.slice(-24).map((object, index) => <li key={`${object.coordinate.session_id}-${object.coordinate.track_id}-${object.coordinate.source_epoch}-${object.coordinate.discontinuity_sequence}-${object.coordinate.sequence}-${index}`} className="rounded border border-border/60 px-2 py-1">
              <span className="font-mono">{object.coordinate.track_id} · {object.coordinate.source_epoch}:{object.coordinate.discontinuity_sequence}:{object.coordinate.sequence}</span>
              <span className="ml-2 text-muted-foreground">#{object.timeline_ordinal} · {hasTimedArchiveUnits(object.coordinate) ? `${object.duration.toFixed(2)}s` : `${object.coordinate.unit_kind} · ${object.coordinate.stream_offset ?? 0} B`}</span>
            </li>)}
          </ol>
        </div>
        <div className="space-y-3 rounded-md border border-border p-3">
          <p className="text-sm font-medium">{t(timedPlaybackAvailable ? 'identity.remotePlaybackTitle' : 'identity.remoteArchiveNativeUnlockTitle')}</p>
          <p className="text-xs text-muted-foreground">{t(timedPlaybackAvailable ? 'identity.remotePlaybackHelp' : 'identity.remoteArchiveNativeUnlockHelp')}</p>
          <p className="text-xs text-muted-foreground">{t('identity.remotePlaybackPasskeyHelp')}</p>
          {playbackKeyEpoch && <p role="status" className="text-xs text-muted-foreground">{t('identity.remotePlaybackSelectedEpoch', { epoch: playbackKeyEpoch })}</p>}
          <label className="block space-y-1.5 text-sm">{t('identity.remotePlaybackRecoveryPhrase')}<textarea disabled={playbackBusy} className="min-h-20 w-full rounded-md border border-input bg-background px-3 py-2 font-mono text-xs" value={recoveryPhrase} onChange={event => { setInputReceiver(destination); setRecoveryPhrase(event.target.value); clearRecoveryFile() }} autoComplete="off" spellCheck={false} /></label>
          <label className="block space-y-1.5 text-sm">{t('identity.remotePlaybackRecoveryFile')}<Input ref={bindRecoveryInput} disabled={playbackBusy} type="file" accept=".irrc,application/octet-stream" onChange={event => { setInputReceiver(destination); setRecoveryFile(event.target.files?.[0] ?? null); if (event.target.files?.[0]) setRecoveryPhrase('') }} /></label>
          <div className="flex flex-wrap gap-2">
            <Button type="button" size="sm" disabled={playbackBusy || !canUnlock || head.isPending || (!recoveryFile && !recoveryPhrase.trim())} onClick={() => void startPlayback()}>{t(timedPlaybackAvailable ? 'identity.remotePlaybackStart' : 'identity.remoteArchiveNativeUnlock')}</Button>
            <Button type="button" size="sm" variant="outline" disabled={playbackBusy || !canUnlock || head.isPending} onClick={() => void startPlaybackWithPasskey()}>{t(timedPlaybackAvailable ? 'identity.remotePlaybackPasskey' : 'identity.remoteArchiveNativeUnlockPasskey')}</Button>
            {playbackPlan && <>
              {playbackPlan.tracks.length > 1 && <label className="flex items-center gap-2 text-sm">{t('identity.remotePlaybackTrack')}<select aria-label={t('identity.remotePlaybackTrack')} className="h-9 rounded-md border border-input bg-background px-3" value={trackID} onChange={event => changeTrack(event.target.value)}>{playbackPlan.tracks.map(track => <option key={track} value={track}>{track}</option>)}</select></label>}
              <Button type="button" size="sm" variant="outline" onClick={clearPlayback}>{t('identity.remotePlaybackStop')}</Button>
            </>}
            {restoreOnlyGrantRef.current && playbackKeyEpoch && <Button type="button" size="sm" variant="outline" onClick={clearPlayback}>{t('identity.remoteArchiveLock')}</Button>}
          </div>
          {(playbackPlan || restoreOnlyGrantRef.current) && dekRef.current && canExport && selectedRestoreGrant && <div className="space-y-2 rounded-md border border-amber-500/40 bg-amber-500/5 p-3">
            <p className="text-sm font-medium">{t('identity.remoteArchiveRestoreTitle')}</p>
            <p className="text-xs text-muted-foreground">{t('identity.remoteArchiveRestoreHelp')}</p>
            <label className="flex items-start gap-2 text-xs">
              <input type="checkbox" className="mt-0.5" checked={restoreConfirmed} disabled={restorePending || !restoreScope} onChange={event => setRestoreConsent(event.target.checked ? restoreScope : '')} />
              <span>{t('identity.remoteArchiveRestoreConfirm')}</span>
            </label>
            <Button type="button" size="sm" variant="outline" disabled={!restoreConfirmed || restorePending || !restoreHTTPS} onClick={() => void restoreSelectedSnapshot()}>
              {restorePending ? t('common.loading') : t('identity.remoteArchiveRestoreAction')}
            </Button>
            {!restoreHTTPS && <p className="text-xs text-destructive">{t('identity.remoteArchiveRestoreNeedsHTTPS')}</p>}
          </div>}
          {playbackMessage && <p role="status" className="text-xs text-muted-foreground">{playbackMessage}</p>}
          {playbackError && <p role="alert" className="text-sm text-destructive">{playbackError}</p>}
      {timedPlaybackAvailable && <video ref={videoRef} controls playsInline preload="auto" hidden={!playbackPlan} className="aspect-video w-full rounded-md bg-black" />}
        </div>
      </>}
      {restoredCopy && <div className="rounded-md border border-border bg-muted/30 p-3 text-xs" role="status">
        <p>{t('identity.remoteArchiveRestored')}</p>
        <p className="break-all font-mono">{restoredCopy.recording_id} · {restoredCopy.snapshot_id}</p>
        {isSafeRestoredPlaylistURL(restoredCopy)
          ? <a className="text-primary underline" href={restoredCopy.playlist_url}>{t('identity.remoteArchiveRestoredPlaylist')}</a>
          : <p>{t('identity.remoteArchiveRestorePlaybackUnavailable')}</p>}
        {canExport && isSafeRestoredOriginalURL(restoredCopy) && <a className="text-primary underline" href={restoredCopy.original_url} download>{t('identity.remoteArchiveDownloadOriginal')}</a>}
      </div>}
      {restoreError && <p role="alert" className="text-sm text-destructive">{restoreError}</p>}
    </CardContent>
  </Card></>
}
