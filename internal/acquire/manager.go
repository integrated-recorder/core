// Package acquire owns recording lifecycles and the shared HLS polling and
// original-byte acquisition path.
package acquire

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"maps"
	"net/http"
	"os"
	"reflect"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/integrated-recorder/core/internal/adapterproto"
	"github.com/integrated-recorder/core/internal/archiveindex"
	"github.com/integrated-recorder/core/internal/domain"
	"github.com/integrated-recorder/core/internal/hls"
	"github.com/integrated-recorder/core/internal/network"
	"github.com/integrated-recorder/core/internal/runtimehook"
	"github.com/integrated-recorder/core/internal/runtimehost/recordingowner"
	"github.com/integrated-recorder/core/internal/storage"
	"github.com/integrated-recorder/core/internal/storagediagnostic"
)

type Resolver interface {
	Resolve(context.Context, string, json.RawMessage, *adapterproto.ResourceRef) (adapterproto.MediaSource, error)
}

// Refresher is an optional adapter operation. It is deliberately separate
// from Resolver so existing test and embedding implementations remain valid.
type Refresher interface {
	Refresh(context.Context, string, *adapterproto.ResourceRef, adapterproto.MediaSource) (adapterproto.MediaSource, error)
}

// RefreshPreparer separates validation from adapter-owned state mutation so
// Core can apply its network policy before a refresh transaction is committed.
type RefreshPreparer interface {
	PrepareRefresh(context.Context, string, *adapterproto.ResourceRef, adapterproto.MediaSource) (adapterproto.MediaSource, func() error, error)
}

// MetadataPreparer is optional so protocol-v1 adapters without metadata
// support keep working without a polling loop. The returned state commit is
// applied only after Core accepts the observation for the current media
// generation and durably stores any canonical revision.
type MetadataPreparer interface {
	PrepareMetadata(context.Context, string, *adapterproto.ResourceRef, adapterproto.MediaSource) (adapterproto.MetadataResult, func() error, bool, error)
}

// TimedEventPreparer is optional. Its cursor is read only from the durable
// archive and is acknowledged only after an owner-fenced event batch commit.
type TimedEventPreparer interface {
	PrepareTimedEvents(context.Context, string, string, *adapterproto.ResourceRef, adapterproto.MediaSource, json.RawMessage) (adapterproto.TimedEventStream, bool, error)
}

// OwnershipToken aliases the Runtime Host's durable owner identity so the
// acquisition layer and Host cannot drift into subtly different token shapes.
type OwnershipToken = recordingowner.Owner

// CanonicalCommitFence authorizes a complete canonical Recording mutation.
// Implementations must hold the per-Recording cross-process fence for the
// entire callback, not just until owner validation completes.
type CanonicalCommitFence interface {
	WithCommit(OwnershipToken, func() error) error
	WithUnownedCommit(string, func() error) error
}

// CanonicalRecoveryFence serializes managed startup recovery against every
// cross-process canonical commit and invalidates all pre-restart owner tokens
// before the recovery callback is allowed to mutate archive state.
type CanonicalRecoveryFence interface {
	WithFencedRecovery(func() error) error
}

// HistoricalScratchCoordinator reserves Engine-independent Host scratch
// capacity for one historical fetch window.
type HistoricalScratchCoordinator interface {
	AcquireHistoricalScratch(context.Context, string, int, int64) error
	ReleaseHistoricalScratch(context.Context, string) error
}

type SourceValidator func(context.Context, string) error

type entry struct {
	// persistMu serializes durable root-document writes and archive deletion.
	// Callers always acquire it before mu, and never hold mu across storage I/O.
	persistMu       sync.Mutex
	mu              sync.Mutex
	observerMu      sync.Mutex
	observerCutoff  bool
	recording       *domain.Recording
	deleted         bool
	cancel          context.CancelFunc
	done            chan struct{}
	stopRequested   chan struct{}
	stopOnce        sync.Once
	manifestCancel  context.CancelFunc
	observerCancel  context.CancelFunc
	media           adapterproto.MediaSource
	mediaGeneration uint64
	livePlayback    *livePlaybackProjection
	metadataLatest  *domain.MetadataRevision
	// shardedGapObservations tracks only the bounded runtime gap projection.
	// It prevents each metadata poll from appending the same gap observation.
	shardedGapObservations map[string]domain.Gap
	refreshGate            chan struct{}
	scheduler              *segmentScheduler
	adapterID              string
	resource               *adapterproto.ResourceRef
	ownership              *OwnershipToken
	terminalErr            error
	// storageFailureDiagnostic retains the first internal storage error chain.
	// Public state and Stop errors continue to use sanitized terminalErr.
	storageFailureDiagnostic             error
	storageDiagnosticPersistenceFailures uint64
	recoveryAttempts                     int
	recoveryNoProgress                   int
	recoveryManifestStarted              bool
	// pendingRecoveryRelease retains an exact terminal owner token when Host
	// release fails. Scheduler queue capacity never owns this obligation.
	pendingRecoveryRelease  *OwnershipToken
	recoveryReleaseDue      time.Time
	recoveryReleaseAttempts int
	recoveryAfterRelease    bool
	nextHistoricalWorkerID  uint64
	historicalWorkers       map[segmentTaskKey]historicalAcquisitionActor
	handoverGate            chan struct{}
	handoverWake            chan struct{}
	// recoveryGate serializes historical commits with source handover. The
	// source worker holds it after live work drains until resume or retirement.
	recoveryGate    chan struct{}
	handover        *handoverOperation
	stream          *streamCapture
	streamReceivers map[string]*streamFDReceive
	streamCursors   map[string]StreamBoundary
	streamDiscarded bool
	// handoverCandidate owns bounded, non-canonical payload reservations until
	// the first scheduler adopts them or the worker is torn down.
	handoverCandidate *handoverContinuationCandidate
	// handoverFirstCommitStarted is guarded by mu and limits test barriers to
	// the first media segment adopted by a transferred Engine.
	handoverFirstCommitStarted bool
	handoverFirstCommitPending bool
}

type Manager struct {
	store                            *storage.Store
	ingest                           *storage.IngestService
	storageDiagnostics               StorageFailureDiagnosticRecorder
	client                           *http.Client
	historicalFetch                  *historicalFetchGovernor
	historicalSpools                 *historicalSpoolPool
	historicalScratchCoordinator     HistoricalScratchCoordinator
	historicalScratchReleaseMu       sync.Mutex
	pendingHistoricalScratchReleases map[string]struct{}
	resolver                         Resolver
	validate                         SourceValidator
	mu                               sync.RWMutex
	startCreationMu                  sync.Mutex
	entries                          map[string]*entry
	prepared                         map[string]preparedHandover
	streamInputs                     map[*entry]struct{}
	handoverMu                       sync.Mutex
	// freshGeneration leaves existing archive documents read-only and does
	// not take ownership of them. It is used for a candidate Engine generation
	// that must not recover/interrupt work owned by an older Engine.
	freshGeneration         bool
	closed                  bool
	starts                  sync.WaitGroup
	startsWait              sync.Once
	startsDone              chan struct{}
	managementEntryIDs      []string
	managementEntryIDsValid bool
	canonicalFence          CanonicalCommitFence
	startAttempted          bool
	terminalOwnerRelease    func(context.Context, OwnershipToken) error
	autoRecovery            *automaticRecoveryScheduler

	// fetchBoundaryHook is a deterministic test seam for scheduler-owned
	// generation checks. It is configured before recording goroutines start.
	fetchBoundaryHook func(uri string)
	// storageWriteHook is a deterministic test seam used to block asynchronous
	// canonical writes without coupling HTTP body reads to filesystem latency.
	storageWriteHook func()
	// storageSnapshotWriteHook is a deterministic test seam for manifest
	// snapshot persistence; production leaves it nil.
	storageSnapshotWriteHook func()
	// storageMetadataWriteHook blocks queued root metadata writes in deterministic
	// storage-delay tests. Production leaves it nil.
	storageMetadataWriteHook func()
	// storageWriteFailureHook injects deterministic persistence failures for
	// retry/no-redownload tests. Production leaves it nil.
	storageWriteFailureHook func() error
	// Metadata polling is fixed policy in production; the interval seam keeps
	// lifecycle tests deterministic without waiting for the production cadence.
	metadataPollInterval time.Duration
	// metadataClock is a deterministic test seam. Production leaves it nil.
	metadataClock func() time.Time
	// stopDrainTimeout bounds operator-requested draining of already admitted
	// live work. Host shutdown continues to use its separate cancellation path.
	stopDrainTimeout time.Duration
}

// StorageFailureDiagnosticRecorder is the private durable sink for the first
// structured storage failure associated with a recording.
type StorageFailureDiagnosticRecorder interface {
	RecordFirst(storagediagnostic.Diagnostic) (storagediagnostic.Diagnostic, bool, error)
}

// OwnedRecordingState is a bounded, non-payload runtime snapshot. It avoids
// cloning full canonical segment histories for process inventory checks.
type OwnedRecordingState struct {
	ID        string
	State     domain.RecordingState
	StartedAt time.Time
}

// StartupMode makes archive ownership behavior explicit when constructing a
// recorder manager. RecoverExisting preserves the established single-process
// startup recovery semantics. FreshGeneration reads no existing archives into
// the worker registry and performs no startup recovery writes.
type StartupMode uint8

const (
	RecoverExisting StartupMode = iota
	FreshGeneration
)

var errManagerClosed = errors.New("recording manager is closed")

var (
	ErrStartUnconfirmed                     = errors.New("recording start could not be confirmed")
	ErrOwnershipRequired                    = errors.New("recording ownership token is required")
	ErrCanonicalFenceRequired               = errors.New("canonical commit fence is not configured")
	ErrCanonicalRecoveryFenceRequired       = errors.New("managed archive recovery requires an owner fence")
	ErrInvalidOwnershipToken                = errors.New("recording ownership token is invalid")
	ErrFenceConfigurationClosed             = errors.New("canonical commit fence must be configured before recording starts")
	ErrHistoricalScratchCoordinatorRequired = errors.New("historical scratch coordinator is required")
	ErrHistoricalScratchConfigurationClosed = errors.New("historical scratch coordinator must be configured before recording starts")
	ErrDirectPersistRequiresQueue           = errors.New("owned recording persistence requires the buffered commit path")
	ErrHandoverUnavailable                  = errors.New("recording is not eligible for handover")
	// ErrHandoverSourceRefreshRequired tells the Runtime Host that target
	// preflight found an expired/refresh-rejected source while the source Engine
	// is still active. Protocol v1 does not promise concurrent/idempotent
	// adapter refresh, so the Host must drain the source before retrying.
	ErrHandoverSourceRefreshRequired = errors.New("source must be drained before handover refresh")
	// ErrHandoverSourceBoundaryRequired tells the Runtime Host that the source
	// is live but its current manifest has no uncommitted media object. The Host
	// must drain the source before waiting for the next object so the final
	// canonical tail is stable before ownership can transfer.
	ErrHandoverSourceBoundaryRequired = errors.New("source must be drained before waiting for a continuation boundary")
	ErrHandoverConflict               = errors.New("recording handover is already in progress")
	ErrHandoverOwnerMismatch          = errors.New("recording handover owner does not match")
	ErrHandoverTargetInvalid          = errors.New("recording handover target is invalid")
	ErrHandoverOwnerNotTransferred    = errors.New("recording ownership has not transferred")
)

// ErrActiveRecording is returned when a management operation attempts to
// delete a recording whose acquisition worker is still active.
var ErrActiveRecording = errors.New("active recording cannot be deleted")

// ErrListLimit is returned when a bounded management snapshot would exceed
// the caller's maximum recording count.
var ErrListLimit = errors.New("recording list exceeds management limit")

func NewManager(store *storage.Store, client *http.Client, resolver Resolver, validate SourceValidator) (*Manager, error) {
	// NewManager is the compatibility constructor for an unmanaged, single
	// process recorder. Runtime-managed Engines must use
	// NewManagerWithFencedRecovery for recovery instead.
	return newManagerWithMode(store, client, resolver, validate, RecoverExisting)
}

// NewManagerWithMode constructs a fresh managed generation. Existing archive
// recovery is intentionally rejected here because it mutates canonical state;
// callers must provide both the commit and recovery fences through
// NewManagerWithFencedRecovery. Fresh generations may observe prior archives
// through read-only Get/List projections but own only recordings they start.
func NewManagerWithMode(store *storage.Store, client *http.Client, resolver Resolver, validate SourceValidator, mode StartupMode) (*Manager, error) {
	if mode == RecoverExisting {
		return nil, ErrCanonicalRecoveryFenceRequired
	}
	return newManagerWithMode(store, client, resolver, validate, mode)
}

// NewManagerWithFencedRecovery constructs a managed recorder and performs
// startup recovery only inside the Runtime Host's cross-process recovery
// barrier. The commit fence is installed before the barrier can mutate any
// canonical archive. The recovery barrier must invalidate old owner tokens
// and hold the same locks used by WithCommit for its entire callback.
func NewManagerWithFencedRecovery(store *storage.Store, client *http.Client, resolver Resolver, validate SourceValidator, fence CanonicalCommitFence, recovery CanonicalRecoveryFence) (*Manager, error) {
	if fence == nil || recovery == nil {
		return nil, ErrCanonicalRecoveryFenceRequired
	}
	m, err := newManagerWithMode(store, client, resolver, validate, FreshGeneration)
	if err != nil {
		return nil, err
	}
	if err := m.ConfigureCanonicalCommitFence(fence); err != nil {
		_ = m.Close(context.Background())
		return nil, err
	}
	var loaded []*domain.Recording
	if err := recovery.WithFencedRecovery(func() error {
		var loadErr error
		loaded, loadErr = store.LoadAll()
		if loadErr != nil {
			return loadErr
		}
		for _, recording := range loaded {
			if recording.State != domain.StateRecording {
				continue
			}
			migrated, migrationErr := migrateLivePresentation(recording)
			if migrationErr != nil {
				return migrationErr
			}
			if migrated {
				if saveErr := store.SaveRecording(recording); saveErr != nil {
					return saveErr
				}
			}
		}
		return nil
	}); err != nil {
		_ = m.Close(context.Background())
		return nil, err
	}
	entries := make(map[string]*entry, len(loaded))
	for _, recording := range loaded {
		var metadataLatest *domain.MetadataRevision
		// Sealed archives cannot resume or accept historical repair. Their
		// history remains available through explicit materialization.
		if isShardedRecording(recording) && (!recording.ArchiveSealed || recording.State == domain.StateRecording) {
			if err := m.loadShardedRuntimeTail(recording); err != nil {
				return nil, err
			}
			var metadataErr error
			metadataLatest, metadataErr = m.latestShardedMetadata(recording.ID)
			if metadataErr != nil {
				return nil, metadataErr
			}
		}
		entries[recording.ID] = &entry{
			recording: recording, done: closedChannel(), livePlayback: buildLivePlaybackProjection(recording), metadataLatest: metadataLatest,
			shardedGapObservations: shardedGapObservationIndex(recording.Gaps),
		}
	}
	m.mu.Lock()
	m.entries = entries
	m.freshGeneration = false
	m.mu.Unlock()
	return m, nil
}

func newManagerWithMode(store *storage.Store, client *http.Client, resolver Resolver, validate SourceValidator, mode StartupMode) (*Manager, error) {
	if store == nil {
		return nil, fmt.Errorf("storage is required")
	}
	if mode != RecoverExisting && mode != FreshGeneration {
		return nil, fmt.Errorf("invalid recording manager startup mode")
	}
	if client == nil {
		client = network.NewPublicHTTPClient(25 * time.Second)
	}
	if validate == nil {
		validate = network.ValidatePublicURL
	}
	var loaded []*domain.Recording
	var err error
	if mode == RecoverExisting {
		loaded, err = store.LoadAll()
		if err != nil {
			return nil, err
		}
		for _, recording := range loaded {
			if recording.State != domain.StateRecording {
				continue
			}
			migrated, migrationErr := migrateLivePresentation(recording)
			if migrationErr != nil {
				return nil, migrationErr
			}
			if migrated {
				var saveErr error
				if isShardedRecording(recording) {
					saveErr = store.SaveRecordingHeader(context.Background(), shardedHeaderCopy(recording))
				} else {
					saveErr = store.SaveRecording(recording)
				}
				if saveErr != nil {
					return nil, saveErr
				}
			}
		}
	}
	ingest, err := store.IngestService()
	if err != nil {
		return nil, err
	}
	if resolver == nil {
		resolver = unavailableResolver{}
	}
	clientCopy := *client
	baseTransport := clientCopy.Transport
	if baseTransport == nil {
		baseTransport = http.DefaultTransport
	}
	historicalFetch := newHistoricalFetchGovernor(func() storage.IngestSnapshot { return ingest.Snapshot() })
	clientCopy.Transport = historicalPriorityRoundTripper{base: baseTransport, governor: historicalFetch}
	m := &Manager{
		store: store, ingest: ingest, client: &clientCopy,
		historicalFetch: historicalFetch, historicalSpools: processHistoricalSpools,
		resolver: resolver, validate: validate, entries: map[string]*entry{}, prepared: make(map[string]preparedHandover),
		freshGeneration: mode == FreshGeneration, startsDone: make(chan struct{}),
		stopDrainTimeout: operatorStopDrainTimeout,
	}
	for _, recording := range loaded {
		var metadataLatest *domain.MetadataRevision
		if isShardedRecording(recording) && (!recording.ArchiveSealed || recording.State == domain.StateRecording) {
			if err := m.loadShardedRuntimeTail(recording); err != nil {
				return nil, err
			}
			metadataLatest, err = m.latestShardedMetadata(recording.ID)
			if err != nil {
				return nil, err
			}
		}
		m.entries[recording.ID] = &entry{
			recording: recording, done: closedChannel(), livePlayback: buildLivePlaybackProjection(recording), metadataLatest: metadataLatest,
			shardedGapObservations: shardedGapObservationIndex(recording.Gaps),
		}
	}
	return m, nil
}

// ConfigureHistoricalScratchCoordinator installs Runtime Host scratch
// admission. Configure it before the Manager starts recording work.
func (m *Manager) ConfigureHistoricalScratchCoordinator(coordinator HistoricalScratchCoordinator) error {
	if m == nil || coordinator == nil {
		return ErrHistoricalScratchCoordinatorRequired
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.startAttempted || m.closed {
		return ErrHistoricalScratchConfigurationClosed
	}
	m.historicalScratchCoordinator = coordinator
	return nil
}

// ConfigureStorageFailureDiagnostics installs the private management sink.
// Diagnostic persistence is best effort and never changes canonical commit
// failure behavior.
func (m *Manager) ConfigureStorageFailureDiagnostics(recorder StorageFailureDiagnosticRecorder) error {
	if m == nil || recorder == nil {
		return errors.New("storage failure diagnostic recorder is required")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.startAttempted || m.closed {
		return ErrFenceConfigurationClosed
	}
	m.storageDiagnostics = recorder
	return nil
}

// ConfigureCanonicalCommitFence installs the Runtime Host ownership fence.
// It must be called before the Manager admits its first recording start.
func (m *Manager) ConfigureCanonicalCommitFence(fence CanonicalCommitFence) error {
	if m == nil || fence == nil {
		return ErrCanonicalFenceRequired
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.startAttempted {
		return ErrFenceConfigurationClosed
	}
	m.canonicalFence = fence
	return nil
}

// ConfigureTerminalOwnerRelease installs the Host callback used after a
// worker has durably published its terminal state. It must be configured
// before the manager admits any Recording starts.
func (m *Manager) ConfigureTerminalOwnerRelease(release func(context.Context, OwnershipToken) error) error {
	if m == nil || release == nil {
		return ErrCanonicalFenceRequired
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.startAttempted {
		return ErrFenceConfigurationClosed
	}
	m.terminalOwnerRelease = release
	return nil
}

// ConfigureAutomaticArchiveRecovery starts the bounded Core-owned recovery
// coordinator. Host ownership still comes only from the authenticated Engine
// callback. Configuration must happen before the first managed recording.
func (m *Manager) ConfigureAutomaticArchiveRecovery(claim func(context.Context, string) (OwnershipToken, error)) error {
	if m == nil || claim == nil {
		return ErrCanonicalFenceRequired
	}
	m.mu.Lock()
	if m.startAttempted || m.closed || m.autoRecovery != nil {
		m.mu.Unlock()
		return ErrFenceConfigurationClosed
	}
	recoverExisting := !m.freshGeneration
	scheduler := newAutomaticRecoveryScheduler(m, claim)
	m.autoRecovery = scheduler
	m.mu.Unlock()
	scheduler.start()
	if recoverExisting {
		scheduler.mu.Lock()
		scheduler.rescan = true
		scheduler.mu.Unlock()
		scheduler.signal()
	}
	return nil
}

// HandoverSnapshot is the bounded, serializable continuation context needed to
// prepare another Engine. It never serializes a worker, network connection or
// buffered media. Native streams carry private, single-use rendezvous tickets.
type HandoverSnapshot struct {
	// Set by the Host only for a verified successor of this source adapter.
	// The unmodified source snapshot remains the rollback context.
	AdapterChanged bool                      `json:"adapter_changed,omitempty"`
	SourceRoot     string                    `json:"source_root,omitempty"`
	StreamCommitBy int64                     `json:"stream_commit_by_ms,omitempty"`
	Streams        map[string]StreamBoundary `json:"streams,omitempty"`
	RecordingID    string                    `json:"recording_id"`
	Owner          OwnershipToken            `json:"owner"`
	AdapterID      string                    `json:"adapter_id"`
	Media          adapterproto.MediaSource  `json:"media"`
	Resource       *adapterproto.ResourceRef `json:"resource,omitempty"`
}

// HandoverTargetIdentity is Host-selected process identity for a prepared
// target. The Engine does not choose either value.
type HandoverTargetIdentity struct {
	EngineGeneration string `json:"engine_generation"`
	WorkerInstance   string `json:"worker_instance"`
}

type handoverOperationState uint8

const (
	handoverRequested handoverOperationState = iota + 1
	handoverDraining
	handoverPaused
	handoverResuming
	handoverCompleted
	handoverAborted
)

type handoverOperation struct {
	stream           *streamBarrier
	ctx              context.Context
	cancel           context.CancelFunc
	expected         OwnershipToken
	state            handoverOperationState
	resumeErr        error
	snapshot         HandoverSnapshot
	paused           chan struct{}
	resumed          chan struct{}
	resume           chan struct{}
	complete         chan struct{}
	pausedOnce       sync.Once
	resumedOnce      sync.Once
	resumeOnce       sync.Once
	completeOnce     sync.Once
	recoveryGateHeld bool
}

type preparedHandover struct {
	streams            map[string]*streamFDReceive
	snapshot           HandoverSnapshot
	target             HandoverTargetIdentity
	active             bool
	media              adapterproto.MediaSource
	refreshStateCommit func() error
	continuation       *handoverContinuationCandidate
	rootFingerprint    [32]byte
}

// handoverContinuationCandidate is a bounded, volatile preflight result. Its
// payloads are governed by the shared ingest budget and are never canonical
// until the owner token has been transferred and the scheduler submits them.
type handoverContinuationCandidate struct {
	source          hls.MediaSegment
	epoch           uint64
	ordinal         uint64
	initID          string
	initPayload     *storage.IngestPayload
	mediaPayload    *storage.IngestPayload
	rootFingerprint [32]byte
}

const maxHandoverSnapshotBytes = 1 << 20

// Handover manifest probing is read-only and bounded independently from the
// caller's larger orchestration deadline.
const handoverProbeTimeout = 15 * time.Second

// handoverCutoffTimeout bounds an orphaned cutoff if the Host loses the
// corresponding migration attempt before it can explicitly resume the source.
const handoverCutoffTimeout = 2 * time.Minute

func (m *Manager) HandoverSnapshot(id string) (HandoverSnapshot, error) {
	e, ok := m.entry(id)
	if !ok {
		return HandoverSnapshot{}, storage.ErrNotFound
	}
	e.mu.Lock()
	paused := e.handover != nil && e.handover.state == handoverPaused
	if e.recording == nil || e.recording.State != domain.StateRecording || e.ownership == nil || (e.scheduler == nil && e.stream == nil && !paused) || e.done == nil {
		e.mu.Unlock()
		return HandoverSnapshot{}, ErrHandoverUnavailable
	}
	if !paused {
		defer e.mu.Unlock()
		return makeHandoverSnapshot(id, *e.ownership, e.adapterID, e.media, e.resource)
	}
	op := e.handover
	snapshot := cloneHandoverSnapshot(op.snapshot)
	e.mu.Unlock()
	// Read through the source provider only after all admitted writes have
	// drained. A different provider must observe this exact canonical root.
	recording, err := m.store.LoadRecordingReadOnly(id)
	if err != nil || recording == nil || recording.ID != id || recording.State != domain.StateRecording {
		return HandoverSnapshot{}, ErrHandoverUnavailable
	}
	root, err := handoverRootFingerprint(recording)
	e.mu.Lock()
	stillPaused := e.handover == op && op.state == handoverPaused && sameOwner(e.ownership, snapshot.Owner)
	if err == nil && stillPaused {
		snapshot.SourceRoot = hex.EncodeToString(root[:])
		op.snapshot.SourceRoot = snapshot.SourceRoot
	}
	e.mu.Unlock()
	if err != nil || !stillPaused {
		return HandoverSnapshot{}, ErrHandoverUnavailable
	}
	return snapshot, nil
}

// RequestHandoverCutoff closes source admission promptly without waiting for
// the already-started source cohort to drain. The Host can issue this to every
// eligible Recording before it starts bounded migration work.
func (m *Manager) RequestHandoverCutoff(ctx context.Context, id string, expected OwnershipToken) error {
	if ctx == nil {
		return context.Canceled
	}
	e, ok := m.entry(id)
	if !ok {
		return storage.ErrNotFound
	}
	if err := acquireHandoverGate(ctx, e); err != nil {
		return err
	}
	defer releaseHandoverGate(e)
	_, err := m.requestHandoverCutoff(e, id, expected)
	return err
}

// CancelHandoverCutoff releases a source admission cutoff when Host-side
// preflight fails before ownership transfer. It is idempotent for a source
// that has not yet begun its worker-boundary pause.
func (m *Manager) CancelHandoverCutoff(ctx context.Context, id string, expected OwnershipToken) error {
	if ctx == nil {
		return context.Canceled
	}
	e, ok := m.entry(id)
	if !ok {
		return storage.ErrNotFound
	}
	if err := acquireHandoverGate(ctx, e); err != nil {
		return err
	}
	defer releaseHandoverGate(e)
	e.mu.Lock()
	op := e.handover
	if op == nil {
		e.mu.Unlock()
		return nil
	}
	if !sameOwner(&op.expected, expected) {
		e.mu.Unlock()
		return ErrHandoverOwnerMismatch
	}
	e.mu.Unlock()
	m.abortOrResumeTimedOutPause(e, op)
	return nil
}

func (m *Manager) requestHandoverCutoff(e *entry, id string, expected OwnershipToken) (*handoverOperation, error) {
	e.mu.Lock()
	if !sameOwner(e.ownership, expected) || e.recording == nil || e.recording.State != domain.StateRecording || e.cancel == nil || e.handoverWake == nil {
		e.mu.Unlock()
		return nil, ErrHandoverOwnerMismatch
	}
	// A continuous input can move only while its original session is live.
	// Never try to reacquire an unseekable URL or an adapter's StreamRef.
	native := e.recording.UnitKind != domain.UnitSegment
	if native && (e.stream == nil || e.stream.ended || e.stream.detached || e.stream.ctx.Err() != nil) {
		e.mu.Unlock()
		return nil, ErrHandoverUnavailable
	}
	if native {
		// Do not park a just-opened or stalled input with no proven prefix.
		// It remains stoppable and a later pass can retry after the first
		// committed unit on every track.
		for _, track := range e.recording.Tracks {
			if track == nil || track.MediaCount == 0 {
				e.mu.Unlock()
				return nil, ErrHandoverUnavailable
			}
		}
	}
	if op := e.handover; op != nil {
		if !sameOwner(&op.expected, expected) || op.state == handoverResuming || op.state == handoverCompleted || op.state == handoverAborted {
			e.mu.Unlock()
			return nil, ErrHandoverConflict
		}
		if op.state == handoverPaused || op.stream != nil {
			e.mu.Unlock()
			return op, nil
		}
		scheduler := e.scheduler
		e.mu.Unlock()
		if scheduler == nil {
			return nil, ErrHandoverUnavailable
		}
		establishHandoverCutoff(e, scheduler)
		return op, nil
	}
	opCtx, cancel := context.WithTimeout(context.Background(), handoverCutoffTimeout)
	op := &handoverOperation{
		ctx: opCtx, cancel: cancel, expected: expected, state: handoverRequested,
		paused: make(chan struct{}), resumed: make(chan struct{}),
		resume: make(chan struct{}), complete: make(chan struct{}),
	}
	e.handover = op
	if native {
		m.startStreamCutoff(e, op)
		e.mu.Unlock()
		return op, nil
	}
	scheduler := e.scheduler
	e.mu.Unlock()
	if scheduler == nil {
		cancel()
		e.mu.Lock()
		if e.handover == op {
			e.handover = nil
		}
		e.mu.Unlock()
		return nil, ErrHandoverUnavailable
	}
	establishHandoverCutoff(e, scheduler)
	return op, nil
}

func establishHandoverCutoff(e *entry, scheduler *segmentScheduler) {
	// The scheduler lock acquisition is the cutoff linearization point shared
	// with worker task claims. Once set, only the separately tracked manifest
	// and source observers are canceled; segment response bodies are untouched.
	scheduler.beginHandoverCutoff()
	e.closeObserverCommitAdmission()
	e.mu.Lock()
	manifestCancel, observerCancel := e.manifestCancel, e.observerCancel
	e.mu.Unlock()
	if manifestCancel != nil {
		manifestCancel()
	}
	if observerCancel != nil {
		observerCancel()
	}
	signalHandover(e)
}

// Observer canonical callbacks use this small admission gate so a callback
// that began before cutoff can finish its durable write while a later batch or
// metadata observation cannot advance state on the old Engine.
func (e *entry) beginObserverCanonicalCommit() bool {
	e.observerMu.Lock()
	defer e.observerMu.Unlock()
	return !e.observerCutoff
}

func (e *entry) closeObserverCommitAdmission() {
	e.observerMu.Lock()
	e.observerCutoff = true
	e.observerMu.Unlock()
}

func (e *entry) openObserverCommitAdmission() {
	e.observerMu.Lock()
	e.observerCutoff = false
	e.observerMu.Unlock()
}

// PauseForHandover waits for the already-requested source cutoff cohort and
// admitted canonical callbacks to drain. A timeout aborts the pause and
// resumes the source under its old token.
func (m *Manager) PauseForHandover(ctx context.Context, id string, expected OwnershipToken) (HandoverSnapshot, error) {
	if ctx == nil {
		return HandoverSnapshot{}, context.Canceled
	}
	e, ok := m.entry(id)
	if !ok {
		return HandoverSnapshot{}, storage.ErrNotFound
	}
	if err := acquireHandoverGate(ctx, e); err != nil {
		return HandoverSnapshot{}, err
	}
	defer releaseHandoverGate(e)

	e.mu.Lock()
	if !sameOwner(e.ownership, expected) || e.recording == nil || e.recording.State != domain.StateRecording || e.cancel == nil || e.handoverWake == nil {
		e.mu.Unlock()
		return HandoverSnapshot{}, ErrHandoverOwnerMismatch
	}
	e.mu.Unlock()
	op, err := m.requestHandoverCutoff(e, id, expected)
	if err != nil {
		return HandoverSnapshot{}, err
	}
	e.mu.Lock()
	if op.state == handoverPaused {
		snapshot := cloneHandoverSnapshot(op.snapshot)
		e.mu.Unlock()
		return snapshot, nil
	}
	e.mu.Unlock()

	select {
	case <-op.paused:
		e.mu.Lock()
		if op.state == handoverPaused {
			snapshot := cloneHandoverSnapshot(op.snapshot)
			e.mu.Unlock()
			return snapshot, nil
		}
		e.mu.Unlock()
		return HandoverSnapshot{}, ErrHandoverUnavailable
	case <-e.done:
		return HandoverSnapshot{}, ErrHandoverUnavailable
	case <-op.ctx.Done():
		m.abortOrResumeTimedOutPause(e, op)
		return HandoverSnapshot{}, op.ctx.Err()
	case <-ctx.Done():
		m.abortOrResumeTimedOutPause(e, op)
		return HandoverSnapshot{}, ctx.Err()
	}
}

func (m *Manager) abortOrResumeTimedOutPause(e *entry, op *handoverOperation) {
	e.mu.Lock()
	if e.handover != op {
		e.mu.Unlock()
		return
	}
	if op.state == handoverPaused {
		op.state = handoverResuming
		e.handover = nil
		if op.cancel != nil {
			op.cancel()
		}
		op.resumeOnce.Do(func() { close(op.resume) })
		resumed := op.resumed
		e.mu.Unlock()
		<-resumed
		m.releaseHandoverRecoveryGate(e, op)
		return
	}
	// The worker's bounded cohort drain observes op.ctx and resumes the source
	// scheduler before publishing the normal poll loop.
	if op.cancel != nil {
		op.cancel()
	}
	resumed := op.resumed
	e.mu.Unlock()
	signalHandover(e)
	<-resumed
}

// ResumeHandover restarts a parked source under the current Host owner token.
// It accepts the unchanged token for a pre-transfer abort, or a strictly newer
// epoch for the same source generation/instance after Host rollback.
func (m *Manager) ResumeHandover(id string, newOwner OwnershipToken, snapshot HandoverSnapshot) error {
	e, ok := m.entry(id)
	if !ok {
		return storage.ErrNotFound
	}
	if err := acquireHandoverGate(context.Background(), e); err != nil {
		return err
	}
	defer releaseHandoverGate(e)
	e.mu.Lock()
	op := e.handover
	// The optional provider proof may have been issued after Pause returned.
	// The Host retains the original source snapshot for a pre-CAS abort.
	if op != nil && snapshot.SourceRoot == "" {
		snapshot.SourceRoot = op.snapshot.SourceRoot
	}
	if op == nil || op.state != handoverPaused || id != snapshot.RecordingID || !sameHandoverSnapshot(op.snapshot, snapshot) ||
		!validOwnershipToken(newOwner) || newOwner.RecordingID != id ||
		newOwner.EngineGeneration != op.expected.EngineGeneration || newOwner.WorkerInstance != op.expected.WorkerInstance ||
		(newOwner.Epoch != op.expected.Epoch && newOwner.Epoch <= op.expected.Epoch) {
		e.mu.Unlock()
		return ErrHandoverOwnerMismatch
	}
	e.mu.Unlock()
	if err := m.withOwnershipCommit(&newOwner, func() error { return nil }); err != nil {
		return err
	}
	e.mu.Lock()
	if e.handover != op || op.state != handoverPaused {
		e.mu.Unlock()
		return ErrHandoverConflict
	}
	ownerCopy := newOwner
	e.ownership = &ownerCopy
	e.media = cloneMediaSource(snapshot.Media)
	e.resource = cloneResourceRef(snapshot.Resource)
	op.state = handoverResuming
	if op.cancel != nil {
		op.cancel()
	}
	op.resumeOnce.Do(func() { close(op.resume) })
	e.mu.Unlock()
	<-op.resumed
	e.mu.Lock()
	resumeErr := op.resumeErr
	e.mu.Unlock()
	m.releaseHandoverRecoveryGate(e, op)
	return resumeErr
}

// CompleteHandover detaches a fully drained, parked source Engine without
// changing the canonical Recording or releasing the Host's transferred owner.
func (m *Manager) CompleteHandover(id string, expectedOld OwnershipToken) error {
	e, ok := m.entry(id)
	if !ok {
		return storage.ErrNotFound
	}
	if err := acquireHandoverGate(context.Background(), e); err != nil {
		return err
	}
	defer releaseHandoverGate(e)
	e.mu.Lock()
	op := e.handover
	if op == nil && len(e.streamReceivers) != 0 && e.stream == nil && sameOwner(e.ownership, expectedOld) {
		e.mu.Unlock()
		return m.discardFencedStreamTarget(e, expectedOld)
	}
	if op == nil || op.state != handoverPaused || !sameOwner(&op.expected, expectedOld) || !sameOwner(e.ownership, expectedOld) {
		e.mu.Unlock()
		return ErrHandoverOwnerMismatch
	}
	e.mu.Unlock()
	err := m.withOwnershipCommit(&expectedOld, func() error { return nil })
	if err == nil {
		return ErrHandoverOwnerNotTransferred
	}
	if !errors.Is(err, recordingowner.ErrStaleOwner) {
		return err
	}
	m.mu.Lock()
	if m.entries[id] != e {
		m.mu.Unlock()
		return ErrHandoverConflict
	}
	e.mu.Lock()
	if e.handover != op || op.state != handoverPaused {
		e.mu.Unlock()
		m.mu.Unlock()
		return ErrHandoverConflict
	}
	delete(m.entries, id)
	m.managementEntryIDsValid = false
	if op.stream != nil {
		e.stream.detached = true
		if len(e.streamReceivers) == 0 {
			if m.streamInputs == nil {
				m.streamInputs = make(map[*entry]struct{})
			}
			m.streamInputs[e] = struct{}{}
		}
	}
	m.mu.Unlock()
	op.state = handoverCompleted
	if op.cancel != nil {
		op.cancel()
	}
	op.completeOnce.Do(func() { close(op.complete) })
	e.mu.Unlock()
	if op.stream != nil {
		<-op.stream.released
		m.releaseHandoverRecoveryGate(e, op)
		return op.stream.err
	}
	<-e.done
	m.releaseHandoverRecoveryGate(e, op)
	return nil
}

// PrepareHandoverTarget performs a read-only manifest readiness probe. Before
// source drain it never fetches init/media payloads or stages a continuation.
func (m *Manager) PrepareHandoverTarget(ctx context.Context, snapshot HandoverSnapshot, target HandoverTargetIdentity) error {
	return m.PrepareHandoverTargetWithSourceState(ctx, snapshot, target, false)
}

// PrepareHandoverTargetAfterSourceDrain allows target refresh and next-payload
// staging only after the trusted Runtime Host has paused and drained the
// source Engine. The candidate remains read-only and is held in bounded ingest
// memory until ownership transfers.
func (m *Manager) PrepareHandoverTargetAfterSourceDrain(ctx context.Context, snapshot HandoverSnapshot, target HandoverTargetIdentity) error {
	return m.PrepareHandoverTargetWithSourceState(ctx, snapshot, target, true)
}

// PrepareHandoverTargetWithSourceState is the common implementation for the
// Host's two preflight phases. sourceDrained is an internal Host assertion; it
// must never be populated from a public product API.
func (m *Manager) PrepareHandoverTargetWithSourceState(ctx context.Context, snapshot HandoverSnapshot, target HandoverTargetIdentity, sourceDrained bool) error {
	if ctx == nil {
		return context.Canceled
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	validated, err := validateHandoverSnapshot(snapshot)
	if err != nil || !validTargetIdentity(target) {
		return ErrHandoverTargetInvalid
	}
	m.handoverMu.Lock()
	defer m.handoverMu.Unlock()
	m.mu.RLock()
	if m.closed {
		m.mu.RUnlock()
		return errManagerClosed
	}
	if _, exists := m.entries[validated.RecordingID]; exists {
		m.mu.RUnlock()
		return ErrHandoverConflict
	}
	existing, preparedExists := m.prepared[validated.RecordingID]
	m.mu.RUnlock()
	if preparedExists && (existing.active || existing.target != target) {
		return ErrHandoverConflict
	}
	recording, err := m.store.LoadRecordingReadOnly(validated.RecordingID)
	if err != nil || recording == nil || recording.ID != validated.RecordingID || recording.State != domain.StateRecording {
		if preparedExists {
			m.discardPreparedHandoverLocked(validated.RecordingID)
		}
		return ErrHandoverUnavailable
	}
	rootFingerprint, err := handoverRootFingerprint(recording)
	if err != nil || (validated.SourceRoot != "" && (!sourceDrained || validated.SourceRoot != hex.EncodeToString(rootFingerprint[:]))) {
		if preparedExists {
			m.discardPreparedHandoverLocked(validated.RecordingID)
		}
		return ErrHandoverUnavailable
	}
	if isShardedRecording(recording) {
		if err := m.loadShardedRuntimeTail(recording); err != nil {
			if preparedExists {
				m.discardPreparedHandoverLocked(validated.RecordingID)
			}
			return ErrHandoverUnavailable
		}
	}
	if preparedExists {
		if sameHandoverSnapshot(existing.snapshot, validated) && existing.rootFingerprint == rootFingerprint &&
			((existing.continuation != nil && existing.continuation.mediaPayload != nil) || len(existing.streams) > 0) {
			return nil
		}
		// Discard stale manifest-only preparation or staged bytes before
		// preparing against the final canonical boundary.
		m.mu.Lock()
		if current, exists := m.prepared[validated.RecordingID]; exists && !current.active {
			delete(m.prepared, validated.RecordingID)
			releasePreparedHandover(current)
		}
		m.mu.Unlock()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	probeCtx, cancel := context.WithTimeout(ctx, handoverProbeTimeout)
	defer cancel()
	if err := runtimehook.Pause(runtimehook.DuringTargetPrepare, validated.RecordingID); err != nil {
		return err
	}
	if validated.Media.Type != "hls" {
		if !sourceDrained {
			return ErrHandoverUnavailable
		}
		return m.prepareStreamHandover(probeCtx, validated, target, recording, rootFingerprint)
	}
	media, refreshCommit, continuation, err := m.probeHandoverContinuation(probeCtx, validated, recording, rootFingerprint, sourceDrained)
	if err != nil {
		if errors.Is(err, ErrHandoverSourceRefreshRequired) {
			return ErrHandoverSourceRefreshRequired
		}
		if errors.Is(err, ErrHandoverSourceBoundaryRequired) {
			return ErrHandoverSourceBoundaryRequired
		}
		return ErrHandoverUnavailable
	}
	latest, latestErr := m.store.LoadRecordingReadOnly(validated.RecordingID)
	if latestErr != nil || latest == nil {
		releaseHandoverContinuation(continuation)
		return ErrHandoverUnavailable
	}
	latestFingerprint, fingerprintErr := handoverRootFingerprint(latest)
	if fingerprintErr != nil || latestFingerprint != rootFingerprint {
		releaseHandoverContinuation(continuation)
		return ErrHandoverUnavailable
	}
	if err := ctx.Err(); err != nil {
		releaseHandoverContinuation(continuation)
		return ErrHandoverUnavailable
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		releaseHandoverContinuation(continuation)
		return errManagerClosed
	}
	if _, exists := m.entries[validated.RecordingID]; exists {
		releaseHandoverContinuation(continuation)
		return ErrHandoverConflict
	}
	if existing, exists := m.prepared[validated.RecordingID]; exists {
		if existing.active || existing.target != target {
			releaseHandoverContinuation(continuation)
			return ErrHandoverConflict
		}
		delete(m.prepared, validated.RecordingID)
		releasePreparedHandover(existing)
	}
	// The source's media context can change during a speculative preparation.
	// The prepared target records the exact source snapshot and canonical root
	// revision it proved; activation checks both again before adopting bytes.
	m.prepared[validated.RecordingID] = preparedHandover{
		snapshot: validated, target: target, media: cloneMediaSource(media),
		refreshStateCommit: refreshCommit, continuation: continuation,
		rootFingerprint: rootFingerprint,
	}
	return nil
}

// probeHandoverContinuation proves read-only continuation readiness against a
// fresh playlist and, after source drain, the next actual uncommitted payload. Adapter v1
// does not retain the original resolve input/workflow answers in a recording,
// so continuation uses the current ResourceRef/MediaSource refresh contract;
// it must not fabricate a resolve/continue request.
func (m *Manager) probeHandoverContinuation(ctx context.Context, snapshot HandoverSnapshot, recording *domain.Recording, rootFingerprint [32]byte, sourceDrained bool) (adapterproto.MediaSource, func() error, *handoverContinuationCandidate, error) {
	media := cloneMediaSource(snapshot.Media)
	var refreshCommit func() error
	refreshed := false
	if snapshot.AdapterChanged {
		// A new adapter may interpret the old opaque source differently. Do not
		// invoke it until the old worker has stopped and its snapshot is final.
		if !sourceDrained {
			return adapterproto.MediaSource{}, nil, nil, ErrHandoverSourceRefreshRequired
		}
		var err error
		media, refreshCommit, refreshed, err = m.prepareChangedAdapterMedia(ctx, snapshot)
		if err != nil {
			return adapterproto.MediaSource{}, nil, nil, ErrHandoverUnavailable
		}
		// A handover must never expose a newly sensitive source through an
		// archive that was previously classified as public.
		if recording == nil || recording.SourceURIClassification == "public" && media.SourceURIClassification() == "sensitive" {
			return adapterproto.MediaSource{}, nil, nil, ErrHandoverUnavailable
		}
	}
	if due, _ := proactiveRefreshDue(media, time.Now()); due {
		if !sourceDrained {
			return adapterproto.MediaSource{}, nil, nil, ErrHandoverSourceRefreshRequired
		}
		var err error
		media, refreshCommit, err = m.prepareHandoverRefresh(ctx, snapshot, media)
		if err != nil {
			return adapterproto.MediaSource{}, nil, nil, ErrHandoverUnavailable
		}
		refreshed = true
	}
	probeEntry := &entry{recording: recording, media: cloneMediaSource(media)}
	for {
		playlist, err := m.fetchHandoverPlaylist(ctx, snapshot.RecordingID, media)
		if err != nil {
			if !refreshed && m.shouldRefresh(media, err) {
				if !sourceDrained {
					return adapterproto.MediaSource{}, nil, nil, ErrHandoverSourceRefreshRequired
				}
				media, refreshCommit, err = m.prepareHandoverRefresh(ctx, snapshot, media)
				if err == nil {
					refreshed = true
					probeEntry.media = cloneMediaSource(media)
					continue
				}
			}
			return adapterproto.MediaSource{}, nil, nil, ErrHandoverUnavailable
		}
		var epoch uint64
		var source hls.MediaSegment
		var ok bool
		var candidateErr error
		if snapshot.AdapterChanged {
			epoch, source, ok, candidateErr = m.findChangedAdapterCandidate(ctx, recording, playlist)
		} else {
			epoch, source, ok, candidateErr = m.findHandoverCandidateForArchive(ctx, recording, playlist)
		}
		if candidateErr != nil {
			return adapterproto.MediaSource{}, nil, nil, ErrHandoverUnavailable
		}
		if !ok || source.URI == "" {
			if !playlist.EndList {
				if !sourceDrained {
					return adapterproto.MediaSource{}, nil, nil, ErrHandoverSourceBoundaryRequired
				}
				if err := waitHandoverManifestRetry(ctx, playlist); err != nil {
					return adapterproto.MediaSource{}, nil, nil, ErrHandoverUnavailable
				}
				continue
			}
			return adapterproto.MediaSource{}, nil, nil, ErrHandoverUnavailable
		}
		if err = m.validate(ctx, source.URI); err != nil {
			return adapterproto.MediaSource{}, nil, nil, ErrHandoverUnavailable
		}
		if snapshot.AdapterChanged && !m.verifyChangedAdapterBoundary(ctx, snapshot.RecordingID, recording, playlist, epoch, source, media) {
			return adapterproto.MediaSource{}, nil, nil, ErrHandoverUnavailable
		}
		if !sourceDrained {
			// A pre-cutoff readiness probe may inspect the manifest, but only the
			// source-drained phase may fetch an actual media/init body.
			return media, refreshCommit, nil, nil
		}
		candidate, fetchErr := m.stageHandoverCandidate(ctx, probeEntry, recording, source, epoch, media, rootFingerprint)
		if fetchErr != nil {
			releaseHandoverContinuation(candidate)
			if !refreshed && m.shouldRefresh(media, fetchErr) {
				if !sourceDrained {
					return adapterproto.MediaSource{}, nil, nil, ErrHandoverSourceRefreshRequired
				}
				media, refreshCommit, fetchErr = m.prepareHandoverRefresh(ctx, snapshot, media)
				if fetchErr == nil {
					refreshed = true
					probeEntry.media = cloneMediaSource(media)
					continue
				}
			}
			return adapterproto.MediaSource{}, nil, nil, ErrHandoverUnavailable
		}
		return media, refreshCommit, candidate, nil
	}
}

// findHandoverCandidateForArchive preserves the v1 in-memory lookup and uses
// V2's canonical coordinate index for sharded recordings.
// A V2 handover snapshot contains only the live tail; the source playlist may
// retain a much longer prefix. Treating media outside that tail as absent
// would stage an already committed object and make activation fail after the
// Host has transferred the owner token.
func (m *Manager) findHandoverCandidateForArchive(ctx context.Context, recording *domain.Recording, playlist hls.MediaPlaylist) (uint64, hls.MediaSegment, bool, error) {
	if !isShardedRecording(recording) {
		epoch, candidate, ok := findHandoverCandidate(recording, playlist)
		return epoch, candidate, ok, nil
	}
	epoch, epochErr := handoverSourceEpoch(recording, playlist)
	if epochErr != nil {
		return 0, hls.MediaSegment{}, false, epochErr
	}
	track := recording.Tracks["main"]
	if track == nil {
		return 0, hls.MediaSegment{}, false, storage.ErrShardedArchiveInvalid
	}
	for _, source := range playlist.Segments {
		if source.Gap || gapCoversCoordinate(recording, "main", epoch, source.DiscontinuitySequence, source.Sequence) {
			continue
		}
		// LastObservedSequence is an observation high-water, not proof that a
		// media coordinate was committed. The playlist is already bounded, so
		// resolve each advertised coordinate through the canonical V2 index.
		coordinate := archiveindex.Coordinate{
			SessionID: recording.SourceSessionID, TrackID: track.ID,
			SourceEpoch: epoch, DiscontinuitySequence: source.DiscontinuitySequence,
			Sequence: source.Sequence, Kind: archiveindex.ObjectMedia,
		}
		_, lookupErr := m.store.LookupShardedMediaByCoordinate(ctx, recording.ID, coordinate)
		if lookupErr == nil {
			continue
		}
		if errors.Is(lookupErr, storage.ErrNotFound) {
			return epoch, cloneHandoverMediaSegment(source), true, nil
		}
		return 0, hls.MediaSegment{}, false, lookupErr
	}
	return 0, hls.MediaSegment{}, false, nil
}

func waitHandoverManifestRetry(ctx context.Context, playlist hls.MediaPlaylist) error {
	interval := time.Second
	if playlist.TargetDuration > 0 {
		interval = time.Duration(playlist.TargetDuration) * time.Second / 2
	}
	if interval < 250*time.Millisecond {
		interval = 250 * time.Millisecond
	}
	if interval > 2*time.Second {
		interval = 2 * time.Second
	}
	timer := time.NewTimer(interval)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (m *Manager) prepareHandoverRefresh(ctx context.Context, snapshot HandoverSnapshot, current adapterproto.MediaSource) (adapterproto.MediaSource, func() error, error) {
	preparer, ok := m.resolver.(RefreshPreparer)
	if !ok {
		return adapterproto.MediaSource{}, nil, ErrHandoverUnavailable
	}
	candidate, commit, err := preparer.PrepareRefresh(ctx, snapshot.AdapterID, cloneResourceRef(snapshot.Resource), cloneMediaSource(current))
	if err != nil || adapterproto.ValidateMediaSource(candidate, []string{"hls"}) != nil || m.validate(ctx, candidate.ManifestURL) != nil {
		return adapterproto.MediaSource{}, nil, ErrHandoverUnavailable
	}
	return cloneMediaSource(candidate), commit, nil
}

func (m *Manager) fetchHandoverPlaylist(ctx context.Context, recordingID string, media adapterproto.MediaSource) (hls.MediaPlaylist, error) {
	manifestURL := media.ManifestURL
	if err := m.validate(ctx, manifestURL); err != nil {
		return hls.MediaPlaylist{}, newFetchError("manifest", 0, false, false)
	}
	payload, requestedManifestURL, err := m.fetchManifestForMedia(ctx, recordingID, media, media.ManifestURL, manifestURL, adapterproto.RequestScopeManifest)
	if err != nil {
		if payload != nil {
			payload.Release()
		}
		return hls.MediaPlaylist{}, err
	}
	if payload == nil {
		return hls.MediaPlaylist{}, ErrHandoverUnavailable
	}
	selectedURL := requestedManifestURL
	if hls.IsMasterPlaylist(payload.Bytes()) {
		master, parseErr := hlsParseMaster(payload.Bytes(), requestedManifestURL)
		payload.Release()
		if parseErr != nil {
			return hls.MediaPlaylist{}, ErrHandoverUnavailable
		}
		variant, selectErr := selectVariant(master)
		if selectErr != nil {
			return hls.MediaPlaylist{}, ErrHandoverUnavailable
		}
		payload, selectedURL, err = m.fetchManifestForMedia(ctx, recordingID, media, requestedManifestURL, variant.URI, adapterproto.RequestScopeVariant)
		if err != nil {
			if payload != nil {
				payload.Release()
			}
			return hls.MediaPlaylist{}, err
		}
		if payload == nil {
			return hls.MediaPlaylist{}, ErrHandoverUnavailable
		}
	}
	playlist, parseErr := hlsParseMedia(payload.Bytes(), selectedURL)
	payload.Release()
	if parseErr != nil {
		return hls.MediaPlaylist{}, ErrHandoverUnavailable
	}
	return playlist, nil
}

func (m *Manager) stageHandoverCandidate(ctx context.Context, e *entry, recording *domain.Recording, source hls.MediaSegment, epoch uint64, media adapterproto.MediaSource, fingerprint [32]byte) (*handoverContinuationCandidate, error) {
	ordinal, err := nextArchiveOrdinal(e)
	if err != nil || ordinal == 0 || ordinal == ^uint64(0) {
		return nil, ErrHandoverUnavailable
	}
	candidate := &handoverContinuationCandidate{source: cloneHandoverMediaSegment(source), epoch: epoch, ordinal: ordinal, rootFingerprint: fingerprint}
	if source.Init != nil {
		candidate.initID = initSegmentID(*source.Init, epoch, source.DiscontinuitySequence)
		if !initExists(recording, candidate.initID) {
			if err := m.validate(ctx, source.Init.URI); err != nil {
				return candidate, ErrHandoverUnavailable
			}
			candidate.initPayload, err = m.downloadObjectBufferedOnceAtGeneration(ctx, source.Init.URI, source.Init.ByteRange, recording.ID, media, e, 0)
			if err != nil {
				return candidate, err
			}
			if candidate.initPayload == nil || candidate.initPayload.Result().Size <= 0 {
				return candidate, ErrHandoverUnavailable
			}
		}
	}
	segment, payload, err := m.acquireMediaBuffered(ctx, e, source, epoch, ordinal, candidate.initID, media, 0)
	if err != nil {
		return candidate, err
	}
	if payload == nil {
		return candidate, ErrHandoverUnavailable
	}
	payloadResult := payload.Result()
	if payloadResult.Size <= 0 || segment.Sequence != source.Sequence || segment.SourceEpoch != epoch || segment.ArchiveOrdinal != ordinal || segment.PayloadSize != payloadResult.Size || segment.SHA256 == "" || segment.SHA256 != payloadResult.SHA256 {
		if payload != nil {
			payload.Release()
		}
		return candidate, ErrHandoverUnavailable
	}
	candidate.mediaPayload = payload
	return candidate, nil
}

func cloneHandoverMediaSegment(source hls.MediaSegment) hls.MediaSegment {
	if source.ByteRange != nil {
		copyRange := *source.ByteRange
		source.ByteRange = &copyRange
	}
	if source.Init != nil {
		copyInit := *source.Init
		if copyInit.ByteRange != nil {
			copyRange := *copyInit.ByteRange
			copyInit.ByteRange = &copyRange
		}
		source.Init = &copyInit
	}
	if source.ProgramTime != nil {
		copyTime := *source.ProgramTime
		source.ProgramTime = &copyTime
	}
	return source
}

func handoverRootFingerprint(recording *domain.Recording) ([32]byte, error) {
	if recording == nil {
		return [32]byte{}, ErrHandoverUnavailable
	}
	if isShardedRecording(recording) {
		recording = shardedHeaderCopy(recording)
		if recording == nil {
			return [32]byte{}, ErrHandoverUnavailable
		}
	}
	encoded, err := json.Marshal(recording)
	if err != nil {
		return [32]byte{}, err
	}
	return sha256.Sum256(encoded), nil
}

func releaseHandoverContinuation(candidate *handoverContinuationCandidate) {
	if candidate == nil {
		return
	}
	if candidate.initPayload != nil {
		candidate.initPayload.Release()
		candidate.initPayload = nil
	}
	if candidate.mediaPayload != nil {
		candidate.mediaPayload.Release()
		candidate.mediaPayload = nil
	}
}

func releasePreparedHandover(prepared preparedHandover) {
	releaseHandoverContinuation(prepared.continuation)
	for _, receiver := range prepared.streams {
		_ = receiver.Close()
	}
}

// findHandoverCandidate mirrors observePlaylistAtGeneration's source-epoch
// detection and discoverAtGeneration's first-uncommitted selection without
// mutating the archive. A live-tail cursor is not enough: preflight must prove
// that an actual media object can be fetched before ownership moves.
func findHandoverCandidate(recording *domain.Recording, playlist hls.MediaPlaylist) (uint64, hls.MediaSegment, bool) {
	epoch, err := handoverSourceEpoch(recording, playlist)
	if err != nil {
		return 0, hls.MediaSegment{}, false
	}
	track := recording.Tracks["main"]
	for _, incoming := range playlist.Segments {
		if incoming.Gap || gapCoversCoordinate(recording, "main", epoch, incoming.DiscontinuitySequence, incoming.Sequence) {
			continue
		}
		captured := false
		for i := range track.Segments {
			segment := &track.Segments[i]
			if segment.SourceEpoch == epoch && segment.DiscontinuitySequence == incoming.DiscontinuitySequence && segment.Sequence == incoming.Sequence {
				captured = true
				break
			}
		}
		if !captured {
			return epoch, cloneHandoverMediaSegment(incoming), true
		}
	}
	return 0, hls.MediaSegment{}, false
}

func handoverSourceEpoch(recording *domain.Recording, playlist hls.MediaPlaylist) (uint64, error) {
	if recording == nil {
		return 0, ErrHandoverUnavailable
	}
	track := recording.Tracks["main"]
	if track == nil {
		return 0, storage.ErrShardedArchiveInvalid
	}
	if len(playlist.Segments) == 0 {
		// An empty live window has no coordinate from which to infer a source
		// reset. Keep the current epoch so the caller can request a post-drain
		// fresh manifest instead of treating this as an invalid archive.
		return track.SourceEpoch, nil
	}
	maxSequence := playlist.Segments[0].Sequence
	for _, segment := range playlist.Segments[1:] {
		if segment.Sequence > maxSequence {
			maxSequence = segment.Sequence
		}
	}
	newEpoch := track.HasLastObservedSequence && maxSequence < track.LastObservedSequence
	if !newEpoch {
		for _, incoming := range playlist.Segments {
			for i := range track.Segments {
				captured := &track.Segments[i]
				if captured.SourceEpoch != track.SourceEpoch || captured.Sequence != incoming.Sequence {
					continue
				}
				if handoverSourceIdentityChanged(captured, incoming) {
					newEpoch = true
				}
				break
			}
			if newEpoch {
				break
			}
		}
	}
	epoch := track.SourceEpoch
	if newEpoch {
		if epoch == ^uint64(0) {
			return 0, errors.New("source epoch overflow")
		}
		epoch++
	}
	return epoch, nil
}

// hasHandoverContinuationCandidate is retained for focused identity tests; a
// cursor whose entire playlist tail is already committed is no longer a
// readiness proof.
func hasHandoverContinuationCandidate(recording *domain.Recording, playlist hls.MediaPlaylist) bool {
	_, _, ok := findHandoverCandidate(recording, playlist)
	return ok
}

func handoverSourceIdentityChanged(captured *domain.Segment, incoming hls.MediaSegment) bool {
	if captured.DiscontinuitySequence != incoming.DiscontinuitySequence {
		return true
	}
	if captured.SourceURI != "" && incoming.URI != "" && sourceURIIdentity(captured.SourceURI) != sourceURIIdentity(incoming.URI) {
		return true
	}
	return captured.ProgramDateTime != nil && incoming.ProgramTime != nil && !captured.ProgramDateTime.Equal(*incoming.ProgramTime)
}

// ActivatePreparedHandover adopts an existing archive only after the Host has
// durably transferred its owner token to this target Engine.
func (m *Manager) ActivatePreparedHandover(owner OwnershipToken) (result error) {
	stage := "validate_owner"
	causeType := ""
	defer func() {
		if result == nil {
			return
		}
		if causeType == "" {
			causeType = fmt.Sprintf("%T", result)
		}
		// Keep the production handover diagnostic useful without logging an
		// arbitrary error message, which may contain provider paths or source
		// material. The stage and Go error type are bounded and safe.
		log.Printf("recording handover target activation failed: recording_id=%s stage=%s cause_class=%s", owner.RecordingID, stage, causeType)
	}()
	if !validOwnershipToken(owner) {
		return ErrInvalidOwnershipToken
	}
	stage = "begin_start"
	if err := m.beginStart(&owner); err != nil {
		causeType = fmt.Sprintf("%T", err)
		return err
	}
	defer m.starts.Done()
	m.handoverMu.Lock()
	defer m.handoverMu.Unlock()
	m.mu.Lock()
	prepared, ok := m.prepared[owner.RecordingID]
	if !ok || prepared.active || prepared.target.EngineGeneration != owner.EngineGeneration || prepared.target.WorkerInstance != owner.WorkerInstance {
		stage = "prepared_candidate"
		m.mu.Unlock()
		return ErrHandoverTargetInvalid
	}
	if _, exists := m.entries[owner.RecordingID]; exists {
		stage = "existing_entry"
		m.mu.Unlock()
		return ErrHandoverConflict
	}
	prepared.active = true
	m.prepared[owner.RecordingID] = prepared
	m.mu.Unlock()

	var recording *domain.Recording
	var metadataLatest *domain.MetadataRevision
	err := m.withOwnershipCommit(&owner, func() error {
		stage = "read_recording"
		var loadErr error
		recording, loadErr = m.store.LoadRecordingReadOnly(owner.RecordingID)
		if loadErr != nil || recording == nil || recording.ID != owner.RecordingID || recording.State != domain.StateRecording {
			if loadErr != nil {
				causeType = fmt.Sprintf("%T", loadErr)
			} else {
				causeType = "recording_precondition"
			}
			return ErrHandoverUnavailable
		}
		stage = "root_fingerprint"
		fingerprint, fingerprintErr := handoverRootFingerprint(recording)
		if fingerprintErr != nil || fingerprint != prepared.rootFingerprint || (prepared.continuation == nil && len(prepared.streams) == 0) {
			if fingerprintErr != nil {
				causeType = fmt.Sprintf("%T", fingerprintErr)
			} else {
				causeType = "fingerprint_or_continuation_mismatch"
			}
			return ErrHandoverUnavailable
		}
		if isShardedRecording(recording) {
			stage = "read_live_tail"
			if err := m.loadShardedRuntimeTail(recording); err != nil {
				causeType = fmt.Sprintf("%T", err)
				return ErrHandoverUnavailable
			}
			stage = "read_latest_metadata"
			var metadataErr error
			metadataLatest, metadataErr = m.latestShardedMetadata(recording.ID)
			if metadataErr != nil {
				causeType = fmt.Sprintf("%T", metadataErr)
				return ErrHandoverUnavailable
			}
		}
		if len(prepared.streams) > 0 {
			stage = "stream_boundary"
			return m.verifyStreamBoundary(context.Background(), recording, prepared.snapshot)
		}
		entrySnapshot := &entry{recording: recording}
		stage = "next_archive_ordinal"
		nextOrdinal, ordinalErr := nextArchiveOrdinal(entrySnapshot)
		if ordinalErr != nil || nextOrdinal != prepared.continuation.ordinal {
			if ordinalErr != nil {
				causeType = fmt.Sprintf("%T", ordinalErr)
			} else {
				causeType = "archive_ordinal_mismatch"
			}
			return ErrHandoverUnavailable
		}
		track := recording.Tracks["main"]
		if track == nil {
			stage = "main_track"
			causeType = "missing_track"
			return ErrHandoverUnavailable
		}
		if isShardedRecording(recording) {
			stage = "continuation_coordinate_lookup"
			coordinate := archiveindex.Coordinate{
				SessionID: recording.SourceSessionID, TrackID: track.ID,
				SourceEpoch:           prepared.continuation.epoch,
				DiscontinuitySequence: prepared.continuation.source.DiscontinuitySequence,
				Sequence:              prepared.continuation.source.Sequence, Kind: archiveindex.ObjectMedia,
			}
			if _, lookupErr := m.store.LookupShardedMediaByCoordinate(context.Background(), recording.ID, coordinate); lookupErr == nil || !errors.Is(lookupErr, storage.ErrNotFound) {
				if lookupErr != nil {
					causeType = fmt.Sprintf("%T", lookupErr)
				} else {
					causeType = "continuation_coordinate_already_present"
				}
				return ErrHandoverUnavailable
			}
		} else {
			for _, segment := range track.Segments {
				if segment.SourceEpoch == prepared.continuation.epoch && segment.Sequence == prepared.continuation.source.Sequence {
					stage = "continuation_coordinate_lookup"
					causeType = "continuation_coordinate_already_present"
					return ErrHandoverUnavailable
				}
			}
		}
		if prepared.refreshStateCommit != nil {
			stage = "refresh_state_commit"
			if err := prepared.refreshStateCommit(); err != nil {
				causeType = fmt.Sprintf("%T", err)
				return ErrHandoverUnavailable
			}
		}
		stage = "live_presentation_migration"
		migrated, migrationErr := migrateLivePresentation(recording)
		if migrationErr != nil {
			causeType = fmt.Sprintf("%T", migrationErr)
			return ErrHandoverUnavailable
		}
		if migrated {
			stage = "publish_recording_header"
			if saveErr := m.saveRecordingHeader(recording); saveErr != nil {
				causeType = fmt.Sprintf("%T", saveErr)
				return ErrHandoverUnavailable
			}
			stage = "refresh_root_fingerprint"
			fingerprint, fingerprintErr = handoverRootFingerprint(recording)
			if fingerprintErr != nil {
				causeType = fmt.Sprintf("%T", fingerprintErr)
				return ErrHandoverUnavailable
			}
			prepared.rootFingerprint = fingerprint
			prepared.continuation.rootFingerprint = fingerprint
			m.mu.Lock()
			m.prepared[owner.RecordingID] = prepared
			m.mu.Unlock()
		}
		return nil
	})
	if err != nil {
		if causeType == "" {
			stage = "owner_fence"
			causeType = fmt.Sprintf("%T", err)
		}
		m.discardPreparedHandoverLocked(owner.RecordingID)
		return err
	}
	ownerCopy := owner
	workerCtx, cancel := context.WithCancel(context.Background())
	e := &entry{
		recording: recording, cancel: cancel, done: make(chan struct{}), livePlayback: buildLivePlaybackProjection(recording), metadataLatest: metadataLatest,
		media: cloneMediaSource(prepared.media), refreshGate: make(chan struct{}, 1),
		adapterID: prepared.snapshot.AdapterID, resource: cloneResourceRef(prepared.snapshot.Resource), ownership: &ownerCopy,
		handoverGate: make(chan struct{}, 1), handoverWake: make(chan struct{}, 1),
		recoveryGate:      newArchiveRecoveryGate(),
		handoverCandidate: prepared.continuation, handoverFirstCommitPending: prepared.continuation != nil,
		streamReceivers: prepared.streams, streamCursors: prepared.snapshot.Streams,
		stopRequested: make(chan struct{}),
	}
	if len(prepared.streams) > 0 {
		e.manifestCancel = cancel
	}
	e.handoverGate <- struct{}{}
	m.mu.Lock()
	if m.closed || m.entries[owner.RecordingID] != nil {
		stage = "publish_active_entry"
		m.mu.Unlock()
		cancel()
		m.discardPreparedHandoverLocked(owner.RecordingID)
		return ErrHandoverConflict
	}
	stage = "activate_worker"
	m.entries[owner.RecordingID] = e
	m.managementEntryIDsValid = false
	delete(m.prepared, owner.RecordingID)
	m.mu.Unlock()
	go m.run(workerCtx, e, cloneMediaSource(prepared.media))
	return nil
}

// discardPreparedHandoverLocked is called with handoverMu held. It removes and
// releases a failed candidate so bounded ingest reservations cannot outlive
// the prepare/activation attempt.
func (m *Manager) discardPreparedHandoverLocked(recordingID string) {
	m.mu.Lock()
	prepared, exists := m.prepared[recordingID]
	delete(m.prepared, recordingID)
	m.mu.Unlock()
	if exists {
		releasePreparedHandover(prepared)
	}
}

// DiscardPreparedHandover drops only in-memory candidate state.
func (m *Manager) DiscardPreparedHandover(recordingID string) error {
	m.handoverMu.Lock()
	defer m.handoverMu.Unlock()
	m.mu.Lock()
	defer m.mu.Unlock()
	prepared, exists := m.prepared[recordingID]
	if !exists {
		return nil
	}
	if prepared.active {
		return ErrHandoverConflict
	}
	delete(m.prepared, recordingID)
	releasePreparedHandover(prepared)
	return nil
}

func makeHandoverSnapshot(id string, owner OwnershipToken, adapterID string, media adapterproto.MediaSource, resource *adapterproto.ResourceRef) (HandoverSnapshot, error) {
	return validateHandoverSnapshot(HandoverSnapshot{
		RecordingID: id, Owner: owner, AdapterID: adapterID,
		Media: cloneMediaSource(media), Resource: cloneResourceRef(resource),
	})
}

func validateHandoverSnapshot(snapshot HandoverSnapshot) (HandoverSnapshot, error) {
	if !validOwnershipToken(snapshot.Owner) || snapshot.Owner.RecordingID != snapshot.RecordingID ||
		strings.TrimSpace(snapshot.AdapterID) == "" || strings.ContainsAny(snapshot.AdapterID, "/\\") ||
		adapterproto.ValidateResourceRef(snapshot.Resource) != nil || adapterproto.ValidateMediaSource(snapshot.Media, []string{"hls", "stream", "packet_stream", "mpegts"}) != nil ||
		(len(snapshot.Streams) != 0 && (snapshot.Media.Type == "hls" || len(snapshot.Streams) != 1+len(snapshot.Media.AdditionalStreams))) {
		return HandoverSnapshot{}, ErrHandoverTargetInvalid
	}
	snapshot = cloneHandoverSnapshot(snapshot)
	encoded, err := json.Marshal(snapshot)
	if err != nil || len(encoded) > maxHandoverSnapshotBytes {
		return HandoverSnapshot{}, ErrHandoverTargetInvalid
	}
	return snapshot, nil
}

func cloneHandoverSnapshot(snapshot HandoverSnapshot) HandoverSnapshot {
	snapshot.Streams = maps.Clone(snapshot.Streams)
	snapshot.Media = cloneMediaSource(snapshot.Media)
	snapshot.Resource = cloneResourceRef(snapshot.Resource)
	return snapshot
}

func sameHandoverSnapshot(a, b HandoverSnapshot) bool {
	return maps.Equal(a.Streams, b.Streams) && a.StreamCommitBy == b.StreamCommitBy && a.SourceRoot == b.SourceRoot && a.AdapterChanged == b.AdapterChanged && a.RecordingID == b.RecordingID && a.Owner == b.Owner && a.AdapterID == b.AdapterID &&
		reflect.DeepEqual(a.Media, b.Media) && reflect.DeepEqual(a.Resource, b.Resource)
}

func validTargetIdentity(target HandoverTargetIdentity) bool {
	return validRuntimeIdentity(target.EngineGeneration) && validRuntimeIdentity(target.WorkerInstance)
}

func validRuntimeIdentity(value string) bool {
	if len(value) != 32 && len(value) != 64 {
		return false
	}
	decoded, err := hex.DecodeString(value)
	return err == nil && hex.EncodeToString(decoded) == value
}

func acquireHandoverGate(ctx context.Context, e *entry) error {
	if e == nil || e.handoverGate == nil {
		return ErrHandoverUnavailable
	}
	select {
	case <-e.handoverGate:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func releaseHandoverGate(e *entry) {
	e.handoverGate <- struct{}{}
}

func newArchiveRecoveryGate() chan struct{} {
	gate := make(chan struct{}, 1)
	gate <- struct{}{}
	return gate
}

func ensureArchiveRecoveryGate(e *entry) chan struct{} {
	if e == nil {
		return nil
	}
	e.mu.Lock()
	if e.recoveryGate == nil {
		e.recoveryGate = newArchiveRecoveryGate()
	}
	gate := e.recoveryGate
	e.mu.Unlock()
	return gate
}

func acquireArchiveRecoveryGate(ctx context.Context, e *entry) error {
	if ctx == nil {
		return context.Canceled
	}
	gate := ensureArchiveRecoveryGate(e)
	if gate == nil {
		return ErrHandoverUnavailable
	}
	select {
	case <-gate:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func releaseArchiveRecoveryGate(e *entry) {
	if gate := ensureArchiveRecoveryGate(e); gate != nil {
		gate <- struct{}{}
	}
}

func (m *Manager) releaseHandoverRecoveryGate(e *entry, op *handoverOperation) {
	e.mu.Lock()
	held := op != nil && op.recoveryGateHeld
	if held {
		op.recoveryGateHeld = false
	}
	e.mu.Unlock()
	if held {
		releaseArchiveRecoveryGate(e)
		m.signalAutomaticArchiveRecovery(recordingID(e))
	}
}

func signalHandover(e *entry) {
	if e == nil || e.handoverWake == nil {
		return
	}
	select {
	case e.handoverWake <- struct{}{}:
	default:
	}
}

func sameOwner(current *OwnershipToken, expected OwnershipToken) bool {
	return current != nil && *current == expected
}

func cloneMediaSource(media adapterproto.MediaSource) adapterproto.MediaSource {
	data, err := json.Marshal(media)
	if err != nil {
		return media
	}
	var copy adapterproto.MediaSource
	if err = json.Unmarshal(data, &copy); err != nil {
		return media
	}
	return copy
}

func cloneResourceRef(resource *adapterproto.ResourceRef) *adapterproto.ResourceRef {
	if resource == nil {
		return nil
	}
	return &adapterproto.ResourceRef{Type: resource.Type, ID: resource.ID, Parent: cloneResourceRef(resource.Parent)}
}

func archiveResource(resource *adapterproto.ResourceRef) *domain.ResourceReference {
	if resource == nil {
		return nil
	}
	return &domain.ResourceReference{Type: resource.Type, ID: resource.ID, Parent: archiveResource(resource.Parent)}
}

func archiveProvenance(provenance *adapterproto.AdapterProvenance) *domain.AdapterProvenance {
	if provenance == nil {
		return nil
	}
	return &domain.AdapterProvenance{ID: provenance.ID, Version: provenance.Version, ProtocolVersion: provenance.ProtocolVersion, Fingerprint: provenance.Fingerprint}
}

type unavailableResolver struct{}

func (unavailableResolver) Resolve(context.Context, string, json.RawMessage, *adapterproto.ResourceRef) (adapterproto.MediaSource, error) {
	return adapterproto.MediaSource{}, fmt.Errorf("no adapter resolver is configured")
}

func (m *Manager) Start(ctx context.Context, adapterID string, input json.RawMessage, resource *adapterproto.ResourceRef, title string) (*domain.Recording, error) {
	if err := m.beginStart(nil); err != nil {
		return nil, err
	}
	defer m.starts.Done()
	if strings.TrimSpace(adapterID) == "" || strings.ContainsAny(adapterID, "/\\") {
		return nil, fmt.Errorf("adapter id is invalid")
	}
	if err := adapterproto.ValidateObject(input); err != nil {
		return nil, err
	}
	if err := adapterproto.ValidateResourceRef(resource); err != nil {
		return nil, fmt.Errorf("invalid resource reference")
	}
	media, err := m.resolver.Resolve(ctx, adapterID, input, resource)
	if err != nil {
		return nil, fmt.Errorf("adapter resolution failed")
	}
	id, err := newID()
	if err != nil {
		return nil, err
	}
	return m.startResolved(ctx, id, adapterID, media, resource, title, nil, nil)
}

// StartResolved creates a recording from a media source already resolved by
// an adapter workflow. The shared acquisition path is identical to Start.
func (m *Manager) StartResolved(ctx context.Context, adapterID string, media adapterproto.MediaSource, resource *adapterproto.ResourceRef, title string, provenance *adapterproto.AdapterProvenance) (*domain.Recording, error) {
	if err := m.beginStart(nil); err != nil {
		return nil, err
	}
	defer m.starts.Done()
	id, err := newID()
	if err != nil {
		return nil, err
	}
	return m.startResolved(ctx, id, adapterID, media, resource, title, provenance, nil)
}

// StartResolvedOwned creates an already-resolved Recording under a Host-issued
// ownership token. The token's RecordingID selects the archive identity.
func (m *Manager) StartResolvedOwned(ctx context.Context, owner OwnershipToken, adapterID string, media adapterproto.MediaSource, resource *adapterproto.ResourceRef, title string, provenance *adapterproto.AdapterProvenance) (*domain.Recording, error) {
	return m.StartResolvedWithIDOwned(ctx, owner, owner.RecordingID, adapterID, media, resource, title, provenance)
}

// StartResolvedWithID creates a resolved recording with a caller-allocated,
// validated recording ID. This allows a management projection to persist an
// exact cross-reference before canonical creation without adding management
// data to the archive. The acquisition path is otherwise identical to
// StartResolved.
func (m *Manager) StartResolvedWithID(ctx context.Context, id, adapterID string, media adapterproto.MediaSource, resource *adapterproto.ResourceRef, title string, provenance *adapterproto.AdapterProvenance) (*domain.Recording, error) {
	if !validRecordingID(id) {
		return nil, fmt.Errorf("recording id is invalid")
	}
	if err := m.beginStart(nil); err != nil {
		return nil, err
	}
	defer m.starts.Done()
	return m.startResolved(ctx, id, adapterID, media, resource, title, provenance, nil)
}

// StartResolvedWithIDOwned creates a resolved Recording with a caller-chosen
// ID, provided that it matches the Host-issued owner token.
func (m *Manager) StartResolvedWithIDOwned(ctx context.Context, owner OwnershipToken, id, adapterID string, media adapterproto.MediaSource, resource *adapterproto.ResourceRef, title string, provenance *adapterproto.AdapterProvenance) (*domain.Recording, error) {
	if !validOwnershipToken(owner) || owner.RecordingID != id || !validRecordingID(id) {
		return nil, ErrInvalidOwnershipToken
	}
	if err := m.beginStart(&owner); err != nil {
		return nil, err
	}
	defer m.starts.Done()
	return m.startResolved(ctx, id, adapterID, media, resource, title, provenance, &owner)
}

func (m *Manager) beginStart(owner *OwnershipToken) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return errManagerClosed
	}
	if m.canonicalFence != nil {
		if owner == nil {
			return ErrOwnershipRequired
		}
		if !validOwnershipToken(*owner) {
			return ErrInvalidOwnershipToken
		}
	} else if owner != nil {
		return ErrCanonicalFenceRequired
	}
	m.startAttempted = true
	m.starts.Add(1)
	return nil
}

func (m *Manager) startResolved(ctx context.Context, id, adapterID string, media adapterproto.MediaSource, resource *adapterproto.ResourceRef, title string, provenance *adapterproto.AdapterProvenance, owner *OwnershipToken) (*domain.Recording, error) {
	m.startCreationMu.Lock()
	defer m.startCreationMu.Unlock()
	if owner != nil && (!validOwnershipToken(*owner) || owner.RecordingID != id) {
		return nil, ErrInvalidOwnershipToken
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(adapterID) == "" || strings.ContainsAny(adapterID, "/\\") {
		return nil, fmt.Errorf("adapter id is invalid")
	}
	if err := adapterproto.ValidateResourceRef(resource); err != nil {
		return nil, fmt.Errorf("invalid resource reference")
	}
	kind, err := sourceUnitKind(media)
	if err != nil {
		return nil, err
	}
	if media.StreamRef != "" {
		opener, ok := m.resolver.(mediaStreamOpener)
		if !ok {
			return nil, errors.New("adapter streaming unavailable")
		}
		actual, err := opener.Provenance(adapterID)
		if err != nil || actual.ID != adapterID || actual.Fingerprint == "" || (provenance != nil && *provenance != actual) {
			return nil, errors.New("adapter stream identity mismatch")
		}
		provenance = &actual
	} else {
		if err = m.validate(ctx, media.ManifestURL); err != nil {
			return nil, fmt.Errorf("invalid resolved media URL")
		}
		for _, track := range media.AdditionalStreams {
			if err := m.validate(ctx, track.URL); err != nil {
				return nil, fmt.Errorf("invalid resolved track URL")
			}
		}
	}
	var contextDoc acquisitionContextSidecar
	if kind == domain.UnitSegment {
		acquisitionContext, err := mediaContext(media)
		if err != nil {
			return nil, err
		}
		contextDoc, err = acquisitionContextDocument(acquisitionContext)
		if err != nil {
			return nil, errors.New("recording acquisition context could not be initialized")
		}
	}
	sessionIdentity, err := archiveindex.NewSessionIdentity(id, adapterID, archiveResource(resource), media.SessionRef)
	if err != nil {
		return nil, errors.New("recording source identity is invalid")
	}
	archiveID, err := domain.NewArchiveID()
	if err != nil {
		return nil, errors.New("recording archive identity could not be generated")
	}
	now := time.Now().UTC()
	classification := media.SourceURIClassification()
	recording := &domain.Recording{FormatVersion: storage.ShardedArchiveFormatVersion, ShardedArchive: &domain.ShardedArchiveSummary{}, ID: id, ArchiveID: archiveID, SourceSessionID: sessionIdentity.ID, Title: title, AdapterID: adapterID, Adapter: archiveProvenance(provenance), Resource: archiveResource(resource), SourceURIClassification: classification, State: domain.StateRecording, CreatedAt: now, StartedAt: now, ArchiveRevision: 1, Tracks: map[string]*domain.Track{
		"main": {ID: "main", SourcePlaylistURL: media.ManifestURL, NextArchiveOrdinal: 1, LivePresentation: &domain.LivePresentationState{NextOrdinal: 1}, Segments: []domain.Segment{}, InitSegments: []domain.Segment{}},
	}}
	if kind != domain.UnitSegment {
		// A live byte source cannot be reopened at an unverified position.
		// Its transport URL and credentials are never a durable locator.
		recording.UnitKind = kind
		recording.Tracks["main"].SourcePlaylistURL = ""
		for _, track := range media.AdditionalStreams {
			recording.Tracks[track.TrackID] = &domain.Track{ID: track.TrackID, NextArchiveOrdinal: 1}
		}
		if !kind.HLSPlayable() {
			recording.Tracks["main"].LivePresentation = nil
		}
	}
	if err = m.withOwnershipCommit(owner, func() error {
		if _, loadErr := m.store.LoadRecordingReadOnly(id); loadErr == nil {
			return errors.New("recording already exists")
		} else if !errors.Is(loadErr, storage.ErrNotFound) {
			return errors.New("recording storage is unavailable")
		}
		if kind != domain.UnitSegment {
			return m.store.CreateShardedRecording(recording)
		}
		return m.store.CreateShardedRecordingWithSidecar(recording, acquisitionContextPath, contextDoc)
	}); err != nil {
		return nil, errors.New("recording storage could not be initialized")
	}
	// Capture the creation response before publishing the entry or starting its
	// worker. The worker may append timed-event metadata immediately; cloning
	// this shared Recording afterward would race with canonical metadata updates.
	created := clone(recording)
	workerCtx, cancel := context.WithCancel(context.Background())
	var ownershipCopy *OwnershipToken
	if owner != nil {
		copy := *owner
		ownershipCopy = &copy
	}
	e := &entry{recording: recording, cancel: cancel, done: make(chan struct{}), stopRequested: make(chan struct{}), media: cloneMediaSource(media), livePlayback: newLivePlaybackProjection(), refreshGate: make(chan struct{}, 1), adapterID: adapterID, resource: cloneResourceRef(resource), ownership: ownershipCopy, recoveryGate: newArchiveRecoveryGate()}
	if kind != domain.UnitSegment {
		// Install the read cancellation hook before Stop can observe this entry.
		e.manifestCancel = cancel
	}
	if ownershipCopy != nil {
		e.handoverGate = make(chan struct{}, 1)
		e.handoverGate <- struct{}{}
		e.handoverWake = make(chan struct{}, 1)
	}
	m.mu.Lock()
	m.entries[id] = e
	m.managementEntryIDsValid = false
	m.mu.Unlock()
	go m.run(workerCtx, e, cloneMediaSource(media))
	return created, nil
}

func validOwnershipToken(owner OwnershipToken) bool {
	return validRecordingID(owner.RecordingID) && strings.TrimSpace(owner.EngineGeneration) != "" &&
		strings.TrimSpace(owner.WorkerInstance) != "" && owner.Epoch > 0
}

func (m *Manager) withOwnershipCommit(owner *OwnershipToken, commit func() error) error {
	m.mu.RLock()
	fence := m.canonicalFence
	m.mu.RUnlock()
	if owner == nil {
		if fence != nil {
			return ErrOwnershipRequired
		}
		return commit()
	}
	if !validOwnershipToken(*owner) {
		return ErrInvalidOwnershipToken
	}
	if fence == nil {
		return ErrCanonicalFenceRequired
	}
	err := fence.WithCommit(*owner, commit)
	if errors.Is(err, recordingowner.ErrNotFound) || errors.Is(err, recordingowner.ErrStaleOwner) {
		// Observe rejects from every caller of the shared fence, including
		// multi-object archive commits that do not use withCanonicalCommit.
		_ = runtimehook.Observe(runtimehook.StaleOwnerCommitRejected, owner.RecordingID)
	}
	return err
}

func (m *Manager) withCanonicalCommit(e *entry, commit func() error) error {
	if e == nil {
		return ErrInvalidOwnershipToken
	}
	// Snapshot the token while holding e.mu. ResumeHandover may replace it as
	// part of a locally authorized ownership transition. No caller of this
	// helper holds e.mu: callers serialize durable mutations with persistMu and
	// acquire e.mu only inside the commit callback when updating memory state.
	e.mu.Lock()
	var owner *OwnershipToken
	if e.ownership != nil {
		copy := *e.ownership
		owner = &copy
	}
	e.mu.Unlock()

	return m.withOwnershipCommit(owner, commit)
}

// withCanonicalMutation serializes local root updates before acquiring the
// cross-process ownership fence. Multi-file commits use this helper to hold
// both locks across their complete publication order.
func (m *Manager) withCanonicalMutation(e *entry, commit func() error) error {
	if e == nil {
		return ErrInvalidOwnershipToken
	}
	e.persistMu.Lock()
	defer e.persistMu.Unlock()
	return m.withCanonicalCommit(e, commit)
}

func (m *Manager) canonicalFenceConfigured() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.canonicalFence != nil
}

func (m *Manager) Stop(id string) (*domain.Recording, error) {
	return m.StopContext(context.Background(), id)
}

// StopContext closes live admission and lets already discovered media drain.
// It then waits for the worker only until ctx ends. A caller timeout does not
// undo the stop request or its bounded background drain.
func (m *Manager) StopContext(ctx context.Context, id string) (*domain.Recording, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	e, ok := m.entry(id)
	if !ok {
		return nil, storage.ErrNotFound
	}
	if e.handoverGate != nil {
		if err := acquireHandoverGate(ctx, e); err != nil {
			return nil, err
		}
		defer releaseHandoverGate(e)
	}
	e.mu.Lock()
	if e.handover != nil {
		e.mu.Unlock()
		return nil, ErrHandoverConflict
	}
	active := e.recording != nil && e.recording.State == domain.StateRecording
	if e.stopRequested == nil {
		e.stopRequested = make(chan struct{})
	}
	stopRequested := e.stopRequested
	manifestCancel := e.manifestCancel
	scheduler := e.scheduler
	done := e.done
	e.mu.Unlock()
	if active {
		e.stopOnce.Do(func() { close(stopRequested) })
		if scheduler != nil {
			scheduler.closeLiveAdmission()
		}
		if manifestCancel != nil {
			manifestCancel()
		}
	}
	select {
	case <-done:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	// Stop preserves the established full-recording return contract. The HTTP
	// management read path uses bounded snapshots separately.
	recording, err := m.Get(id)
	e.mu.Lock()
	terminalErr := e.terminalErr
	if terminalErr != nil && recording == nil && e.recording != nil {
		// A failed terminal root write leaves the last durable/in-memory
		// recording state authoritative. Preserve that snapshot for the caller
		// even when a simultaneous read of the damaged storage path cannot
		// materialize it; the persistence error remains returned below.
		recording = clone(e.recording)
	}
	e.mu.Unlock()
	if terminalErr != nil {
		return recording, terminalErr
	}
	return recording, err
}

func (e *entry) stopSignal() <-chan struct{} {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.stopRequested
}

func (e *entry) stopWasRequested() bool {
	stop := e.stopSignal()
	if stop == nil {
		return false
	}
	select {
	case <-stop:
		return true
	default:
		return false
	}
}

func (e *entry) setManifestCancel(cancel context.CancelFunc) {
	e.mu.Lock()
	e.manifestCancel = cancel
	stop := e.stopRequested
	e.mu.Unlock()
	if stop != nil {
		select {
		case <-stop:
			cancel()
		default:
		}
	}
}

func (e *entry) clearManifestCancel() {
	e.mu.Lock()
	e.manifestCancel = nil
	e.mu.Unlock()
}

// Delete removes one inactive recording from the manager registry and its
// archive. persistMu serializes deletion against root metadata writes while mu
// is held only for state checks/publication. Active acquisitions must be
// stopped explicitly first.
func (m *Manager) Delete(id string) error {
	return m.delete(id, false)
}

// DeleteTerminalArchive lets a current Engine remove a terminal canonical
// archive after the Runtime Host has confirmed that no Engine generation has
// an active worker for it. This keeps Control Plane out of the archive write
// path when the original owner generation has already exited.
func (m *Manager) DeleteTerminalArchive(id string) error {
	return m.delete(id, true)
}

func (m *Manager) delete(id string, allowUnownedTerminal bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.entries[id]
	if !ok {
		if m.freshGeneration && !allowUnownedTerminal {
			// A fresh Engine can read archives from prior generations, but it must
			// never delete data it does not own.
			return storage.ErrNotFound
		}
		if allowUnownedTerminal {
			recording, err := m.store.LoadRecordingReadOnly(id)
			if err != nil {
				return err
			}
			switch recording.State {
			case domain.StateStopped, domain.StateCompleted, domain.StateInterrupted:
			default:
				return ErrActiveRecording
			}
		}
		// Store deletion is idempotent and also handles a tombstone left by an
		// interrupted previous delete. In managed mode, hold the same durable
		// owner lock used by claims and commits while proving no writer owns it.
		deleteArchive := func() error { return m.store.DeleteRecordingData(id) }
		if m.canonicalFence != nil {
			return m.canonicalFence.WithUnownedCommit(id, deleteArchive)
		}
		return deleteArchive()
	}
	e.persistMu.Lock()
	defer e.persistMu.Unlock()
	e.mu.Lock()
	if e.deleted {
		e.mu.Unlock()
		return nil
	}
	if e.recording == nil || e.recording.State == domain.StateRecording {
		e.mu.Unlock()
		return ErrActiveRecording
	}
	e.deleted = true
	e.mu.Unlock()
	deleteArchive := func() error { return m.store.DeleteRecordingData(id) }
	var deleteErr error
	if m.canonicalFence != nil {
		deleteErr = m.canonicalFence.WithUnownedCommit(id, deleteArchive)
	} else {
		deleteErr = deleteArchive()
	}
	if deleteErr != nil {
		e.mu.Lock()
		e.deleted = false
		e.mu.Unlock()
		return deleteErr
	}
	delete(m.entries, id)
	m.managementEntryIDsValid = false
	return nil
}

// Close stops admission of new work, cancels active workers and waits for
// their durable terminal state. The caller supplies the overall shutdown
// deadline; a timed-out call may be repeated to continue waiting.
func (m *Manager) Close(ctx context.Context) error {
	m.mu.Lock()
	m.closed = true
	recovery := m.autoRecovery
	m.mu.Unlock()
	if recovery != nil {
		recovery.stop()
	}

	m.startsWait.Do(func() {
		go func() {
			m.starts.Wait()
			close(m.startsDone)
		}()
	})
	select {
	case <-m.startsDone:
	case <-ctx.Done():
		return ctx.Err()
	}
	m.handoverMu.Lock()
	m.mu.Lock()
	prepared := m.prepared
	m.prepared = make(map[string]preparedHandover)
	m.mu.Unlock()
	m.handoverMu.Unlock()
	for _, candidate := range prepared {
		releasePreparedHandover(candidate)
	}

	m.mu.RLock()
	entries := make([]*entry, 0, len(m.entries)+len(m.streamInputs))
	for e := range m.streamInputs {
		entries = append(entries, e)
	}
	for _, e := range m.entries {
		entries = append(entries, e)
	}
	m.mu.RUnlock()
	// Cancel every active worker before waiting for any one of them. A worker
	// may take time to finish a request or durably publish its terminal state;
	// waiting inline here could otherwise leave later recordings running when
	// the shutdown deadline expires.
	type workerWait struct {
		e           *entry
		done        <-chan struct{}
		flushStream bool
	}
	waits := make([]workerWait, 0, len(entries))
	for _, e := range entries {
		e.mu.Lock()
		cancel, done := e.cancel, e.done
		active := e.recording.State == domain.StateRecording
		flushStream := active && e.recording.UnitKind != domain.UnitSegment
		e.mu.Unlock()
		if active && cancel != nil {
			cancel()
		}
		waits = append(waits, workerWait{e: e, done: done, flushStream: flushStream})
	}
	if recovery != nil {
		if err := recovery.wait(ctx); err != nil {
			return err
		}
	}
	// An interrupted continuous read can still return a final valid prefix.
	// Give those workers a chance to submit it before closing admission.
	for _, worker := range waits {
		if worker.flushStream {
			select {
			case <-worker.done:
			case <-ctx.Done():
				_ = m.ingest.Close(ctx)
				return ctx.Err()
			}
		}
	}
	// IngestService.Close starts its bounded drain coordinator before honoring
	// this caller's deadline; that coordinator also wakes Submit calls which
	// have completed their bodies but have not yet acquired a queue slot.
	if err := m.ingest.Close(ctx); err != nil {
		return err
	}
	for _, worker := range waits {
		select {
		case <-worker.done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	var releaseErrors []error
	m.mu.RLock()
	hasOwnerRelease := m.terminalOwnerRelease != nil
	m.mu.RUnlock()
	for _, worker := range waits {
		worker.e.mu.Lock()
		terminal := worker.e.recording != nil && worker.e.recording.State != domain.StateRecording
		owners := make([]OwnershipToken, 0, 2)
		if hasOwnerRelease && terminal && worker.e.pendingRecoveryRelease != nil {
			owners = append(owners, *worker.e.pendingRecoveryRelease)
		}
		if hasOwnerRelease && terminal && worker.e.ownership != nil && (len(owners) == 0 || owners[0] != *worker.e.ownership) {
			owners = append(owners, *worker.e.ownership)
		}
		worker.e.mu.Unlock()
		for _, owner := range owners {
			if err := m.releaseAutomaticRecoveryOwner(ctx, worker.e, owner); err != nil {
				m.retainAutomaticRecoveryRelease(worker.e, owner, time.Time{}, false)
				releaseErrors = append(releaseErrors, err)
			}
		}
	}
	m.mu.RLock()
	scratchCoordinator := m.historicalScratchCoordinator
	m.mu.RUnlock()
	if scratchCoordinator != nil {
		if err := m.retryPendingHistoricalScratchReleases(ctx, scratchCoordinator); err != nil {
			releaseErrors = append(releaseErrors, err)
		}
	}
	var terminalErrors []error
	for _, worker := range waits {
		worker.e.mu.Lock()
		if worker.e.terminalErr != nil {
			terminalErrors = append(terminalErrors, worker.e.terminalErr)
		}
		worker.e.mu.Unlock()
	}
	return errors.Join(append(terminalErrors, releaseErrors...)...)
}

func (m *Manager) Get(id string) (*domain.Recording, error) {
	e, ok := m.entry(id)
	if !ok {
		if m.freshGeneration {
			recording, err := m.store.LoadRecordingReadOnly(id)
			if err != nil || !isShardedRecording(recording) {
				return recording, err
			}
			return m.materializeShardedRecording(recording)
		}
		return nil, storage.ErrNotFound
	}
	e.mu.Lock()
	copy := clone(e.recording)
	e.mu.Unlock()
	if copy == nil {
		return nil, errors.New("recording state could not be copied")
	}
	if isShardedRecording(copy) {
		return m.materializeShardedRecording(copy)
	}
	return copy, nil
}

// GetManagementHeader returns the bounded canonical root for management reads.
// V2 archives stay on the root path; this method never materializes V2 shards.
// Legacy formats retain their existing root-backed representation.
func (m *Manager) GetManagementHeader(ctx context.Context, id string) (*domain.Recording, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !validRecordingID(id) {
		return nil, storage.ErrNotFound
	}
	if e, ok := m.entry(id); ok {
		e.mu.Lock()
		deleted := e.deleted || e.recording == nil
		e.mu.Unlock()
		if deleted {
			return nil, storage.ErrNotFound
		}
	}
	version, err := m.store.RecordingFormatVersion(ctx, id)
	if err != nil && !errors.Is(err, storage.ErrShardedArchiveUnavailable) {
		return nil, err
	}
	if err == nil && version == storage.ShardedArchiveFormatVersion {
		return m.store.LoadRecordingHeader(ctx, id)
	}
	// Legacy root documents own their history. They remain readable, but V2
	// management requests above never clone or materialize archive shards.
	return m.store.LoadRecordingReadOnly(id)
}

// InvalidateManagementRootCache invalidates the process-local root discovery
// snapshot after Runtime Host routes management reads to this generation.
// It performs no canonical write and adds no live-segment commit work.
func (m *Manager) InvalidateManagementRootCache() {
	if m == nil || m.store == nil {
		return
	}
	m.store.InvalidateManagementRootCache()
}

func (m *Manager) List() []*domain.Recording {
	m.mu.RLock()
	entries := make([]*entry, 0, len(m.entries))
	for _, e := range m.entries {
		entries = append(entries, e)
	}
	m.mu.RUnlock()
	result := make([]*domain.Recording, 0, len(entries))
	for _, e := range entries {
		e.mu.Lock()
		if recording := clone(e.recording); recording != nil {
			result = append(result, recording)
		}
		e.mu.Unlock()
	}
	if m.freshGeneration {
		if archived, err := m.store.LoadAllReadOnly(); err == nil {
			byID := make(map[string]*domain.Recording, len(archived)+len(result))
			for _, recording := range archived {
				byID[recording.ID] = recording
			}
			for _, recording := range result {
				byID[recording.ID] = recording
			}
			result = result[:0]
			for _, recording := range byID {
				result = append(result, recording)
			}
		}
	}
	sort.Slice(result, func(i, j int) bool { return result[i].CreatedAt.After(result[j].CreatedAt) })
	return result
}

// ListForManagement returns a bounded, read-only snapshot for management
// queries. It rejects oversized collections before cloning any recording,
// releases the manager lock before acquiring entry locks, and returns no
// partial snapshot when the caller's context is canceled.
func (m *Manager) ListForManagement(ctx context.Context, max int) ([]*domain.Recording, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	m.mu.RLock()
	if len(m.entries) > max {
		m.mu.RUnlock()
		return nil, ErrListLimit
	}
	entries := make([]*entry, 0, len(m.entries))
	for _, e := range m.entries {
		if err := ctx.Err(); err != nil {
			m.mu.RUnlock()
			return nil, err
		}
		entries = append(entries, e)
	}
	m.mu.RUnlock()

	result := make([]*domain.Recording, 0, len(entries))
	lockRetry := time.NewTicker(time.Millisecond)
	defer lockRetry.Stop()
	for _, e := range entries {
		for {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if e.mu.TryLock() {
				break
			}
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-lockRetry.C:
			}
		}
		if err := ctx.Err(); err != nil {
			e.mu.Unlock()
			return nil, err
		}
		recording := managementRecordingSnapshot(e.recording)
		e.mu.Unlock()
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if recording == nil {
			return nil, errors.New("recording snapshot could not be copied")
		}
		result = append(result, recording)
	}
	if m.freshGeneration {
		archived, err := m.store.LoadAllReadOnlyLimitContext(ctx, max)
		if err != nil {
			if errors.Is(err, storage.ErrReadOnlyListLimit) {
				return nil, ErrListLimit
			}
			return nil, err
		}
		byID := make(map[string]*domain.Recording, len(archived)+len(result))
		for _, recording := range archived {
			byID[recording.ID] = recording
		}
		for _, recording := range result {
			byID[recording.ID] = recording
		}
		if max >= 0 && len(byID) > max {
			return nil, ErrListLimit
		}
		result = make([]*domain.Recording, 0, len(byID))
		for _, recording := range byID {
			result = append(result, recording)
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Keep List's newest-first ordering and equivalent timestamp tie behavior.
	sort.Slice(result, func(i, j int) bool { return result[i].CreatedAt.After(result[j].CreatedAt) })
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return result, nil
}

// ListForManagementPage returns bounded root summaries in recording-ID order.
// Cursors are stable IDs, not snapshot tokens. A concurrent create before the
// cursor may be absent until the next traversal; deletes may disappear from a
// later page. Callers start a new traversal for a fresh view.
func (m *Manager) ListForManagementPage(ctx context.Context, afterID string, limit int) ([]*domain.Recording, string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	if limit < 1 || limit > storage.ManagementPageLimit || afterID != "" && !validRecordingID(afterID) {
		return nil, "", ErrListLimit
	}
	if m.freshGeneration {
		page, err := m.store.LoadManagementPageContext(ctx, afterID, limit)
		if err != nil {
			return nil, "", err
		}
		rows := make([]*domain.Recording, 0, len(page.Items))
		for _, row := range page.Items {
			if err := ctx.Err(); err != nil {
				return nil, "", err
			}
			if e, ok := m.entry(row.ID); ok {
				snapshot, deleted, err := managementEntrySnapshot(ctx, e)
				if err != nil {
					return nil, "", err
				}
				if deleted {
					continue
				}
				row = snapshot
			}
			rows = append(rows, row)
		}
		return rows, page.NextCursor, nil
	}

	ids, entries, next, err := m.managementEntryPage(ctx, afterID, limit)
	if err != nil {
		return nil, "", err
	}
	rows := make([]*domain.Recording, 0, len(entries))
	for index, e := range entries {
		if err := ctx.Err(); err != nil {
			return nil, "", err
		}
		snapshot, deleted, err := managementEntrySnapshot(ctx, e)
		if err != nil {
			return nil, "", err
		}
		if deleted {
			continue
		}
		if snapshot.ID != ids[index] {
			return nil, "", errors.New("recording summary identity changed during page read")
		}
		rows = append(rows, snapshot)
	}
	return rows, next, nil
}

func (m *Manager) managementEntryPage(ctx context.Context, afterID string, limit int) ([]string, []*entry, string, error) {
	m.mu.Lock()
	if !m.managementEntryIDsValid {
		ids := make([]string, 0, len(m.entries))
		for id := range m.entries {
			if err := ctx.Err(); err != nil {
				m.mu.Unlock()
				return nil, nil, "", err
			}
			ids = append(ids, id)
		}
		sort.Strings(ids)
		m.managementEntryIDs = ids
		m.managementEntryIDsValid = true
	}
	start := sort.SearchStrings(m.managementEntryIDs, afterID)
	if afterID != "" && start < len(m.managementEntryIDs) && m.managementEntryIDs[start] == afterID {
		start++
	}
	end := start + limit
	if end > len(m.managementEntryIDs) {
		end = len(m.managementEntryIDs)
	}
	ids := append([]string(nil), m.managementEntryIDs[start:end]...)
	entries := make([]*entry, 0, len(ids))
	for _, id := range ids {
		entries = append(entries, m.entries[id])
	}
	next := ""
	if end < len(m.managementEntryIDs) && len(ids) > 0 {
		next = ids[len(ids)-1]
	}
	m.mu.Unlock()
	return ids, entries, next, ctx.Err()
}

func managementEntrySnapshot(ctx context.Context, e *entry) (*domain.Recording, bool, error) {
	lockRetry := time.NewTicker(time.Millisecond)
	defer lockRetry.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		if e.mu.TryLock() {
			break
		}
		select {
		case <-ctx.Done():
			return nil, false, ctx.Err()
		case <-lockRetry.C:
		}
	}
	deleted := e.deleted || e.recording == nil
	var snapshot *domain.Recording
	if !deleted {
		snapshot = managementRecordingSnapshot(e.recording)
	}
	e.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if deleted {
		return nil, true, nil
	}
	if snapshot == nil {
		return nil, false, errors.New("recording snapshot could not be copied")
	}
	return snapshot, false, nil
}

// OwnedStates returns only lightweight lifecycle state for this manager's
// worker registry. A candidate manager never includes read-only archive
// snapshots from prior generations.
// managementRecordingSnapshot keeps V2 list snapshots on bounded root fields.
// V2 media, gap, manifest, and metadata history lives in shards, but runtime
// entries may also carry projection slices. Never JSON-clone those slices for
// a management poll. Legacy roots still own their history, so preserve their
// existing full snapshot behavior.
func managementRecordingSnapshot(recording *domain.Recording) *domain.Recording {
	if recording == nil {
		return nil
	}
	if !isShardedRecording(recording) {
		return clone(recording)
	}

	header := *recording
	header.Adapter = nil
	if recording.Adapter != nil {
		adapter := *recording.Adapter
		header.Adapter = &adapter
	}
	header.Resource = cloneManagementResource(recording.Resource)
	header.StoppedAt = nil
	if recording.StoppedAt != nil {
		stoppedAt := *recording.StoppedAt
		header.StoppedAt = &stoppedAt
	}
	header.Gaps = nil
	header.Snapshots = nil
	header.MetadataTimeline = nil
	header.ShardedArchive = nil
	if recording.ShardedArchive != nil {
		archive := *recording.ShardedArchive
		header.ShardedArchive = &archive
	}
	header.Tracks = make(map[string]*domain.Track, len(recording.Tracks))
	for id, track := range recording.Tracks {
		if track == nil {
			header.Tracks[id] = nil
			continue
		}
		trackHeader := *track
		trackHeader.LivePresentation = nil
		if track.LivePresentation != nil {
			livePresentation := *track.LivePresentation
			trackHeader.LivePresentation = &livePresentation
		}
		trackHeader.PendingSequences = nil
		trackHeader.PendingSegments = nil
		trackHeader.InitSegments = nil
		trackHeader.Segments = nil
		header.Tracks[id] = &trackHeader
	}
	return &header
}

func cloneManagementResource(resource *domain.ResourceReference) *domain.ResourceReference {
	if resource == nil {
		return nil
	}
	copy := *resource
	copy.Parent = cloneManagementResource(resource.Parent)
	return &copy
}

func (m *Manager) OwnedStates(max int) ([]OwnedRecordingState, error) {
	if max < 0 {
		return nil, ErrListLimit
	}
	m.mu.RLock()
	if max > 0 && len(m.entries) > max {
		m.mu.RUnlock()
		return nil, ErrListLimit
	}
	entries := make([]*entry, 0, len(m.entries))
	for _, e := range m.entries {
		entries = append(entries, e)
	}
	m.mu.RUnlock()
	result := make([]OwnedRecordingState, 0, len(entries))
	for _, e := range entries {
		e.mu.Lock()
		if e.recording != nil {
			result = append(result, OwnedRecordingState{ID: e.recording.ID, State: e.recording.State, StartedAt: e.recording.StartedAt})
		}
		e.mu.Unlock()
	}
	if max > 0 && len(result) > max {
		return nil, ErrListLimit
	}
	sort.Slice(result, func(i, j int) bool { return result[i].StartedAt.After(result[j].StartedAt) })
	return result, nil
}

func (m *Manager) Store() *storage.Store { return m.store }

func (m *Manager) entry(id string) (*entry, bool) {
	m.mu.RLock()
	e, ok := m.entries[id]
	m.mu.RUnlock()
	return e, ok
}

func (m *Manager) update(e *entry, fn func(*domain.Recording) error) error {
	e.persistMu.Lock()
	defer e.persistMu.Unlock()
	return m.withCanonicalCommit(e, func() error {
		return m.updateWithinAuthorizedCommit(e, fn)
	})
}

// updateWithinAuthorizedCommit applies and durably publishes a root mutation
// when the caller already holds e.persistMu and the Host commit fence.
func (m *Manager) updateWithinAuthorizedCommit(e *entry, fn func(*domain.Recording) error) error {
	e.mu.Lock()
	if e.deleted {
		e.mu.Unlock()
		return errors.New("recording was deleted")
	}
	base := clone(e.recording)
	next := clone(e.recording)
	e.mu.Unlock()
	if next == nil {
		e.mu.Lock()
		if e.terminalErr == nil {
			e.terminalErr = errors.New("recording state persistence failed")
		}
		e.mu.Unlock()
		return errors.New("recording state could not be copied")
	}
	if err := fn(next); err != nil {
		return err
	}
	if isShardedRecording(next) {
		pruneShardedRuntimeTail(next)
		if err := m.appendShardedGapsSince(next.ID, base.Gaps, next.Gaps, next); err != nil {
			return newStorageStageError("persist sharded gaps", err)
		}
	} else if err := applyLegacyGapRevisions(base, next); err != nil {
		return err
	}
	if err := m.saveRecordingHeader(next); err != nil {
		return newStorageStageError("recording root commit", err)
	}
	if isShardedRecording(next) {
		if err := m.refreshShardedHeader(next); err != nil {
			return newStorageStageError("refresh sharded root summary", err)
		}
	}
	e.mu.Lock()
	e.recording = next
	e.mu.Unlock()
	notifyAcquisitionFlow(next.ID)
	return nil
}

func (m *Manager) run(ctx context.Context, e *entry, media adapterproto.MediaSource) {
	defer func() {
		if media.Type != "hls" {
			m.mu.Lock()
			delete(m.streamInputs, e)
			m.mu.Unlock()
		}
		close(e.done)
		e.mu.Lock()
		terminal := !e.deleted && e.recording != nil && e.recording.State != domain.StateRecording
		id := ""
		if terminal {
			id = e.recording.ID
		}
		e.mu.Unlock()
		if terminal {
			notifyAcquisitionFlow(id)
			m.signalAutomaticArchiveRecovery(id)
		}
	}()
	if media.Type == "hls" {
		m.runWorker(ctx, e, media)
	} else {
		m.runStreamWorker(ctx, e, media)
	}
	e.mu.Lock()
	// terminalLifecycleState checks these handles as well as done. All input
	// workers have stopped here, including streams that ended without Stop.
	e.cancel, e.manifestCancel = nil, nil
	if media.Type != "hls" {
		// A completed source reference cannot be resumed. Drop transient
		// locators and headers rather than retaining them with the archive.
		e.media = adapterproto.MediaSource{}
	}
	staged := e.handoverCandidate
	e.handoverCandidate = nil
	e.mu.Unlock()
	releaseHandoverContinuation(staged)
	// The worker has joined its metadata monitor and scheduler and has durably
	// published any terminal root state before returning. Release is therefore
	// after the acquisition work is complete; keeping done open until this
	// callback finishes makes Manager.Close and StopContext wait for cleanup.
	e.mu.Lock()
	owner := e.ownership
	terminal := e.recording != nil && e.recording.State != domain.StateRecording
	e.mu.Unlock()
	m.mu.RLock()
	release := m.terminalOwnerRelease
	m.mu.RUnlock()
	if owner != nil && terminal && release != nil && !m.retainTerminalRecoveryOwner(e, *owner) {
		m.mu.RLock()
		closed := m.closed
		scheduler := m.autoRecovery
		m.mu.RUnlock()
		if closed {
			return
		}
		if err := m.releaseAutomaticRecoveryOwner(context.Background(), e, *owner); err != nil {
			m.retainAutomaticRecoveryRelease(e, *owner, time.Time{}, false)
			if scheduler != nil {
				scheduler.retainAutomaticRecoveryReleaseForRetry(recordingID(e), *owner, false)
			}
		}
	}
}

func (m *Manager) retainTerminalRecoveryOwner(e *entry, owner OwnershipToken) bool {
	m.mu.RLock()
	enabled, closed := m.autoRecovery != nil, m.closed
	m.mu.RUnlock()
	if !enabled || closed {
		return false
	}
	e.mu.Lock()
	eligible := !e.deleted && e.recording != nil && e.recording.UnitKind == domain.UnitSegment && e.recording.State != domain.StateRecording &&
		!e.recording.ArchiveSealed && sameOwner(e.ownership, owner)
	media := cloneMediaSource(e.media)
	id := ""
	if e.recording != nil {
		id = e.recording.ID
	}
	e.mu.Unlock()
	if !eligible {
		return false
	}
	if validHistoricalAvailability(media) {
		return true
	}
	loaded, err := m.loadAcquisitionContext(id)
	return err == nil && validHistoricalAvailability(loaded)
}

func (m *Manager) fail(e *entry, err error) {
	m.recordStorageFailureDiagnostic(e, err)
	safe := safeFailureDescription(err)
	if updateErr := m.update(e, func(r *domain.Recording) error {
		if errors.Is(err, errStorageCommit) {
			// A source body was already fetched; failure to persist it is not a
			// source gap. Clear pending observations instead of misclassifying
			// backend failure as missing media.
			for _, track := range r.Tracks {
				if track == nil {
					continue
				}
				track.PendingSequences = nil
				track.PendingSegments = nil
			}
		} else {
			if err := m.finalizePending(r, "recording ended with uncaptured media"); err != nil {
				return err
			}
		}
		r.State = domain.StateInterrupted
		r.LastError = safe
		now := time.Now().UTC()
		r.StoppedAt = &now
		return nil
	}); updateErr != nil {
		m.setTerminalError(e, errors.New("recording terminal state persistence failed"))
		return
	}
	m.setTerminalError(e, errors.New(safe))
}

func (m *Manager) recordStorageFailureDiagnostic(e *entry, err error) {
	var stagedError interface{ Stage() string }
	if err == nil || !(errors.Is(err, errStorageCommit) || errors.Is(err, storage.ErrCanonicalCommitFailed) ||
		errors.Is(err, storage.ErrIngestCoordinatorUnavailable) || (errors.As(err, &stagedError) && stagedError.Stage() != "")) {
		return
	}
	e.mu.Lock()
	firstStorageFailure := e.storageFailureDiagnostic == nil
	var recordingID, recordingState string
	if firstStorageFailure {
		e.storageFailureDiagnostic = err
		if e.recording != nil {
			recordingID = e.recording.ID
			recordingState = string(e.recording.State)
		}
	}
	e.mu.Unlock()
	if !firstStorageFailure {
		return
	}

	diagnostic := buildStorageFailureDiagnostic(recordingID, recordingState, err, m.ingest.Snapshot())
	m.mu.RLock()
	recorder := m.storageDiagnostics
	m.mu.RUnlock()
	if recorder == nil {
		e.mu.Lock()
		e.storageDiagnosticPersistenceFailures++
		e.mu.Unlock()
		log.Printf("recording storage failure diagnostic was not persisted")
	} else if _, _, persistErr := recorder.RecordFirst(diagnostic); persistErr != nil {
		e.mu.Lock()
		e.storageDiagnosticPersistenceFailures++
		e.mu.Unlock()
		// Never log the persistence error: it can contain a private path.
		log.Printf("recording storage failure diagnostic persistence failed")
	}
	logStorageCommitFailure(err)
}

func buildStorageFailureDiagnostic(recordingID, recordingState string, err error, snapshot storage.IngestSnapshot) storagediagnostic.Diagnostic {
	diagnostic := storagediagnostic.Diagnostic{
		Version:        storagediagnostic.SchemaVersion,
		RecordedAt:     time.Now().UTC(),
		RecordingID:    recordingID,
		Classification: storagediagnostic.ClassificationOther,
		RecordingState: safeDiagnosticState(recordingState),
		IngestSnapshot: storagediagnostic.IngestSnapshot{
			BufferUsedBytes: snapshot.BufferUsedBytes, ReservedBytes: snapshot.ReservedBytes,
			QueueObjects: snapshot.QueueObjects, QueueBytes: snapshot.QueueBytes,
			OldestPersistAgeSeconds: snapshot.OldestPersistAgeSeconds,
			ActiveWriters:           snapshot.ActiveWriters, WriterConcurrency: snapshot.WriterConcurrency,
			StorageErrorsTotal: snapshot.StorageErrorsTotal, CoordinatorErrorsTotal: snapshot.CoordinatorErrorsTotal,
			PendingCoordinatorLeases: snapshot.PendingCoordinatorLeases,
		},
	}
	if errors.Is(err, storage.ErrIngestCoordinatorUnavailable) {
		diagnostic.Classification = storagediagnostic.ClassificationCoordinatorUnavailable
	} else if errors.Is(err, errStorageCommit) || errors.Is(err, storage.ErrCanonicalCommitFailed) {
		diagnostic.Classification = storagediagnostic.ClassificationCanonicalCommitFailed
	}
	var ingestFailure storage.IngestFailureDetails
	if errors.As(err, &ingestFailure) {
		diagnostic.CurrentJobKind = string(ingestFailure.CurrentJobKind())
		diagnostic.FirstFailureJobKind = string(ingestFailure.FirstFailureJobKind())
		diagnostic.CurrentAttempts = max(0, ingestFailure.CurrentAttempts())
		diagnostic.FirstFailureAttempts = max(0, ingestFailure.FirstFailureAttempts())
		diagnostic.SourceClass = sourceClassForJob(ingestFailure.FirstFailureJobKind())
	}
	for current, count := err, 0; current != nil && count < 12; current, count = errors.Unwrap(current), count+1 {
		if staged, ok := current.(interface{ Stage() string }); ok {
			if value := safeDiagnosticStage(staged.Stage()); value != "" {
				diagnostic.StageChain = append(diagnostic.StageChain, value)
			}
		}
		typeName := fmt.Sprintf("%T", current)
		if safeDiagnosticErrorType(typeName) {
			diagnostic.ErrorTypeChain = append(diagnostic.ErrorTypeChain, typeName)
		}
	}
	diagnostic.ErrorCategories = diagnosticErrorCategories(err)
	var pathErr *os.PathError
	if errors.As(err, &pathErr) {
		diagnostic.FileOperation = safeFileOperation(pathErr.Op)
	}
	var errno syscall.Errno
	if errors.As(err, &errno) {
		diagnostic.ErrnoCode = int(errno)
	}
	return diagnostic
}

func sourceClassForJob(kind storage.IngestJobKind) string {
	switch kind {
	case storage.IngestJobKindHistoricalMedia, storage.IngestJobKindHistoricalInit:
		return "historical"
	case storage.IngestJobKindMediaPayload, storage.IngestJobKindInitPayload:
		return "live"
	default:
		return "unknown"
	}
}

func safeDiagnosticStage(value string) string {
	if len(value) == 0 || len(value) > 128 {
		return ""
	}
	for _, character := range value {
		if !(character >= 'A' && character <= 'Z' || character >= 'a' && character <= 'z' ||
			character >= '0' && character <= '9' || character == ' ' || character == '.' || character == '_' || character == ':' || character == '-') {
			return ""
		}
	}
	return value
}

func safeDiagnosticErrorType(value string) bool {
	if len(value) == 0 || len(value) > 160 {
		return false
	}
	for _, character := range value {
		if !(character >= 'A' && character <= 'Z' || character >= 'a' && character <= 'z' ||
			character >= '0' && character <= '9' || character == '_' || character == '.' || character == '*' || character == '[' || character == ']') {
			return false
		}
	}
	return true
}

func safeDiagnosticState(value string) string {
	if value == "recording" || value == "stopped" || value == "completed" || value == "interrupted" {
		return value
	}
	return ""
}

func safeFileOperation(value string) string {
	switch value {
	case "open", "create", "read", "write", "close", "sync", "rename", "link", "remove", "mkdir", "stat", "chmod":
		return value
	default:
		return "filesystem"
	}
}

func diagnosticErrorCategories(err error) []string {
	var categories []string
	add := func(condition bool, name string) {
		if !condition {
			return
		}
		for _, existing := range categories {
			if existing == name {
				return
			}
		}
		categories = append(categories, name)
	}
	add(errors.Is(err, fs.ErrNotExist), "not_found")
	add(errors.Is(err, fs.ErrPermission), "permission_denied")
	add(errors.Is(err, storage.ErrPayloadSizeMismatch), "payload_size_mismatch")
	add(errors.Is(err, storage.ErrCanonicalCommitFailed) || errors.Is(err, errStorageCommit), "canonical_commit_failed")
	add(errors.Is(err, storage.ErrIngestCoordinatorUnavailable), "coordinator_unavailable")
	add(errors.Is(err, storage.ErrIngestClosed), "ingest_closed")
	add(errors.Is(err, storage.ErrIngestTooLarge), "ingest_too_large")
	add(errors.Is(err, storage.ErrIngestReservation), "ingest_reservation")
	add(errors.Is(err, io.ErrShortWrite), "short_write")
	var errno syscall.Errno
	add(errors.As(err, &errno), "io_error")
	add(errors.Is(err, ErrArchiveIndexUnavailable), "archive_index_unavailable")
	add(errors.Is(err, ErrArchiveIndexLimit), "archive_index_limit")
	add(errors.Is(err, archiveindex.ErrInvalidInventory), "archive_inventory_invalid")
	add(errors.Is(err, archiveindex.ErrInvalidClaim), "archive_claim_invalid")
	add(errors.Is(err, archiveindex.ErrClaimIdentityChange), "archive_claim_identity_changed")
	add(errors.Is(err, archiveindex.ErrSealed), "archive_sealed")
	add(errors.Is(err, recordingowner.ErrStaleOwner), "stale_owner")
	add(errors.Is(err, recordingowner.ErrNotFound), "owner_not_found")
	add(errors.Is(err, recordingowner.ErrInvalidIdentity), "owner_identity_invalid")
	add(errors.Is(err, recordingowner.ErrInvalidState), "owner_state_invalid")
	return categories
}

func logStorageCommitFailure(err error) {
	var stages []string
	for current := err; current != nil; current = errors.Unwrap(current) {
		if staged, ok := current.(interface{ Stage() string }); ok && staged.Stage() != "" {
			stages = append(stages, staged.Stage())
		}
	}
	var attempts int
	var retryFailure interface{ Attempts() int }
	if errors.As(err, &retryFailure) {
		attempts = retryFailure.Attempts()
	}
	var currentJobKind, firstFailureJobKind storage.IngestJobKind
	var currentAttempts, firstFailureAttempts int
	var ingestFailure storage.IngestFailureDetails
	if errors.As(err, &ingestFailure) {
		currentJobKind = ingestFailure.CurrentJobKind()
		firstFailureJobKind = ingestFailure.FirstFailureJobKind()
		currentAttempts = ingestFailure.CurrentAttempts()
		firstFailureAttempts = ingestFailure.FirstFailureAttempts()
	}
	currentJobStage := ingestJobStage(currentJobKind)
	firstFailureJobStage := ingestJobStage(firstFailureJobKind)
	var types []string
	for current := err; current != nil; current = errors.Unwrap(current) {
		types = append(types, fmt.Sprintf("%T", current))
	}
	coordinatorUnavailable := errors.Is(err, storage.ErrIngestCoordinatorUnavailable)
	canonicalCommitFailed := errors.Is(err, storage.ErrCanonicalCommitFailed)
	log.Printf("recording storage commit diagnostic: coordinator_unavailable=%t canonical_commit_failed=%t stages=%q attempts=%d current_job_kind=%q current_job_stage=%q first_failure_job_kind=%q first_failure_job_stage=%q current_attempts=%d first_failure_attempts=%d error_types=%q", coordinatorUnavailable, canonicalCommitFailed, stages, attempts, currentJobKind, currentJobStage, firstFailureJobKind, firstFailureJobStage, currentAttempts, firstFailureAttempts, types)
}

func ingestJobStage(kind storage.IngestJobKind) string {
	switch kind {
	case storage.IngestJobKindMediaPayload:
		return "media payload commit"
	case storage.IngestJobKindInitPayload:
		return "init payload commit"
	case storage.IngestJobKindHistoricalMedia:
		return "historical media payload commit"
	case storage.IngestJobKindHistoricalInit:
		return "historical init payload commit"
	case storage.IngestJobKindManifestSnapshot:
		return "manifest snapshot commit"
	case storage.IngestJobKindRecordingMetadata:
		return "recording metadata commit"
	case storage.IngestJobKindCanonicalPayload:
		return "canonical payload commit"
	default:
		return ""
	}
}

func (m *Manager) setTerminalError(e *entry, err error) {
	if err == nil {
		return
	}
	e.mu.Lock()
	if e.terminalErr == nil {
		e.terminalErr = err
	}
	e.mu.Unlock()
}

func safeFailureDescription(err error) string {
	if errors.Is(err, errStorageCommit) {
		return "recording storage commit failed"
	}
	var fetchErr *FetchError
	if errors.As(err, &fetchErr) {
		return fetchErr.Error()
	}
	if errors.Is(err, context.Canceled) {
		return "recording stopped"
	}
	return "recording acquisition failed"
}

func sanitizedPersistenceError(err error) error {
	if errors.Is(err, errStorageCommit) {
		return errors.New("recording storage commit failed")
	}
	var staged interface{ Stage() string }
	if errors.As(err, &staged) && staged.Stage() != "" {
		return errors.New("recording metadata persistence failed")
	}
	return err
}

// clone ensures API callers cannot mutate state protected by the manager.
func clone(r *domain.Recording) *domain.Recording {
	if r == nil {
		return nil
	}
	data, err := json.Marshal(r)
	if err != nil {
		return nil
	}
	var copy domain.Recording
	if err = json.Unmarshal(data, &copy); err != nil {
		return nil
	}
	return &copy
}
func newID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}
func validRecordingID(id string) bool {
	if len(id) != 32 {
		return false
	}
	decoded, err := hex.DecodeString(id)
	return err == nil && len(decoded) == 16 && id == strings.ToLower(id)
}
func closedChannel() chan struct{} { ch := make(chan struct{}); close(ch); return ch }

// The parser functions are variables to keep the acquisition loop easy to
// exercise through local HTTP tests without introducing another abstraction.
var (
	hlsParseMaster = parseMaster
	hlsParseMedia  = parseMedia
	selectVariant  = chooseVariant
)
