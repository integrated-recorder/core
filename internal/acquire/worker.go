package acquire

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/textproto"
	"net/url"
	"path"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/integrated-recorder/core/internal/adapterproto"
	"github.com/integrated-recorder/core/internal/archiveindex"
	"github.com/integrated-recorder/core/internal/domain"
	"github.com/integrated-recorder/core/internal/hls"
	"github.com/integrated-recorder/core/internal/runtimehook"
	"github.com/integrated-recorder/core/internal/storage"
)

const (
	manifestAttempts         = 3
	segmentAttempts          = 3
	maxRefreshCycles         = 3
	operatorStopDrainTimeout = 15 * time.Second
)

func parseMaster(data []byte, url string) (hls.Master, error)       { return hls.ParseMaster(data, url) }
func parseMedia(data []byte, url string) (hls.MediaPlaylist, error) { return hls.ParseMedia(data, url) }
func chooseVariant(master hls.Master) (hls.Variant, error)          { return hls.SelectHighestBandwidth(master) }

// FetchError carries only fields safe for policy decisions and diagnostics.
// It intentionally never retains the request URL or a transport error, both
// of which may contain signed query data.
type FetchError struct {
	Operation         string
	HTTPStatus        int
	Retryable         bool
	URLClassification string
	FailureClass      string

	statusResponse bool
}

type segmentRefreshTrigger struct {
	epoch                 uint64
	discontinuitySequence uint64
	sequence              uint64
	fetchErr              *FetchError
}

func (e *segmentRefreshTrigger) Error() string {
	if e == nil || e.fetchErr == nil {
		return "segment source requires refresh"
	}
	return e.fetchErr.Error()
}

func (e *segmentRefreshTrigger) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.fetchErr
}

func (e *FetchError) Error() string {
	if e == nil {
		return "media request failed"
	}
	if e.HTTPStatus > 0 {
		return fmt.Sprintf("%s request failed (HTTP %d)", e.Operation, e.HTTPStatus)
	}
	return fmt.Sprintf("%s request failed", e.Operation)
}

// Is preserves the standard context error classifications without retaining
// the underlying transport error, which can contain a signed URL or secret
// request data. Callers can still stop recovery on cancellation and deadlines
// instead of treating them as ordinary source failures.
func (e *FetchError) Is(target error) bool {
	if e == nil {
		return false
	}
	switch e.FailureClass {
	case "canceled":
		return target == context.Canceled
	case "timeout":
		return target == context.DeadlineExceeded
	default:
		return false
	}
}

func (e *FetchError) refreshStatus() int {
	if e == nil || !e.statusResponse {
		return 0
	}
	return e.HTTPStatus
}

func isRetryableStatus(status int) bool {
	return status == http.StatusRequestTimeout || status == http.StatusTooEarly || status == http.StatusTooManyRequests || status >= 500
}

func newFetchError(operation string, status int, retryable, response bool) *FetchError {
	class := "request"
	if response && status > 0 {
		class = "http_status"
	}
	return &FetchError{Operation: operation, HTTPStatus: status, Retryable: retryable, URLClassification: operation, FailureClass: class, statusResponse: response}
}

func newFetchErrorCause(operation string, status int, retryable, response bool, cause error) *FetchError {
	result := newFetchError(operation, status, retryable, response)
	if response && status > 0 || cause == nil {
		return result
	}
	if errors.Is(cause, context.DeadlineExceeded) {
		result.FailureClass = "timeout"
		return result
	}
	var networkError net.Error
	if errors.As(cause, &networkError) && networkError.Timeout() {
		result.FailureClass = "timeout"
		return result
	}
	if errors.Is(cause, context.Canceled) {
		result.FailureClass = "canceled"
		return result
	}
	result.FailureClass = "transport_or_read"
	return result
}

func fetchManifest(ctx context.Context, client *http.Client, uri string, headers map[string]string, manifestURL string, policy *adapterproto.RequestPolicy) ([]byte, error) {
	var last *FetchError
	for attempt := 0; attempt < manifestAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, uri, nil)
		if err != nil {
			return nil, newFetchError("manifest", 0, false, false)
		}
		request.Header.Set("Accept", "application/vnd.apple.mpegurl, application/x-mpegURL, */*")
		response, err := doMediaRequest(client, request, headers, manifestURL, policy)
		if err == nil {
			if response.StatusCode != http.StatusOK {
				status := response.StatusCode
				response.Body.Close()
				last = newFetchError("manifest", status, isRetryableStatus(status), true)
			} else if hasNonIdentityContentEncoding(response.Header) {
				response.Body.Close()
				return nil, newFetchError("manifest", 0, false, false)
			} else {
				data, readErr := io.ReadAll(io.LimitReader(response.Body, hls.MaxManifestBytes+1))
				response.Body.Close()
				if readErr != nil {
					last = newFetchError("manifest", 0, true, false)
				} else if len(data) > hls.MaxManifestBytes {
					return nil, newFetchError("manifest", 0, false, false)
				} else {
					return data, nil
				}
			}
		} else {
			last = newFetchError("manifest", 0, true, false)
		}
		if last != nil && last.Retryable && attempt+1 < manifestAttempts {
			if err = retryWait(ctx, attempt); err != nil {
				return nil, err
			}
		} else {
			break
		}
	}
	if last == nil {
		last = newFetchError("manifest", 0, false, false)
	}
	return nil, last
}

// fetchManifestBuffered keeps complete manifest bodies under the same bounded
// volatile ingest budget as media objects. The caller owns the returned
// payload until it queues the snapshot projection or releases it.
func fetchManifestBuffered(ctx context.Context, client *http.Client, ingest *storage.IngestService, recordingID, uri string, headers map[string]string, manifestURL string, policy *adapterproto.RequestPolicy) (*storage.IngestPayload, error) {
	var last *FetchError
	for attempt := 0; attempt < manifestAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, uri, nil)
		if err != nil {
			return nil, newFetchError("manifest", 0, false, false)
		}
		request.Header.Set("Accept", "application/vnd.apple.mpegurl, application/x-mpegURL, */*")
		response, err := doMediaRequest(client, request, headers, manifestURL, policy)
		if err == nil {
			if response.StatusCode != http.StatusOK {
				status := response.StatusCode
				response.Body.Close()
				last = newFetchError("manifest", status, isRetryableStatus(status), true)
			} else if hasNonIdentityContentEncoding(response.Header) {
				response.Body.Close()
				return nil, newFetchError("manifest", 0, false, false)
			} else if response.ContentLength > hls.MaxManifestBytes {
				response.Body.Close()
				return nil, newFetchError("manifest", 0, false, false)
			} else {
				payload, readErr := ingest.ReadPayload(ctx, recordingID, response.Body, hls.MaxManifestBytes, -1, response.ContentLength)
				_ = response.Body.Close()
				if readErr == nil {
					return payload, nil
				}
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				last = newFetchError("manifest", 0, !errors.Is(readErr, storage.ErrIngestTooLarge) && !errors.Is(readErr, storage.ErrIngestClosed), false)
			}
		} else {
			last = newFetchError("manifest", 0, true, false)
		}
		if last != nil && last.Retryable && attempt+1 < manifestAttempts {
			if err = retryWait(ctx, attempt); err != nil {
				return nil, err
			}
		} else {
			break
		}
	}
	if last == nil {
		last = newFetchError("manifest", 0, false, false)
	}
	return nil, last
}

func (m *Manager) process(e *entry, ctx context.Context, playlist hls.MediaPlaylist) (bool, error) {
	return m.processWithScheduler(e, ctx, playlist, true)
}

func (m *Manager) processWithScheduler(e *entry, ctx context.Context, playlist hls.MediaPlaylist, waitForIdle bool) (bool, error) {
	_, generation := currentMediaVersion(e)
	return m.processWithSchedulerGeneration(e, ctx, playlist, waitForIdle, generation)
}

func (m *Manager) processWithSchedulerGeneration(e *entry, ctx context.Context, playlist hls.MediaPlaylist, waitForIdle bool, generation uint64) (bool, error) {
	scheduler := activeScheduler(e)
	owned := false
	if scheduler == nil {
		var err error
		scheduler, err = newSegmentScheduler(ctx, m, e)
		if err != nil {
			return false, err
		}
		owned = true
	}
	if owned {
		scheduler.mu.Lock()
		scheduler.directMode = waitForIdle
		scheduler.mu.Unlock()
		defer scheduler.close()
	}
	if !scheduler.manifestGenerationCurrent(generation) {
		return false, nil
	}
	if len(playlist.Segments) == 0 {
		if !playlist.EndList {
			return false, nil
		}
		if !scheduler.endList(generation) {
			return false, nil
		}
		completed, err := scheduler.drainEndList(ctx, generation)
		if err != nil {
			return false, err
		}
		if !completed {
			return false, nil
		}
		updated, err := m.updateAtMediaGeneration(e, generation, func(r *domain.Recording) error {
			if err := m.finalizePending(r, "stream ended with uncaptured media"); err != nil {
				return err
			}
			r.State = domain.StateCompleted
			now := time.Now().UTC()
			r.StoppedAt = &now
			return nil
		})
		if err != nil {
			return true, err
		}
		if !updated {
			return false, nil
		}
		return true, nil
	}
	updated, err := m.observePlaylistAtGeneration(e, playlist, generation)
	if err != nil {
		return false, err
	}
	if !updated || !scheduler.manifestGenerationCurrent(generation) {
		return false, nil
	}
	epoch := currentEpoch(e)
	if err := scheduler.observeAtGeneration(epoch, playlist, generation); err != nil {
		return false, err
	}
	if !scheduler.manifestGenerationCurrent(generation) {
		return false, nil
	}
	discovered, err := scheduler.discoverAtGeneration(ctx, epoch, playlist, generation)
	if err != nil {
		return false, err
	}
	if !discovered {
		return false, nil
	}
	if playlist.EndList {
		if !scheduler.endList(generation) {
			return false, nil
		}
		completed, err := scheduler.drainEndList(ctx, generation)
		if err != nil {
			return false, err
		}
		if !completed {
			return false, nil
		}
		updated, err := m.updateAtMediaGeneration(e, generation, func(r *domain.Recording) error {
			if err := m.finalizePending(r, "stream ended with uncaptured media"); err != nil {
				return err
			}
			r.State = domain.StateCompleted
			now := time.Now().UTC()
			r.StoppedAt = &now
			return nil
		})
		if err != nil {
			return true, err
		}
		if !updated {
			return false, nil
		}
		return true, nil
	}
	if waitForIdle {
		if err := scheduler.drain(ctx); err != nil {
			return false, err
		}
	}
	return false, nil
}

func (m *Manager) observePlaylist(e *entry, playlist hls.MediaPlaylist) error {
	_, generation := currentMediaVersion(e)
	_, err := m.observePlaylistAtGeneration(e, playlist, generation)
	return err
}

func (m *Manager) observePlaylistAtGeneration(e *entry, playlist hls.MediaPlaylist, generation uint64) (bool, error) {
	if len(playlist.Segments) == 0 {
		return true, nil
	}
	scheduler := activeScheduler(e)
	var protectedByEpoch map[uint64]map[segmentTaskKey]bool
	if scheduler != nil {
		protectedByEpoch = scheduler.protectedByEpoch()
	}
	e.persistMu.Lock()
	persistLocked := true
	defer func() {
		if persistLocked {
			e.persistMu.Unlock()
		}
	}()
	e.mu.Lock()
	if e.deleted || e.mediaGeneration != generation {
		e.mu.Unlock()
		return false, nil
	}
	r := clone(e.recording)
	e.mu.Unlock()
	if r == nil {
		e.mu.Lock()
		if e.terminalErr == nil {
			e.terminalErr = errors.New("recording state persistence failed")
		}
		e.mu.Unlock()
		return false, errors.New("recording state could not be copied")
	}
	baseGapRevision := gapRevisionSnapshot(r)
	priorGaps := append([]domain.Gap(nil), r.Gaps...)
	var gapCandidates []canonicalGapCandidate
	var observedEpoch uint64
	if err := func() error {
		t := r.Tracks["main"]
		if t == nil {
			return fmt.Errorf("main track is missing")
		}
		minSeq, maxSeq := playlist.Segments[0].Sequence, playlist.Segments[0].Sequence
		maxDiscontinuitySequence := playlist.Segments[0].DiscontinuitySequence
		for _, seg := range playlist.Segments {
			if seg.Sequence < minSeq {
				minSeq = seg.Sequence
			}
			if seg.Sequence > maxSeq {
				maxSeq = seg.Sequence
				maxDiscontinuitySequence = seg.DiscontinuitySequence
			}
		}
		sequenceReset := t.HasLastObservedSequence && maxSeq < t.LastObservedSequence
		// A reset may catch up to or pass the old high-water mark between polls.
		// An overlapping sequence with a different discontinuity sequence is a
		// source identity change, even when maxSeq no longer regresses.
		if !sequenceReset {
			for _, incoming := range playlist.Segments {
				var latest *domain.Segment
				for i := range t.Segments {
					captured := &t.Segments[i]
					if captured.SourceEpoch == t.SourceEpoch && captured.Sequence == incoming.Sequence && latest == nil {
						latest = captured
					}
				}
				if latest == nil {
					continue
				}
				identityChanged := latest.DiscontinuitySequence != incoming.DiscontinuitySequence
				if latest.SourceURI != "" && incoming.URI != "" && sourceURIIdentity(latest.SourceURI) != sourceURIIdentity(incoming.URI) {
					identityChanged = true
				}
				if latest.ProgramDateTime != nil && incoming.ProgramTime != nil && !latest.ProgramDateTime.Equal(*incoming.ProgramTime) {
					identityChanged = true
				}
				if identityChanged {
					sequenceReset = true
					break
				}
			}
		}
		if sequenceReset {
			gapCandidates = append(gapCandidates, m.finalizePendingEpochExcept(r, t, t.SourceEpoch, "source sequence reset before pending media was captured", protectedByEpoch[t.SourceEpoch])...)
			if t.SourceEpoch == ^uint64(0) {
				return errors.New("source sequence epoch overflow")
			}
			t.SourceEpoch++
			t.HasLastObservedSequence = false
			t.GapResolutionCursor = nil
		}
		epoch := t.SourceEpoch
		observedEpoch = epoch
		if err := configureLivePresentationEpoch(t, epoch, playlist); err != nil {
			return err
		}
		for _, seg := range playlist.Segments {
			if seg.Gap {
				gapCandidates = append(gapCandidates, canonicalGapCandidate{
					trackID: t.ID, sourceEpoch: epoch, discontinuitySequence: seg.DiscontinuitySequence,
					fromSequence: seg.Sequence, toSequence: seg.Sequence, reason: "source manifest marked segment as a gap",
					annotation: &liveGapAnnotation{duration: seg.Duration, programDateTime: cloneLiveTime(seg.ProgramTime), discontinuity: seg.Discontinuity},
				})
			}
		}
		gapCursorSequence := t.LastObservedSequence
		gapCursorDS, knownGapCursor := lastObservedDiscontinuitySequence(t, epoch, gapCursorSequence)
		hasGapCursor := t.HasLastObservedSequence
		if cursor := t.GapResolutionCursor; cursor != nil && cursor.SourceEpoch == epoch {
			gapCursorSequence = cursor.Sequence
			gapCursorDS = cursor.DiscontinuitySequence
			knownGapCursor = true
			hasGapCursor = true
		}
		if from, to, missing := sequenceAdvanceGapBounds(hasGapCursor, gapCursorSequence, minSeq); missing && knownGapCursor && len(playlist.Segments) > 0 && playlist.Segments[0].DiscontinuitySequence == gapCursorDS {
			gapCandidates = append(gapCandidates, canonicalGapCandidate{
				trackID: t.ID, sourceEpoch: epoch, discontinuitySequence: gapCursorDS,
				fromSequence: from, toSequence: to,
				reason: "sequence advanced past uncaptured media",
			})
		}
		for i := 1; i < len(playlist.Segments); i++ {
			previous, next := playlist.Segments[i-1], playlist.Segments[i]
			prevSeq := previous.Sequence
			if previous.DiscontinuitySequence == next.DiscontinuitySequence && prevSeq < ^uint64(0) && next.Sequence > prevSeq && next.Sequence-prevSeq > 1 {
				candidate := canonicalGapCandidate{
					trackID: t.ID, sourceEpoch: epoch, discontinuitySequence: next.DiscontinuitySequence,
					fromSequence: prevSeq + 1, toSequence: next.Sequence - 1,
					reason: "sequence skipped in manifest",
				}
				if resumed, ok := resumeGapCandidateFromCursor(candidate, t.GapResolutionCursor); ok {
					gapCandidates = append(gapCandidates, resumed)
				}
			}
		}
		present := map[segmentTaskKey]bool{}
		for _, seg := range playlist.Segments {
			present[segmentTaskKey{epoch: epoch, discontinuitySequence: seg.DiscontinuitySequence, sequence: seg.Sequence}] = true
		}
		maxByDS := map[uint64]uint64{}
		for _, seg := range playlist.Segments {
			if prior, ok := maxByDS[seg.DiscontinuitySequence]; !ok || seg.Sequence > prior {
				maxByDS[seg.DiscontinuitySequence] = seg.Sequence
			}
		}
		pending := t.PendingSegments[:0]
		for _, item := range t.PendingSegments {
			if item.SourceEpoch != epoch {
				pending = append(pending, item)
				continue
			}
			key := segmentTaskKey{epoch: item.SourceEpoch, discontinuitySequence: item.DiscontinuitySequence, sequence: item.Sequence}
			captured := capturedSequenceSetDS(t, epoch, item.DiscontinuitySequence)
			if captured[item.Sequence] {
				if protectedByEpoch[epoch][key] {
					pending = append(pending, item)
				}
				continue
			}
			if !present[key] && maxByDS[item.DiscontinuitySequence] > item.Sequence {
				if protectedByEpoch[epoch][key] {
					// A scheduler-owned task already has a source URI and remains
					// eligible for its bounded live fetch attempts even after it
					// slides out of the playlist. Do not turn scheduler backlog
					// into a canonical gap before that work is resolved.
					pending = append(pending, item)
					continue
				}
				gapCandidates = append(gapCandidates, canonicalGapCandidate{
					trackID: t.ID, sourceEpoch: epoch, discontinuitySequence: item.DiscontinuitySequence,
					fromSequence: item.Sequence, toSequence: item.Sequence,
					reason: "media left the live window after retries",
				})
				pending = append(pending, item)
				continue
			}
			pending = append(pending, item)
		}
		t.PendingSegments = pending
		for _, source := range playlist.Segments {
			if source.Gap || capturedSequenceSetDS(t, epoch, source.DiscontinuitySequence)[source.Sequence] || gapCoversCoordinate(r, t.ID, epoch, source.DiscontinuitySequence, source.Sequence) {
				continue
			}
			ordinal, discSequence, boundary, assigned := livePresentationForCoordinate(t, epoch, source.DiscontinuitySequence, source.Sequence, source.Discontinuity)
			if !assigned {
				continue
			}
			found := false
			for i := range t.PendingSegments {
				item := &t.PendingSegments[i]
				if item.SourceEpoch != epoch || item.DiscontinuitySequence != source.DiscontinuitySequence || item.Sequence != source.Sequence {
					continue
				}
				item.LivePresentationOrdinal = ordinal
				item.LiveDiscontinuity = boundary
				item.LiveDiscontinuitySequence = discSequence
				item.Duration = source.Duration
				item.ProgramDateTime = cloneLiveTime(source.ProgramTime)
				if source.Init != nil {
					item.InitSegmentID = initSegmentID(*source.Init, epoch, source.DiscontinuitySequence)
				}
				found = true
				break
			}
			if !found {
				item := domain.PendingSequence{
					SourceEpoch: epoch, DiscontinuitySequence: source.DiscontinuitySequence,
					Sequence: source.Sequence, LivePresentationOrdinal: ordinal,
					LiveDiscontinuity: boundary, LiveDiscontinuitySequence: discSequence,
					Duration: source.Duration, ProgramDateTime: cloneLiveTime(source.ProgramTime),
				}
				if source.Init != nil {
					item.InitSegmentID = initSegmentID(*source.Init, epoch, source.DiscontinuitySequence)
				}
				t.PendingSegments = append(t.PendingSegments, item)
			}
		}
		if epoch == 0 {
			legacyPending := make([]uint64, 0, len(t.PendingSequences))
			for _, seq := range t.PendingSequences {
				captured := capturedSequenceSetDS(t, epoch, 0)
				key := segmentTaskKey{epoch: epoch, sequence: seq}
				if captured[seq] {
					if protectedByEpoch[epoch][key] {
						legacyPending = append(legacyPending, seq)
					}
					continue
				}
				if !present[key] && maxByDS[0] > seq {
					if protectedByEpoch[epoch][key] {
						legacyPending = append(legacyPending, seq)
						continue
					}
					gapCandidates = append(gapCandidates, canonicalGapCandidate{
						trackID: t.ID, sourceEpoch: epoch, discontinuitySequence: 0,
						fromSequence: seq, toSequence: seq,
						reason: "media left the live window after retries",
					})
					legacyPending = append(legacyPending, seq)
					continue
				}
				legacyPending = append(legacyPending, seq)
			}
			t.PendingSequences = legacyPending
		}
		if !t.HasLastObservedSequence || maxSeq > t.LastObservedSequence {
			t.LastObservedSequence = maxSeq
		}
		t.HasLastObservedSequence = true
		t.GapResolutionCursor = &domain.GapResolutionCursor{
			SourceEpoch: epoch, DiscontinuitySequence: maxDiscontinuitySequence, Sequence: maxSeq,
		}
		return nil
	}(); err != nil {
		return false, err
	}
	if isShardedRecording(r) {
		pruneShardedRuntimeTail(r)
	}
	e.mu.Lock()
	if e.deleted || e.mediaGeneration != generation {
		e.mu.Unlock()
		return false, nil
	}
	asyncCommit := scheduler != nil && !scheduler.directMode
	if asyncCommit {
		e.mu.Unlock()
		// Candidate checks and any gap publication share the canonical fence
		// with media writes. The playlist observation alone never establishes
		// that a V2 coordinate is absent from the archive.
		if err := m.withCanonicalCommit(e, func() error {
			deferred, err := m.commitGapCandidates(r, gapCandidates)
			if err != nil {
				return err
			}
			deferGapResolutionCursor(r, deferred)
			if !isShardedRecording(r) {
				if err := applyLegacyGapRevisions(baseGapRevision, r); err != nil {
					return err
				}
			}
			if isShardedRecording(r) {
				// Live media jobs may publish higher presentation ordinals as soon
				// as this observation returns to discovery. Publish any newly
				// reserved gap slots first so the live index never sees a hole.
				return m.appendShardedGapsSince(r.ID, priorGaps, r.Gaps, r)
			}
			return nil
		}); err != nil {
			return false, newStorageStageError("persist live gap reservations", err)
		}
		// Publish only the in-memory observation before discovery. The queued
		// writer persists the latest root projection after any earlier segment
		// commit, keeping the network poller independent from filesystem latency.
		e.mu.Lock()
		if e.deleted || e.mediaGeneration != generation {
			e.mu.Unlock()
			return false, nil
		}
		e.recording = r
		e.mu.Unlock()
		e.persistMu.Unlock()
		persistLocked = false
		m.refreshLivePlaybackObservation(e, r, playlist.Segments, observedEpoch)
		if err := scheduler.queueRecordingCommit(priorGaps); err != nil {
			return false, err
		}
		return true, nil
	}
	e.mu.Unlock()
	if err := m.withCanonicalCommit(e, func() error {
		deferred, err := m.commitGapCandidates(r, gapCandidates)
		if err != nil {
			return err
		}
		deferGapResolutionCursor(r, deferred)
		if !isShardedRecording(r) {
			if err := applyLegacyGapRevisions(baseGapRevision, r); err != nil {
				return err
			}
		}
		if isShardedRecording(r) {
			if err := m.appendShardedGapsSince(r.ID, priorGaps, r.Gaps, r); err != nil {
				return newStorageStageError("persist sharded gaps", err)
			}
		}
		if err := m.saveRecordingHeader(r); err != nil {
			return newStorageStageError("recording root commit", err)
		}
		if isShardedRecording(r) {
			if err := m.refreshShardedHeader(r); err != nil {
				return newStorageStageError("refresh sharded root summary", err)
			}
		}
		e.mu.Lock()
		defer e.mu.Unlock()
		if e.deleted || e.mediaGeneration != generation {
			return errStaleMediaGeneration
		}
		e.recording = r
		return nil
	}); err != nil {
		if errors.Is(err, errStaleMediaGeneration) {
			return false, nil
		}
		return false, fmt.Errorf("recording metadata persistence failed: %w", err)
	}
	m.refreshLivePlaybackObservation(e, r, playlist.Segments, observedEpoch)
	return true, nil
}

func (m *Manager) updateAtMediaGeneration(e *entry, generation uint64, fn func(*domain.Recording) error) (bool, error) {
	e.persistMu.Lock()
	defer e.persistMu.Unlock()
	var updated bool
	err := m.withCanonicalCommit(e, func() error {
		var err error
		updated, err = m.updateAtMediaGenerationWithinAuthorizedCommit(e, generation, fn)
		return err
	})
	return updated, err
}

// updateAtMediaGenerationWithinAuthorizedCommit is the generation-aware
// root mutation path for callers that already hold e.persistMu and the Host
// canonical commit fence.
func (m *Manager) updateAtMediaGenerationWithinAuthorizedCommit(e *entry, generation uint64, fn func(*domain.Recording) error) (bool, error) {
	e.mu.Lock()
	if e.deleted || e.mediaGeneration != generation {
		e.mu.Unlock()
		return false, nil
	}
	next := clone(e.recording)
	base := clone(e.recording)
	e.mu.Unlock()
	if next == nil {
		e.mu.Lock()
		if e.terminalErr == nil {
			e.terminalErr = errors.New("recording state persistence failed")
		}
		e.mu.Unlock()
		return false, errors.New("recording state could not be copied")
	}
	if err := fn(next); err != nil {
		return false, err
	}
	if isShardedRecording(next) {
		pruneShardedRuntimeTail(next)
		if err := m.appendShardedGapsSince(next.ID, base.Gaps, next.Gaps, next); err != nil {
			return false, newStorageStageError("persist sharded gaps", err)
		}
	} else if err := applyLegacyGapRevisions(base, next); err != nil {
		return false, err
	}
	if err := m.saveRecordingHeader(next); err != nil {
		return false, newStorageStageError("recording root commit", err)
	}
	if isShardedRecording(next) {
		if err := m.refreshShardedHeader(next); err != nil {
			return false, newStorageStageError("refresh sharded root summary", err)
		}
	}
	e.mu.Lock()
	if e.deleted || e.mediaGeneration != generation {
		e.mu.Unlock()
		return false, nil
	}
	e.recording = next
	e.mu.Unlock()
	return true, nil
}

// sourceURIIdentity compares the stable resource portion of a media URI.
// Query strings and fragments are omitted because adapters commonly refresh
// signed fetch parameters while the same segment remains in a sliding window.
// The original complete URI is still retained for fetching and provenance.
func sourceURIIdentity(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Hostname() == "" {
		return raw
	}
	scheme := strings.ToLower(u.Scheme)
	host := strings.ToLower(u.Hostname())
	port := u.Port()
	if (scheme == "http" && port == "80") || (scheme == "https" && port == "443") {
		port = ""
	}
	if strings.Contains(host, ":") {
		host = "[" + host + "]"
	}
	if port != "" {
		host += ":" + port
	}
	if u.User != nil {
		host = u.User.String() + "@" + host
	}
	return scheme + "://" + host + u.EscapedPath()
}

func (m *Manager) acquireInit(ctx context.Context, e *entry, source hls.Map, epoch, discontinuitySequence uint64, media adapterproto.MediaSource) (string, error) {
	return m.acquireInitUsing(ctx, e, source, epoch, discontinuitySequence, media, m.downloadObject)
}

func (m *Manager) acquireInitOnce(ctx context.Context, e *entry, source hls.Map, epoch, discontinuitySequence uint64, media adapterproto.MediaSource, expectedGeneration uint64) (string, error) {
	download := func(ctx context.Context, uri string, byteRange *domain.ByteRange, recordingID, relative string, media adapterproto.MediaSource) (storage.PayloadResult, error) {
		return m.downloadObjectOnceAtGeneration(ctx, uri, byteRange, recordingID, relative, media, e, expectedGeneration)
	}
	return m.acquireInitUsing(ctx, e, source, epoch, discontinuitySequence, media, download)
}

func (m *Manager) acquireInitUsing(ctx context.Context, e *entry, source hls.Map, epoch, discontinuitySequence uint64, media adapterproto.MediaSource, download func(context.Context, string, *domain.ByteRange, string, string, adapterproto.MediaSource) (storage.PayloadResult, error)) (string, error) {
	key := initIdentity(source, epoch, discontinuitySequence)
	digest := sha256.Sum256([]byte(key))
	id := "init-" + hex.EncodeToString(digest[:8])
	var existing *domain.Segment
	e.mu.Lock()
	for i := range e.recording.Tracks["main"].InitSegments {
		if e.recording.Tracks["main"].InitSegments[i].ID == id {
			s := e.recording.Tracks["main"].InitSegments[i]
			existing = &s
			break
		}
	}
	recordingID := e.recording.ID
	e.mu.Unlock()
	if existing != nil {
		return id, nil
	}
	relative := "tracks/main/" + id + extensionFor(source.URI)
	result, err := download(ctx, source.URI, source.ByteRange, recordingID, relative, media)
	if err != nil {
		return "", fmt.Errorf("init segment download: %w", err)
	}
	asset := domain.Segment{ID: id, TrackID: "main", SourceEpoch: epoch, DiscontinuitySequence: discontinuitySequence, SourceURI: source.URI, ByteRange: cloneRange(source.ByteRange), StoragePath: relative, PayloadSize: result.Size, SHA256: result.SHA256, IsInit: true}
	err = m.withCanonicalMutation(e, func() error {
		if err := m.store.SaveSidecar(recordingID, relative, asset); err != nil {
			return err
		}
		return m.updateWithinAuthorizedCommit(e, func(r *domain.Recording) error {
			t := r.Tracks["main"]
			for _, old := range t.InitSegments {
				if old.ID == id {
					return nil
				}
			}
			t.InitSegments = append(t.InitSegments, asset)
			return nil
		})
	})
	if err != nil {
		return "", err
	}
	return id, nil
}

func (m *Manager) acquireMedia(ctx context.Context, e *entry, source hls.MediaSegment, epoch, ordinal uint64, initID string, firstInEpoch bool, media adapterproto.MediaSource) (domain.Segment, error) {
	return m.acquireMediaUsing(ctx, e, source, epoch, ordinal, initID, firstInEpoch, media, m.downloadObject)
}

func (m *Manager) acquireMediaOnce(ctx context.Context, e *entry, source hls.MediaSegment, epoch, ordinal uint64, initID string, firstInEpoch bool, media adapterproto.MediaSource, expectedGeneration uint64) (domain.Segment, error) {
	download := func(ctx context.Context, uri string, byteRange *domain.ByteRange, recordingID, relative string, media adapterproto.MediaSource) (storage.PayloadResult, error) {
		return m.downloadObjectOnceAtGeneration(ctx, uri, byteRange, recordingID, relative, media, e, expectedGeneration)
	}
	return m.acquireMediaUsing(ctx, e, source, epoch, ordinal, initID, firstInEpoch, media, download)
}

// acquireMediaBuffered fetches source bytes into the bounded volatile ingest
// buffer. It deliberately performs no archive write; the scheduler submits
// the completed payload to the independent storage writer.
func (m *Manager) acquireMediaBuffered(ctx context.Context, e *entry, source hls.MediaSegment, epoch, ordinal uint64, initID string, media adapterproto.MediaSource, expectedGeneration uint64) (domain.Segment, *storage.IngestPayload, error) {
	recordingID := recordingID(e)
	payload, err := m.downloadObjectBufferedOnceAtGenerationScope(ctx, source.URI, source.ByteRange, recordingID, media, e, expectedGeneration, adapterproto.RequestScopeMedia)
	if err != nil {
		return domain.Segment{}, nil, err
	}
	return makeArchiveSegment(source, epoch, ordinal, initID, payload.Result()), payload, nil
}

func makeArchiveSegment(source hls.MediaSegment, epoch, ordinal uint64, initID string, result storage.PayloadResult) domain.Segment {
	relative := fmt.Sprintf("tracks/main/%020d%s", ordinal, extensionFor(source.URI))
	return domain.Segment{
		ID: fmt.Sprintf("seg-%020d", ordinal), TrackID: "main", Sequence: source.Sequence,
		SourceEpoch: epoch, DiscontinuitySequence: source.DiscontinuitySequence,
		ArchiveOrdinal: ordinal, SourceURI: source.URI, Duration: source.Duration,
		ProgramDateTime: source.ProgramTime, InitSegmentID: initID,
		ByteRange: cloneRange(source.ByteRange), Discontinuity: source.Discontinuity,
		StoragePath: relative, PayloadSize: result.Size, SHA256: result.SHA256,
	}
}

func (m *Manager) downloadObjectBufferedOnceAtGeneration(ctx context.Context, uri string, byteRange *domain.ByteRange, recordingID string, media adapterproto.MediaSource, e *entry, expectedGeneration uint64) (*storage.IngestPayload, error) {
	return m.downloadObjectBufferedOnceAtGenerationScope(ctx, uri, byteRange, recordingID, media, e, expectedGeneration, adapterproto.RequestScopeMedia)
}

func (m *Manager) downloadObjectBufferedOnceAtGenerationScope(ctx context.Context, uri string, byteRange *domain.ByteRange, recordingID string, media adapterproto.MediaSource, e *entry, expectedGeneration uint64, scope adapterproto.ResourceRequestScope) (*storage.IngestPayload, error) {
	maxPayloadBytes := m.ingest.Options().MaxPayloadBytes
	response, expectedSize, err := m.openObjectResponseAtGenerationScope(ctx, uri, byteRange, media, e, expectedGeneration, scope)
	if err != nil {
		return nil, err
	}
	reservationHint := response.ContentLength
	if byteRange != nil {
		reservationHint = expectedSize
	}
	reader, finishProgress := trackAcquisitionBody(ctx, recordingID, response.Body, reservationHint)
	defer finishProgress()
	payload, readErr := m.ingest.ReadPayload(ctx, recordingID, reader, maxPayloadBytes, expectedSize, reservationHint)
	_ = response.Body.Close()
	if readErr != nil {
		if errors.Is(readErr, context.Canceled) || errors.Is(readErr, context.DeadlineExceeded) {
			return nil, readErr
		}
		retryable := !errors.Is(readErr, storage.ErrIngestTooLarge) && !errors.Is(readErr, storage.ErrIngestClosed)
		return nil, newFetchErrorCause("segment", 0, retryable, false, readErr)
	}
	return payload, nil
}

func (m *Manager) openObjectResponseAtGenerationScope(ctx context.Context, uri string, byteRange *domain.ByteRange, media adapterproto.MediaSource, e *entry, expectedGeneration uint64, scope adapterproto.ResourceRequestScope) (*http.Response, int64, error) {
	maxPayloadBytes := m.ingest.Options().MaxPayloadBytes
	if byteRange != nil && (byteRange.Length == 0 || byteRange.Length > uint64(maxPayloadBytes) || byteRange.Offset > ^uint64(0)-byteRange.Length) {
		return nil, -1, newFetchError("segment", 0, false, false)
	}
	requestURL, err := m.transformedRequestURL(ctx, media, media.ManifestURL, uri, scope)
	if err != nil {
		return nil, -1, newFetchError("segment", 0, false, false)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, requestURL, nil)
	if err != nil {
		return nil, -1, newFetchError("segment", 0, false, false)
	}
	if byteRange != nil {
		end := byteRange.Offset + byteRange.Length - 1
		request.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", byteRange.Offset, end))
	}
	response, err := doMediaRequestAtGeneration(m.client, request, media.Headers, media.ManifestURL, media.RequestPolicy, e, expectedGeneration, m.fetchBoundaryHook)
	if err != nil {
		if errors.Is(err, errStaleMediaGeneration) {
			return nil, -1, errStaleMediaGeneration
		}
		return nil, -1, newFetchErrorCause("segment", 0, true, false, err)
	}
	expectedStatus := http.StatusOK
	expectedSize := int64(-1)
	if byteRange != nil {
		expectedStatus = http.StatusPartialContent
		expectedSize = int64(byteRange.Length)
	}
	if response.StatusCode != expectedStatus {
		status := response.StatusCode
		response.Body.Close()
		return nil, -1, newFetchError("segment", status, isRetryableStatus(status), true)
	}
	if hasNonIdentityContentEncoding(response.Header) {
		response.Body.Close()
		return nil, -1, newFetchError("segment", 0, false, false)
	}
	if byteRange != nil {
		if err = validateContentRange(response.Header.Get("Content-Range"), *byteRange); err != nil {
			response.Body.Close()
			return nil, -1, newFetchError("segment", response.StatusCode, false, false)
		}
	}
	if response.ContentLength > maxPayloadBytes {
		response.Body.Close()
		return nil, -1, newFetchError("segment", 0, false, false)
	}
	if byteRange != nil && response.ContentLength >= 0 && response.ContentLength != expectedSize {
		response.Body.Close()
		return nil, -1, newFetchError("segment", 0, false, false)
	}
	return response, expectedSize, nil
}

func (m *Manager) downloadHistoricalToSpool(ctx context.Context, source hls.MediaSegment, media adapterproto.MediaSource, e *entry, generation uint64, spool *historicalPayloadSpool) error {
	response, expectedSize, err := m.openObjectResponseAtGenerationScope(ctx, source.URI, source.ByteRange, media, e, generation, adapterproto.RequestScopeMedia)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if expectedSize < 0 && response.ContentLength >= 0 {
		expectedSize = response.ContentLength
	}
	reader, finishProgress := trackAcquisitionBody(ctx, recordingID(e), response.Body, expectedSize)
	defer finishProgress()
	err = spool.write(reader, m.ingest.Options().MaxPayloadBytes, expectedSize)
	if err != nil {
		if errors.Is(err, errHistoricalScratch) {
			return errHistoricalScratch
		}
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		retryable := !errors.Is(err, storage.ErrIngestTooLarge) && !errors.Is(err, storage.ErrIngestClosed)
		return newFetchError("segment", 0, retryable, false)
	}
	return nil
}

func (m *Manager) acquireMediaUsing(ctx context.Context, e *entry, source hls.MediaSegment, epoch, ordinal uint64, initID string, firstInEpoch bool, media adapterproto.MediaSource, download func(context.Context, string, *domain.ByteRange, string, string, adapterproto.MediaSource) (storage.PayloadResult, error)) (domain.Segment, error) {
	recordingID := recordingID(e)
	relative := fmt.Sprintf("tracks/main/%020d%s", ordinal, extensionFor(source.URI))
	result, err := download(ctx, source.URI, source.ByteRange, recordingID, relative, media)
	if err != nil {
		return domain.Segment{}, err
	}
	segment := domain.Segment{ID: fmt.Sprintf("seg-%020d", ordinal), TrackID: "main", Sequence: source.Sequence, SourceEpoch: epoch, DiscontinuitySequence: source.DiscontinuitySequence, ArchiveOrdinal: ordinal, SourceURI: source.URI, Duration: source.Duration, ProgramDateTime: source.ProgramTime, InitSegmentID: initID, ByteRange: cloneRange(source.ByteRange), Discontinuity: source.Discontinuity || firstInEpoch, StoragePath: relative, PayloadSize: result.Size, SHA256: result.SHA256}
	return segment, nil
}

func (m *Manager) downloadObject(ctx context.Context, uri string, byteRange *domain.ByteRange, recordingID, relative string, media adapterproto.MediaSource) (storage.PayloadResult, error) {
	return m.downloadObjectAttempts(ctx, uri, byteRange, recordingID, relative, media, segmentAttempts)
}

func (m *Manager) downloadObjectOnce(ctx context.Context, uri string, byteRange *domain.ByteRange, recordingID, relative string, media adapterproto.MediaSource) (storage.PayloadResult, error) {
	return m.downloadObjectAttempts(ctx, uri, byteRange, recordingID, relative, media, 1)
}

func (m *Manager) downloadObjectOnceAtGeneration(ctx context.Context, uri string, byteRange *domain.ByteRange, recordingID, relative string, media adapterproto.MediaSource, e *entry, expectedGeneration uint64) (storage.PayloadResult, error) {
	return m.downloadObjectAttemptsAtGeneration(ctx, uri, byteRange, recordingID, relative, media, 1, e, expectedGeneration)
}

func (m *Manager) downloadObjectAttempts(ctx context.Context, uri string, byteRange *domain.ByteRange, recordingID, relative string, media adapterproto.MediaSource, attempts int) (storage.PayloadResult, error) {
	return m.downloadObjectAttemptsInternal(ctx, uri, byteRange, recordingID, relative, media, attempts, nil, 0)
}

func (m *Manager) downloadObjectAttemptsAtGeneration(ctx context.Context, uri string, byteRange *domain.ByteRange, recordingID, relative string, media adapterproto.MediaSource, attempts int, e *entry, expectedGeneration uint64) (storage.PayloadResult, error) {
	return m.downloadObjectAttemptsInternal(ctx, uri, byteRange, recordingID, relative, media, attempts, e, expectedGeneration)
}

func (m *Manager) downloadObjectAttemptsInternal(ctx context.Context, uri string, byteRange *domain.ByteRange, recordingID, relative string, media adapterproto.MediaSource, attempts int, generationEntry *entry, expectedGeneration uint64) (storage.PayloadResult, error) {
	// This legacy helper streams a network response directly into the canonical
	// payload path. A fenced Engine must use the scheduler's bounded RAM ingest
	// callback instead, where network reads finish before the commit fence is
	// acquired and the payload/sidecar/root publication is one guarded unit.
	if m.canonicalFenceConfigured() {
		return storage.PayloadResult{}, ErrDirectPersistRequiresQueue
	}
	maxPayloadBytes := m.ingest.Options().MaxPayloadBytes
	if byteRange != nil && (byteRange.Length == 0 || byteRange.Length > uint64(maxPayloadBytes) || byteRange.Offset > ^uint64(0)-byteRange.Length) {
		return storage.PayloadResult{}, fmt.Errorf("byte range is invalid or exceeds the %d byte payload limit", maxPayloadBytes)
	}
	var last *FetchError
	for attempt := 0; attempt < attempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return storage.PayloadResult{}, err
		}
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, uri, nil)
		if err != nil {
			return storage.PayloadResult{}, newFetchError("segment", 0, false, false)
		}
		if byteRange != nil {
			end := byteRange.Offset + byteRange.Length - 1
			request.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", byteRange.Offset, end))
		}
		var response *http.Response
		if generationEntry != nil {
			response, err = doMediaRequestAtGeneration(m.client, request, media.Headers, media.ManifestURL, media.RequestPolicy, generationEntry, expectedGeneration, m.fetchBoundaryHook)
		} else {
			response, err = doMediaRequest(m.client, request, media.Headers, media.ManifestURL, media.RequestPolicy)
		}
		if err == nil {
			expected := http.StatusOK
			if byteRange != nil {
				expected = http.StatusPartialContent
			}
			if response.StatusCode != expected {
				status := response.StatusCode
				response.Body.Close()
				last = newFetchError("segment", status, isRetryableStatus(status), true)
			} else if hasNonIdentityContentEncoding(response.Header) {
				response.Body.Close()
				last = newFetchError("segment", 0, false, false)
			} else if byteRange != nil {
				if err = validateContentRange(response.Header.Get("Content-Range"), *byteRange); err != nil {
					response.Body.Close()
					last = newFetchError("segment", response.StatusCode, false, false)
				} else {
					var result storage.PayloadResult
					tracked := &responseBodyReadTracker{reader: response.Body}
					result, err = m.store.SavePayloadExact(recordingID, relative, tracked, maxPayloadBytes, int64(byteRange.Length))
					response.Body.Close()
					if err == nil {
						return result, nil
					}
					last = newFetchErrorCause("segment", 0, tracked.err != nil || errors.Is(err, storage.ErrPayloadSizeMismatch), false, tracked.err)
				}
			} else {
				var result storage.PayloadResult
				tracked := &responseBodyReadTracker{reader: response.Body}
				result, err = m.store.SavePayload(recordingID, relative, tracked, maxPayloadBytes)
				response.Body.Close()
				if err == nil {
					return result, nil
				}
				last = newFetchErrorCause("segment", 0, tracked.err != nil, false, tracked.err)
			}
		} else {
			if errors.Is(err, errStaleMediaGeneration) {
				return storage.PayloadResult{}, errStaleMediaGeneration
			}
			last = newFetchError("segment", 0, true, false)
		}
		if last != nil && last.Retryable && attempt+1 < attempts {
			if err = retryWait(ctx, attempt); err != nil {
				return storage.PayloadResult{}, err
			}
		} else {
			break
		}
	}
	if last == nil {
		last = newFetchError("segment", 0, false, false)
	}
	return storage.PayloadResult{}, last
}

type responseBodyReadTracker struct {
	reader io.Reader
	err    error
}

func (r *responseBodyReadTracker) Read(p []byte) (int, error) {
	n, err := r.reader.Read(p)
	if err != nil && !errors.Is(err, io.EOF) {
		r.err = err
	}
	return n, err
}

func (m *Manager) runWorker(ctx context.Context, e *entry, media adapterproto.MediaSource) {
	var resumeReady *handoverOperation
	for {
		paused := m.runWorkerCycle(ctx, e, media, resumeReady)
		resumeReady = nil
		if !paused {
			return
		}
		e.mu.Lock()
		op := e.handover
		e.mu.Unlock()
		if op == nil {
			// A timed out pause may have been canceled at the boundary after the
			// scheduler was closed. Start a fresh scheduler under the old owner.
			media, _ = currentMediaVersion(e)
			continue
		}
		resume := false
		for !resume {
			select {
			case <-op.resume:
				resume = true
			case <-op.complete:
				return
			case <-ctx.Done():
				e.mu.Lock()
				switch op.state {
				case handoverCompleted:
					e.mu.Unlock()
					return
				case handoverResuming:
					// ResumeHandover already published a current owner and signal.
				default:
					op.state = handoverResuming
					if e.handover == op {
						e.handover = nil
					}
					op.resumeOnce.Do(func() { close(op.resume) })
				}
				e.mu.Unlock()
				resume = true
			}
		}
		e.mu.Lock()
		if e.handover == op && op.state == handoverResuming {
			e.handover = nil
		}
		e.mu.Unlock()
		// ResumeHandover waits until runWorkerCycle has installed a fresh
		// scheduler. That makes a subsequent pause safe immediately after
		// ResumeHandover returns instead of racing scheduler reconstruction.
		m.releaseHandoverRecoveryGate(e, op)
		media, _ = currentMediaVersion(e)
		resumeReady = op
	}
}

// captureObservers keeps adapter metadata and timed events independent of
// how the source supplies media. Stop joins all observers before finalizing.
func (m *Manager) captureObservers(ctx context.Context, e *entry) (start, stop func()) {
	var observerCancel context.CancelFunc
	var observerDone []chan struct{}
	startMetadata := func() {
		if observerCancel != nil {
			return
		}
		_, metadataEnabled := m.resolver.(MetadataPreparer)
		_, timedEventsEnabled := m.resolver.(TimedEventPreparer)
		if !metadataEnabled && !timedEventsEnabled {
			return
		}
		observerCtx, cancel := context.WithCancel(ctx)
		e.mu.Lock()
		if e.handover != nil {
			e.mu.Unlock()
			cancel()
			return
		}
		observerCancel = cancel
		e.observerCancel = cancel
		e.openObserverCommitAdmission()
		e.mu.Unlock()
		if metadataEnabled {
			done := make(chan struct{})
			observerDone = append(observerDone, done)
			go func() { defer close(done); m.runMetadataMonitor(observerCtx, e) }()
		}
		if timedEventsEnabled {
			done := make(chan struct{})
			observerDone = append(observerDone, done)
			go func() { defer close(done); m.runTimedEventMonitor(observerCtx, e) }()
		}
	}
	stopMetadata := func() {
		if observerCancel == nil {
			return
		}
		observerCancel()
		for _, done := range observerDone {
			<-done
		}
		e.mu.Lock()
		e.observerCancel = nil
		e.mu.Unlock()
		observerCancel = nil
		observerDone = nil
	}
	return startMetadata, stopMetadata
}

// runWorkerCycle runs one fresh scheduler lifetime. A true result means the
// worker has drained and closed that scheduler for a handover and must remain
// parked until Manager explicitly resumes or completes it.
func (m *Manager) runWorkerCycle(ctx context.Context, e *entry, media adapterproto.MediaSource, resumeReady *handoverOperation) (paused bool) {
	scheduler, schedulerErr := newSegmentScheduler(ctx, m, e)
	if schedulerErr != nil {
		completeHandoverResume(e, resumeReady, schedulerErr)
		m.fail(e, schedulerErr)
		return false
	}
	completeHandoverResume(e, resumeReady, nil)
	if e.stopWasRequested() {
		scheduler.closeLiveAdmission()
	}
	defer func() {
		if closeErr := scheduler.close(); closeErr != nil {
			m.fail(e, closeErr)
			return
		}
		if ctx.Err() == nil && !e.stopWasRequested() {
			return
		}
		if err := m.update(e, func(r *domain.Recording) error {
			if r.State == domain.StateRecording {
				if err := m.finalizePending(r, "recording stopped before pending media could be captured"); err != nil {
					return err
				}
				r.State = domain.StateStopped
				now := time.Now().UTC()
				r.StoppedAt = &now
			}
			return nil
		}); err != nil {
			m.recordStorageFailureDiagnostic(e, err)
			m.setTerminalError(e, sanitizedPersistenceError(err))
		}
	}()
	startObservers, stopObservers := m.captureObservers(ctx, e)
	stopAndDrain := func() {
		stopObservers()
		scheduler.closeLiveAdmission()
		_, generation := currentMediaVersion(e)
		scheduler.endList(generation)
		timeout := m.stopDrainTimeout
		if timeout <= 0 {
			timeout = operatorStopDrainTimeout
		}
		drainCtx, cancel := context.WithTimeout(context.Background(), timeout)
		drainErr := scheduler.drain(drainCtx)
		cancel()
		if drainErr != nil && !errors.Is(drainErr, context.DeadlineExceeded) && !errors.Is(drainErr, context.Canceled) {
			m.fail(e, drainErr)
		}
	}
	startObservers()
	// This defer is registered after scheduler cleanup, so the monitor is
	// canceled and joined before acquisition shutdown drains the scheduler.
	defer stopObservers()

	selectedURL := media.ManifestURL
	selectedBaseURL := media.ManifestURL
	selectedScope := adapterproto.RequestScopeManifest
	resetPlaylistRequest := func(source adapterproto.MediaSource) {
		selectedURL = source.ManifestURL
		selectedBaseURL = source.ManifestURL
		selectedScope = adapterproto.RequestScopeManifest
	}
	firstPlaylist := true
	_, manifestGeneration := currentMediaVersion(e)
	refreshCycles := 0
	proactiveRefreshes := 0
	stopSignal := e.stopSignal()
	for ctx.Err() == nil {
		if e.stopWasRequested() {
			stopAndDrain()
			return false
		}
		if paused, pauseErr := m.pauseAtWorkerBoundary(ctx, e, scheduler, stopObservers, startObservers); paused {
			return true
		} else if pauseErr != nil {
			m.fail(e, pauseErr)
			return false
		}
		if !scheduler.beginHandoverSourceAdmission() {
			// Cutoff won the scheduler lock. Re-enter the boundary handler before
			// any proactive source refresh or manifest request can begin.
			continue
		}
		media, generation := currentMediaVersion(e)
		if generation != manifestGeneration {
			resetPlaylistRequest(media)
			firstPlaylist = true
			manifestGeneration = generation
		}
		if due, _ := proactiveRefreshDue(media, time.Now()); due {
			if proactiveRefreshes >= maxRefreshCycles {
				m.fail(e, errors.New("media refresh retry limit reached"))
				return
			}
			refreshed, err := m.refreshMediaForLiveWorker(ctx, e, scheduler, media)
			if e.stopWasRequested() {
				stopAndDrain()
				return false
			}
			if scheduler.handoverCutoffRequested() {
				if paused, pauseErr := m.pauseAtWorkerBoundary(ctx, e, scheduler, stopObservers, startObservers); paused {
					return true
				} else if pauseErr != nil {
					m.fail(e, pauseErr)
					return false
				}
				continue
			}
			if err != nil {
				m.fail(e, errors.New("media source refresh failed"))
				return
			}
			proactiveRefreshes++
			media = refreshed
			resetPlaylistRequest(media)
			firstPlaylist = true
			_, generation = currentMediaVersion(e)
			manifestGeneration = generation
			if stillDue, _ := proactiveRefreshDue(media, time.Now()); stillDue {
				// The adapter did not move the source outside its own refresh
				// window. Do not fetch a manifest it still declares due; retry
				// refresh only, bounded by proactiveRefreshes above.
				continue
			}
			proactiveRefreshes = 0
		} else {
			proactiveRefreshes = 0
		}

		fetchGeneration := generation
		manifestCtx, manifestCancel := context.WithCancel(ctx)
		e.setManifestCancel(manifestCancel)
		if !scheduler.beginHandoverSourceAdmission() {
			e.clearManifestCancel()
			manifestCancel()
			continue
		}
		manifestPayload, requestedManifestURL, err := m.fetchManifestForMedia(manifestCtx, recordingID(e), media, selectedBaseURL, selectedURL, selectedScope)
		e.clearManifestCancel()
		manifestCancel()
		if e.stopWasRequested() {
			if manifestPayload != nil {
				manifestPayload.Release()
			}
			stopAndDrain()
			return false
		}
		if scheduler.handoverCutoffRequested() {
			if manifestPayload != nil {
				manifestPayload.Release()
			}
			if paused, pauseErr := m.pauseAtWorkerBoundary(ctx, e, scheduler, stopObservers, startObservers); paused {
				return true
			} else if pauseErr != nil {
				m.fail(e, pauseErr)
				return false
			}
			continue
		}
		var body []byte
		if manifestPayload != nil {
			body = manifestPayload.Bytes()
		}
		latestMedia, currentGeneration := currentMediaVersion(e)
		if currentGeneration != fetchGeneration {
			if manifestPayload != nil {
				manifestPayload.Release()
			}
			// Another segment worker refreshed the source while this manifest
			// request was in flight. Neither a stale successful body nor its
			// stale fetch error may affect snapshots, discovery, or refresh policy.
			media = latestMedia
			resetPlaylistRequest(media)
			firstPlaylist = true
			manifestGeneration = currentGeneration
			select {
			case <-scheduler.manifestWake:
			default:
			}
			continue
		}
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if m.shouldRefresh(media, err) {
				if refreshCycles >= maxRefreshCycles {
					m.fail(e, errors.New("media refresh retry limit reached"))
					return
				}
				refreshed, refreshErr := m.refreshMediaForLiveWorker(ctx, e, scheduler, media)
				if e.stopWasRequested() {
					stopAndDrain()
					return false
				}
				if scheduler.handoverCutoffRequested() {
					if paused, pauseErr := m.pauseAtWorkerBoundary(ctx, e, scheduler, stopObservers, startObservers); paused {
						return true
					} else if pauseErr != nil {
						m.fail(e, pauseErr)
						return false
					}
					continue
				}
				if refreshErr == nil {
					refreshCycles++
					if due, _ := proactiveRefreshDue(refreshed, time.Now()); due {
						proactiveRefreshes++
					} else {
						proactiveRefreshes = 0
					}
					media = refreshed
					resetPlaylistRequest(media)
					firstPlaylist = true
					_, manifestGeneration = currentMediaVersion(e)
					continue
				}
				m.fail(e, errors.New("media source refresh failed"))
				return
			}
			m.fail(e, err)
			return
		}
		if firstPlaylist && hls.IsMasterPlaylist(body) {
			master, parseErr := hlsParseMaster(body, requestedManifestURL)
			if parseErr != nil {
				if err = scheduler.queueSnapshot(fetchGeneration, "main", requestedManifestURL, manifestPayload, nil); err != nil {
					if ctx.Err() != nil {
						return
					}
					m.fail(e, err)
					return
				}
				body = nil
				m.fail(e, parseErr)
				return
			}
			variant, selectErr := selectVariant(master)
			if selectErr != nil {
				if err = scheduler.queueSnapshot(fetchGeneration, "main", requestedManifestURL, manifestPayload, nil); err != nil {
					if ctx.Err() != nil {
						return
					}
					m.fail(e, err)
					return
				}
				body = nil
				m.fail(e, selectErr)
				return
			}
			if err = scheduler.queueSnapshot(fetchGeneration, "main", requestedManifestURL, manifestPayload, func(r *domain.Recording) error {
				t := r.Tracks["main"]
				if t == nil {
					return errors.New("main track is missing")
				}
				t.Bandwidth = variant.Bandwidth
				return nil
			}); err != nil {
				if ctx.Err() != nil {
					return
				}
				m.fail(e, err)
				return
			}
			body = nil
			selectedBaseURL = requestedManifestURL
			selectedURL = variant.URI
			selectedScope = adapterproto.RequestScopeVariant
			continue
		}
		firstPlaylist = false
		playlist, err := hlsParseMedia(body, requestedManifestURL)
		if err != nil {
			if queueErr := scheduler.queueSnapshot(fetchGeneration, "main", requestedManifestURL, manifestPayload, nil); queueErr != nil {
				if ctx.Err() != nil {
					return
				}
				m.fail(e, queueErr)
				return
			}
			body = nil
			m.fail(e, err)
			return
		}
		if err = scheduler.queueSnapshot(fetchGeneration, "main", requestedManifestURL, manifestPayload, func(r *domain.Recording) error {
			t := r.Tracks["main"]
			if t == nil {
				return errors.New("main track is missing")
			}
			t.SourcePlaylistURL = requestedManifestURL
			return nil
		}); err != nil {
			if ctx.Err() != nil {
				return
			}
			m.fail(e, err)
			return
		}
		// The request helper applied the declared scope transform exactly once,
		// so the persisted source URL is the actual parser base used above.
		body = nil
		done, err := m.processWithSchedulerGeneration(e, ctx, playlist, false, fetchGeneration)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			var trigger *segmentRefreshTrigger
			if errors.As(err, &trigger) {
				if refreshCycles >= maxRefreshCycles {
					if pendingErr := m.markPending(e, trigger.epoch, trigger.discontinuitySequence, trigger.sequence, trigger); pendingErr != nil {
						m.fail(e, pendingErr)
						return
					}
					m.fail(e, errors.New("media refresh retry limit reached"))
					return
				}
				refreshed, refreshErr := m.refreshMediaForLiveWorker(ctx, e, scheduler, media)
				if e.stopWasRequested() {
					stopAndDrain()
					return false
				}
				if scheduler.handoverCutoffRequested() {
					if paused, pauseErr := m.pauseAtWorkerBoundary(ctx, e, scheduler, stopObservers, startObservers); paused {
						return true
					} else if pauseErr != nil {
						m.fail(e, pauseErr)
						return false
					}
					continue
				}
				if refreshErr == nil {
					refreshCycles++
					if due, _ := proactiveRefreshDue(refreshed, time.Now()); due {
						proactiveRefreshes++
					} else {
						proactiveRefreshes = 0
					}
					if pendingErr := m.markPending(e, trigger.epoch, trigger.discontinuitySequence, trigger.sequence, trigger); pendingErr != nil {
						m.fail(e, pendingErr)
						return
					}
					media = refreshed
					resetPlaylistRequest(media)
					firstPlaylist = true
					continue
				}
				if pendingErr := m.markPending(e, trigger.epoch, trigger.discontinuitySequence, trigger.sequence, trigger); pendingErr != nil {
					m.fail(e, pendingErr)
					return
				}
				m.fail(e, errors.New("media source refresh failed"))
				return
			}
			m.fail(e, err)
			return
		}
		recoveryTrigger := false
		e.mu.Lock()
		if !e.recoveryManifestStarted {
			e.recoveryManifestStarted = true
			recoveryTrigger = true
		}
		e.mu.Unlock()
		if !recoveryTrigger {
			for _, segment := range playlist.Segments {
				if segment.Gap {
					recoveryTrigger = true
					break
				}
			}
		}
		if recoveryTrigger {
			m.signalAutomaticArchiveRecovery(recordingID(e))
		}
		if done {
			return
		}
		refreshCycles = 0
		timer := time.NewTimer(pollDelay(playlist.TargetDuration))
		select {
		case <-stopSignal:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			stopAndDrain()
			return false
		case <-ctx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			return
		case <-scheduler.manifestWake:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			continue
		case <-e.handoverWake:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			if paused, pauseErr := m.pauseAtWorkerBoundary(ctx, e, scheduler, stopObservers, startObservers); paused {
				return true
			} else if pauseErr != nil {
				m.fail(e, pauseErr)
				return false
			}
			continue
		case <-timer.C:
		}
	}
	return false
}

func completeHandoverResume(e *entry, op *handoverOperation, err error) {
	if op == nil {
		return
	}
	e.mu.Lock()
	op.resumeErr = err
	e.mu.Unlock()
	op.resumedOnce.Do(func() { close(op.resumed) })
}

// pauseAtWorkerBoundary runs only on the manifest worker goroutine. The
// scheduler cutoff has already stopped new task admission and dispatch; this
// boundary joins source observers and waits only for the accepted drain cohort.
func (m *Manager) pauseAtWorkerBoundary(ctx context.Context, e *entry, scheduler *segmentScheduler, stopObservers, startObservers func()) (bool, error) {
	e.mu.Lock()
	op := e.handover
	if op == nil || op.state != handoverRequested {
		e.mu.Unlock()
		return false, nil
	}
	if op.ctx.Err() != nil {
		op.state = handoverAborted
		e.handover = nil
		e.mu.Unlock()
		scheduler.beginHandoverCutoff()
		scheduler.resumeAfterHandoverAbort()
		startObservers()
		op.resumedOnce.Do(func() { close(op.resumed) })
		return false, nil
	}
	op.state = handoverDraining
	// Metadata polling can replace the canonical in-memory recording pointer
	// while it persists a revision. Capture the identity under the same lock
	// before releasing it for the test barrier and drain operations.
	recordingID := e.recording.ID
	e.mu.Unlock()
	scheduler.beginHandoverCutoff()
	if err := runtimehook.Pause(runtimehook.AfterSourceAdmissionStop, recordingID); err != nil {
		return false, err
	}

	// Joining the source metadata monitor before the scheduler drain guarantees
	// no metadata root/state commit can race the ownership boundary.
	stopObservers()
	if err := runtimehook.Pause(runtimehook.DuringSourceDrain, recordingID); err != nil {
		return false, err
	}
	if err := scheduler.drainForHandover(op.ctx); err != nil {
		if ctx.Err() == nil && op.ctx.Err() != nil {
			scheduler.resumeAfterHandoverAbort()
			e.mu.Lock()
			if e.handover == op {
				op.state = handoverAborted
				e.handover = nil
			}
			e.mu.Unlock()
			startObservers()
			op.resumedOnce.Do(func() { close(op.resumed) })
			return false, nil
		}
		if ctx.Err() != nil {
			scheduler.resumeAfterHandoverAbort()
			e.mu.Lock()
			if e.handover == op {
				op.state = handoverAborted
				e.handover = nil
			}
			e.mu.Unlock()
			op.resumedOnce.Do(func() { close(op.resumed) })
			return false, nil
		}
		return false, err
	}
	// drain proves that there are no accepted fetches, queued payloads,
	// snapshots, or metadata commits left. close can therefore join scheduler
	// goroutines without turning uncommitted tasks into synthetic gaps.
	if err := scheduler.close(); err != nil {
		return false, err
	}
	if err := acquireArchiveRecoveryGate(op.ctx, e); err != nil {
		e.mu.Lock()
		if e.handover == op {
			op.state = handoverAborted
			e.handover = nil
		}
		e.mu.Unlock()
		if op.cancel != nil {
			op.cancel()
		}
		op.resumedOnce.Do(func() { close(op.resumed) })
		if ctx.Err() == nil && op.ctx.Err() == nil {
			return false, err
		}
		// The scheduler is already closed. Returning true with the operation
		// cleared makes runWorker start a fresh source scheduler without waiting
		// for a target or transferring ownership.
		return true, nil
	}
	e.mu.Lock()
	if e.handover != op || e.recording == nil || e.recording.State != domain.StateRecording || !sameOwner(e.ownership, op.expected) {
		e.mu.Unlock()
		releaseArchiveRecoveryGate(e)
		return false, ErrHandoverOwnerMismatch
	}
	op.recoveryGateHeld = true
	snapshot, err := makeHandoverSnapshot(e.recording.ID, *e.ownership, e.adapterID, e.media, e.resource)
	if err != nil {
		e.mu.Unlock()
		m.releaseHandoverRecoveryGate(e, op)
		return false, err
	}
	op.snapshot = snapshot
	op.state = handoverPaused
	op.pausedOnce.Do(func() { close(op.paused) })
	timedOut := false
	if op.ctx.Err() != nil {
		// The caller timed out at the close boundary. Park only long enough for
		// the outer worker loop to rebuild its scheduler under the old owner.
		op.state = handoverResuming
		e.handover = nil
		op.resumeOnce.Do(func() { close(op.resume) })
		timedOut = true
	}
	e.mu.Unlock()
	if timedOut {
		m.releaseHandoverRecoveryGate(e, op)
	}
	return true, nil
}

func (m *Manager) refreshMedia(ctx context.Context, e *entry, current adapterproto.MediaSource) (adapterproto.MediaSource, error) {
	_, generation := currentMediaVersion(e)
	refreshed, _, err := m.refreshMediaAtGeneration(ctx, e, current, generation)
	return refreshed, err
}

// refreshMediaForLiveWorker treats a refresh as source-control I/O: it must
// be admitted before the handover cutoff and is cancelable by that cutoff.
// Unlike a segment response body, a refresh is not part of the accepted media
// drain cohort; the target refreshes again after the source reaches its
// canonical boundary.
func (m *Manager) refreshMediaForLiveWorker(ctx context.Context, e *entry, scheduler *segmentScheduler, current adapterproto.MediaSource) (adapterproto.MediaSource, error) {
	if scheduler == nil || !scheduler.beginHandoverSourceAdmission() {
		return adapterproto.MediaSource{}, context.Canceled
	}
	refreshCtx, cancel := context.WithCancel(ctx)
	e.setManifestCancel(cancel)
	if !scheduler.beginHandoverSourceAdmission() {
		e.clearManifestCancel()
		cancel()
		return adapterproto.MediaSource{}, context.Canceled
	}
	refreshed, err := m.refreshMedia(refreshCtx, e, current)
	e.clearManifestCancel()
	cancel()
	return refreshed, err
}

func (m *Manager) refreshMediaAtGeneration(ctx context.Context, e *entry, current adapterproto.MediaSource, expectedGeneration uint64) (adapterproto.MediaSource, uint64, error) {
	e.mu.Lock()
	if e.refreshGate == nil {
		e.refreshGate = make(chan struct{}, 1)
	}
	gate := e.refreshGate
	e.mu.Unlock()
	select {
	case gate <- struct{}{}:
	case <-ctx.Done():
		return adapterproto.MediaSource{}, 0, ctx.Err()
	}
	defer func() { <-gate }()
	e.mu.Lock()
	if e.mediaGeneration != expectedGeneration {
		latest, generation := cloneMediaSource(e.media), e.mediaGeneration
		e.mu.Unlock()
		return latest, generation, nil
	}
	adapterID, resource := e.adapterID, cloneResourceRef(e.resource)
	e.mu.Unlock()
	var candidate adapterproto.MediaSource
	var commit func() error
	var err error
	if preparer, ok := m.resolver.(RefreshPreparer); ok {
		candidate, commit, err = preparer.PrepareRefresh(ctx, adapterID, resource, cloneMediaSource(current))
	} else if refresher, ok := m.resolver.(Refresher); ok {
		candidate, err = refresher.Refresh(ctx, adapterID, resource, cloneMediaSource(current))
	} else {
		return adapterproto.MediaSource{}, expectedGeneration, errors.New("adapter does not support refresh")
	}
	if err != nil {
		return adapterproto.MediaSource{}, expectedGeneration, errors.New("adapter refresh failed")
	}
	if err = adapterproto.ValidateMediaSource(candidate, []string{"hls"}); err != nil {
		return adapterproto.MediaSource{}, expectedGeneration, errors.New("adapter returned invalid refreshed media source")
	}
	if err = m.validate(ctx, candidate.ManifestURL); err != nil {
		return adapterproto.MediaSource{}, expectedGeneration, errors.New("refreshed media URL is invalid")
	}
	// A later source may contain signed URLs even if an earlier source was
	// classified public. Keep the recording-level API redaction conservative:
	// once a source is sensitive, never downgrade the archive classification.
	if candidate.SourceURIClassification() == "sensitive" {
		if err = m.update(e, func(r *domain.Recording) error {
			r.SourceURIClassification = "sensitive"
			return nil
		}); err != nil {
			return adapterproto.MediaSource{}, expectedGeneration, errors.New("recording URI classification could not be saved")
		}
	}
	if commit != nil {
		if err = commit(); err != nil {
			return adapterproto.MediaSource{}, expectedGeneration, errors.New("adapter refresh state could not be committed")
		}
	}
	copy := cloneMediaSource(candidate)
	e.persistMu.Lock()
	e.mu.Lock()
	if e.deleted || e.mediaGeneration != expectedGeneration {
		latest, generation := cloneMediaSource(e.media), e.mediaGeneration
		e.mu.Unlock()
		e.persistMu.Unlock()
		return latest, generation, nil
	}
	e.media = copy
	e.mediaGeneration++
	generation := e.mediaGeneration
	scheduler := e.scheduler
	e.mu.Unlock()
	e.persistMu.Unlock()
	if scheduler != nil {
		scheduler.noteMediaGeneration(generation)
	}
	m.signalAutomaticArchiveRecovery(recordingID(e))
	return cloneMediaSource(copy), generation, nil
}

func (m *Manager) shouldRefresh(media adapterproto.MediaSource, err error) bool {
	var fetchErr *FetchError
	if !errors.As(err, &fetchErr) || fetchErr.refreshStatus() == 0 || media.RefreshPolicy == nil {
		return false
	}
	for _, status := range media.RefreshPolicy.OnHTTPStatus {
		if status == fetchErr.refreshStatus() {
			return true
		}
	}
	return false
}

func makeSegmentRefreshTrigger(epoch, discontinuitySequence, sequence uint64, err error) *segmentRefreshTrigger {
	var fetchErr *FetchError
	if errors.As(err, &fetchErr) {
		return &segmentRefreshTrigger{epoch: epoch, discontinuitySequence: discontinuitySequence, sequence: sequence, fetchErr: fetchErr}
	}
	return &segmentRefreshTrigger{epoch: epoch, discontinuitySequence: discontinuitySequence, sequence: sequence, fetchErr: newFetchError("segment", 0, false, false)}
}

func expiryKey(media adapterproto.MediaSource) string {
	if media.RefreshPolicy == nil || media.RefreshPolicy.ExpiresAt == nil {
		return ""
	}
	return media.RefreshPolicy.ExpiresAt.UTC().Format(time.RFC3339Nano)
}

func refreshAttemptKey(current, refreshed adapterproto.MediaSource, now time.Time, previous string) string {
	// Retained as a compatibility helper for existing unit callers. Runtime
	// refresh limiting is attempt-count based because adapters may return a new
	// expiry on every call without making the source usable for longer.
	_ = current
	_ = refreshed
	_ = now
	return previous
}

func proactiveRefreshDue(media adapterproto.MediaSource, now time.Time) (bool, string) {
	policy := media.RefreshPolicy
	if policy == nil || policy.ExpiresAt == nil {
		return false, ""
	}
	refreshAt := policy.ExpiresAt.Add(-time.Duration(policy.RefreshBeforeSeconds) * time.Second)
	if now.Before(refreshAt) {
		return false, ""
	}
	return true, policy.ExpiresAt.UTC().Format(time.RFC3339Nano)
}

func currentMedia(e *entry) adapterproto.MediaSource {
	media, _ := currentMediaVersion(e)
	return media
}

func currentMediaVersion(e *entry) (adapterproto.MediaSource, uint64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return cloneMediaSource(e.media), e.mediaGeneration
}

func currentEpoch(e *entry) uint64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	if track := e.recording.Tracks["main"]; track != nil {
		return track.SourceEpoch
	}
	return 0
}

func hasCapturedEpoch(e *entry, epoch uint64) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	track := e.recording.Tracks["main"]
	if track == nil {
		return false
	}
	for _, segment := range track.Segments {
		if segment.SourceEpoch == epoch {
			return true
		}
	}
	return false
}

func removePending(values []domain.PendingSequence, epoch, discontinuitySequence, sequence uint64) []domain.PendingSequence {
	out := values[:0]
	for _, value := range values {
		if value.SourceEpoch != epoch || value.DiscontinuitySequence != discontinuitySequence || value.Sequence != sequence {
			out = append(out, value)
		}
	}
	return out
}

func nextArchiveOrdinal(e *entry) (uint64, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	track := e.recording.Tracks["main"]
	if track == nil {
		return 0, errors.New("main track is missing")
	}
	if track.NextArchiveOrdinal > 0 {
		if track.NextArchiveOrdinal == ^uint64(0) {
			return 0, errors.New("archive ordinal overflow")
		}
		return track.NextArchiveOrdinal, nil
	}
	var maximum uint64
	for _, segment := range track.Segments {
		if segment.ArchiveOrdinal > maximum {
			maximum = segment.ArchiveOrdinal
		}
	}
	if maximum > 0 {
		if maximum == ^uint64(0) {
			return 0, errors.New("archive ordinal overflow")
		}
		return maximum + 1, nil
	}
	if uint64(len(track.Segments)) >= ^uint64(0)-1 {
		return 0, errors.New("archive ordinal overflow")
	}
	return uint64(len(track.Segments)) + 1, nil
}

func applyHeaders(request *http.Request, headers map[string]string) {
	for key, value := range headers {
		canonical := textproto.CanonicalMIMEHeaderKey(key)
		if canonical != "" {
			request.Header.Set(canonical, value)
		}
	}
}

func clearHeaders(request *http.Request, headers map[string]string) {
	for key := range headers {
		request.Header.Del(textproto.CanonicalMIMEHeaderKey(key))
	}
}

func applyHeadersForMediaURL(request *http.Request, headers map[string]string, manifestURL string, policy *adapterproto.RequestPolicy) {
	if !(adapterproto.MediaSource{ManifestURL: manifestURL, RequestPolicy: policy}).AllowsHeadersFor(request.URL) {
		return
	}
	applyHeaders(request, headers)
}

func doMediaRequest(client *http.Client, request *http.Request, headers map[string]string, manifestURL string, policy *adapterproto.RequestPolicy) (*http.Response, error) {
	return doMediaRequestWithTransport(client, request, headers, manifestURL, policy, nil)
}

func doMediaRequestAtGeneration(client *http.Client, request *http.Request, headers map[string]string, manifestURL string, policy *adapterproto.RequestPolicy, e *entry, expectedGeneration uint64, beforeCheck func(uri string)) (*http.Response, error) {
	base := client.Transport
	if base == nil {
		base = http.DefaultTransport
	}
	transport := generationGuardRoundTripper{base: base, e: e, expected: expectedGeneration, beforeCheck: beforeCheck}
	return doMediaRequestWithTransport(client, request, headers, manifestURL, policy, transport)
}

func doMediaRequestWithTransport(client *http.Client, request *http.Request, headers map[string]string, manifestURL string, policy *adapterproto.RequestPolicy, transport http.RoundTripper) (*http.Response, error) {
	applyHeadersForMediaURL(request, headers, manifestURL, policy)
	request.Header.Set("Accept-Encoding", "identity")
	copyClient := *client
	if transport != nil {
		copyClient.Transport = transport
	}
	originalCheck := client.CheckRedirect
	copyClient.CheckRedirect = func(next *http.Request, via []*http.Request) error {
		clearHeaders(next, headers)
		if originalCheck != nil {
			if err := originalCheck(next, via); err != nil {
				return err
			}
		} else if len(via) >= 10 {
			return fmt.Errorf("stopped after 10 redirects")
		}
		applyHeadersForMediaURL(next, headers, manifestURL, policy)
		next.Header.Set("Accept-Encoding", "identity")
		return nil
	}
	return copyClient.Do(request)
}

type generationGuardRoundTripper struct {
	base        http.RoundTripper
	e           *entry
	expected    uint64
	beforeCheck func(uri string)
}

func (t generationGuardRoundTripper) RoundTrip(request *http.Request) (*http.Response, error) {
	if t.beforeCheck != nil {
		t.beforeCheck(request.URL.String())
	}
	t.e.mu.Lock()
	current := t.e.mediaGeneration
	t.e.mu.Unlock()
	if current != t.expected {
		return nil, errStaleMediaGeneration
	}
	return t.base.RoundTrip(request)
}

func hasNonIdentityContentEncoding(header http.Header) bool {
	for _, value := range header.Values("Content-Encoding") {
		for _, encoding := range strings.Split(value, ",") {
			encoding = strings.TrimSpace(encoding)
			if encoding != "" && !strings.EqualFold(encoding, "identity") {
				return true
			}
		}
	}
	return false
}

func validateContentRange(value string, want domain.ByteRange) error {
	malformed := errors.New("range request refused: malformed Content-Range")
	if want.Length == 0 || want.Offset > ^uint64(0)-want.Length {
		return errors.New("range request refused: requested range overflows")
	}
	if strings.Count(value, " ") != 1 {
		return malformed
	}
	unit, rest, found := strings.Cut(value, " ")
	if !found || unit != "bytes" || rest == "" || strings.ContainsAny(rest, " \t\r\n") {
		return malformed
	}
	positions := strings.Split(rest, "/")
	if len(positions) != 2 || !decimalUint(positions[1]) {
		return malformed
	}
	bounds := strings.Split(positions[0], "-")
	if len(bounds) != 2 || !decimalUint(bounds[0]) || !decimalUint(bounds[1]) {
		return malformed
	}
	start, err := strconv.ParseUint(bounds[0], 10, 64)
	if err != nil {
		return malformed
	}
	end, err := strconv.ParseUint(bounds[1], 10, 64)
	if err != nil || end < start {
		return malformed
	}
	total, err := strconv.ParseUint(positions[1], 10, 64)
	if err != nil || total <= end {
		return malformed
	}
	wantEnd := want.Offset + want.Length - 1
	if start != want.Offset || end != wantEnd {
		return errors.New("range request refused: server returned a different byte range")
	}
	return nil
}

func decimalUint(value string) bool {
	if value == "" {
		return false
	}
	for _, character := range value {
		if character < '0' || character > '9' {
			return false
		}
	}
	return true
}

func (m *Manager) hasSequence(e *entry, epoch, sequence uint64) bool {
	return m.hasSequenceCoordinate(e, epoch, 0, sequence)
}

func (m *Manager) hasSequenceCoordinate(e *entry, epoch, discontinuitySequence, sequence uint64) bool {
	e.mu.Lock()
	if e.deleted || e.recording == nil {
		e.mu.Unlock()
		return false
	}
	recording := e.recording
	track := recording.Tracks["main"]
	if track == nil {
		e.mu.Unlock()
		return false
	}
	for _, s := range track.Segments {
		if s.SourceEpoch == epoch && s.DiscontinuitySequence == discontinuitySequence && s.Sequence == sequence {
			e.mu.Unlock()
			return true
		}
	}
	if !isShardedRecording(recording) {
		e.mu.Unlock()
		return false
	}
	id, sessionID := recording.ID, recording.SourceSessionID
	e.mu.Unlock()
	coordinate := archiveindex.Coordinate{
		SessionID: sessionID, TrackID: "main", SourceEpoch: epoch,
		DiscontinuitySequence: discontinuitySequence, Sequence: sequence,
		Kind: archiveindex.ObjectMedia,
	}
	_, err := m.store.LookupShardedMediaByCoordinate(context.Background(), id, coordinate)
	return err == nil || !errors.Is(err, storage.ErrNotFound)
}
func (m *Manager) markPending(e *entry, epoch, discontinuitySequence, seq uint64, err error) error {
	updateErr := m.update(e, func(r *domain.Recording) error {
		t := r.Tracks["main"]
		if t == nil {
			return errors.New("main track is missing")
		}
		for _, pending := range t.PendingSegments {
			if pending.SourceEpoch == epoch && pending.DiscontinuitySequence == discontinuitySequence && pending.Sequence == seq {
				r.LastError = safeFailureDescription(err)
				return nil
			}
		}
		t.PendingSegments = append(t.PendingSegments, domain.PendingSequence{SourceEpoch: epoch, DiscontinuitySequence: discontinuitySequence, Sequence: seq})
		sort.Slice(t.PendingSegments, func(i, j int) bool {
			if t.PendingSegments[i].SourceEpoch != t.PendingSegments[j].SourceEpoch {
				return t.PendingSegments[i].SourceEpoch < t.PendingSegments[j].SourceEpoch
			}
			if t.PendingSegments[i].DiscontinuitySequence != t.PendingSegments[j].DiscontinuitySequence {
				return t.PendingSegments[i].DiscontinuitySequence < t.PendingSegments[j].DiscontinuitySequence
			}
			return t.PendingSegments[i].Sequence < t.PendingSegments[j].Sequence
		})
		r.LastError = safeFailureDescription(err)
		return nil
	})
	if updateErr == nil {
		// A live acquisition failure can make an already-declared historical
		// coordinate newly actionable. The scheduler coalesces this signal.
		m.signalAutomaticArchiveRecovery(recordingID(e))
	}
	return updateErr
}

func (m *Manager) markGap(e *entry, epoch, discontinuitySequence, sequence uint64, reason string) error {
	return m.markGapWithAcquisition(e, epoch, discontinuitySequence, sequence, reason, nil)
}

func (m *Manager) markGapWithAcquisition(e *entry, epoch, discontinuitySequence, sequence uint64, reason string, diagnostic *domain.GapAcquisitionDiagnostic) error {
	var outcome gapCommitOutcome
	updateErr := m.update(e, func(r *domain.Recording) error {
		var err error
		outcome, err = m.commitGapIfStillMissing(r, canonicalGapCandidate{
			trackID: "main", sourceEpoch: epoch, discontinuitySequence: discontinuitySequence,
			fromSequence: sequence, toSequence: sequence, reason: reason, acquisition: diagnostic,
		})
		return err
	})
	if updateErr == nil && outcome.missing {
		if recording := m.recordingSnapshotForArchive(e); recording != nil {
			for _, gap := range recording.Gaps {
				if gap.TrackID == "main" && gap.SourceEpoch == epoch && gap.DiscontinuitySequence == discontinuitySequence && sequence >= gap.FromSequence && sequence <= gap.ToSequence {
					m.updateLivePlaybackGap(e, gap)
					break
				}
			}
		}
		m.signalAutomaticArchiveRecovery(recordingID(e))
	}
	return updateErr
}

// markRemainingPending preserves the manifest's known media inventory when a
// stop arrives between segment downloads. The worker's terminal update will
// turn these entries into epoch-scoped gaps.
func (m *Manager) markRemainingPending(e *entry, epoch uint64, segments []hls.MediaSegment, err error) error {
	if len(segments) == 0 {
		return nil
	}
	return m.update(e, func(r *domain.Recording) error {
		t := r.Tracks["main"]
		if t == nil {
			return errors.New("main track is missing")
		}
		pending := make(map[segmentTaskKey]bool, len(t.PendingSegments))
		for _, item := range t.PendingSegments {
			if item.SourceEpoch == epoch {
				pending[segmentTaskKey{epoch: epoch, discontinuitySequence: item.DiscontinuitySequence, sequence: item.Sequence}] = true
			}
		}
		for _, source := range segments {
			key := segmentTaskKey{epoch: epoch, discontinuitySequence: source.DiscontinuitySequence, sequence: source.Sequence}
			if source.Gap || capturedSequenceSetDS(t, epoch, source.DiscontinuitySequence)[source.Sequence] || pending[key] {
				continue
			}
			t.PendingSegments = append(t.PendingSegments, domain.PendingSequence{SourceEpoch: epoch, DiscontinuitySequence: source.DiscontinuitySequence, Sequence: source.Sequence})
			pending[key] = true
		}
		sort.Slice(t.PendingSegments, func(i, j int) bool {
			if t.PendingSegments[i].SourceEpoch != t.PendingSegments[j].SourceEpoch {
				return t.PendingSegments[i].SourceEpoch < t.PendingSegments[j].SourceEpoch
			}
			if t.PendingSegments[i].DiscontinuitySequence != t.PendingSegments[j].DiscontinuitySequence {
				return t.PendingSegments[i].DiscontinuitySequence < t.PendingSegments[j].DiscontinuitySequence
			}
			return t.PendingSegments[i].Sequence < t.PendingSegments[j].Sequence
		})
		r.LastError = safeFailureDescription(err)
		return nil
	})
}

func (m *Manager) finalizePending(r *domain.Recording, reason string) error {
	var candidates []canonicalGapCandidate
	for _, t := range r.Tracks {
		epochs := map[uint64]struct{}{t.SourceEpoch: {}}
		for _, pending := range t.PendingSegments {
			epochs[pending.SourceEpoch] = struct{}{}
		}
		if len(t.PendingSequences) > 0 {
			epochs[0] = struct{}{}
		}
		ordered := make([]uint64, 0, len(epochs))
		for epoch := range epochs {
			ordered = append(ordered, epoch)
		}
		sort.Slice(ordered, func(i, j int) bool { return ordered[i] < ordered[j] })
		for _, epoch := range ordered {
			candidates = append(candidates, m.finalizePendingEpochExcept(r, t, epoch, reason, nil)...)
		}
	}
	_, err := m.commitGapCandidates(r, candidates)
	return err
}

func (m *Manager) finalizePendingEpoch(r *domain.Recording, t *domain.Track, epoch uint64, reason string) error {
	_, err := m.commitGapCandidates(r, m.finalizePendingEpochExcept(r, t, epoch, reason, nil))
	return err
}

// deferGapResolutionCursor moves only the inferred-gap progress marker to the
// first unresolved coordinate. The actual source observation high-water is
// intentionally unchanged; future playlist observations re-create the
// remainder without confusing handover/acquisition code that consumes
// LastObservedSequence.
func deferGapResolutionCursor(recording *domain.Recording, deferred []canonicalGapCandidate) {
	if recording == nil {
		return
	}
	for _, candidate := range deferred {
		track := recording.Tracks[candidate.trackID]
		if track == nil || candidate.sourceEpoch != track.SourceEpoch || candidate.fromSequence == 0 {
			continue
		}
		sequence := candidate.fromSequence - 1
		cursor := track.GapResolutionCursor
		if cursor == nil || cursor.SourceEpoch != candidate.sourceEpoch || sequence < cursor.Sequence {
			track.GapResolutionCursor = &domain.GapResolutionCursor{
				SourceEpoch: candidate.sourceEpoch, DiscontinuitySequence: candidate.discontinuitySequence,
				Sequence: sequence,
			}
		}
	}
}

func (m *Manager) finalizePendingEpochExcept(r *domain.Recording, t *domain.Track, epoch uint64, reason string, protected map[segmentTaskKey]bool) []canonicalGapCandidate {
	var candidates []canonicalGapCandidate
	for _, item := range t.PendingSegments {
		if item.SourceEpoch != epoch {
			continue
		}
		key := segmentTaskKey{epoch: item.SourceEpoch, discontinuitySequence: item.DiscontinuitySequence, sequence: item.Sequence}
		if protected[key] {
			continue
		}
		candidates = append(candidates, canonicalGapCandidate{
			trackID: t.ID, sourceEpoch: epoch, discontinuitySequence: item.DiscontinuitySequence,
			fromSequence: item.Sequence, toSequence: item.Sequence, reason: reason,
		})
	}
	if epoch == 0 {
		for _, seq := range t.PendingSequences {
			if protected[segmentTaskKey{epoch: epoch, sequence: seq}] {
				continue
			}
			candidates = append(candidates, canonicalGapCandidate{
				trackID: t.ID, sourceEpoch: epoch, discontinuitySequence: 0,
				fromSequence: seq, toSequence: seq, reason: reason,
			})
		}
	}
	return candidates
}

func capturedSequenceSet(t *domain.Track, epoch uint64) map[uint64]bool {
	captured := make(map[uint64]bool)
	for _, segment := range t.Segments {
		if segment.SourceEpoch == epoch {
			captured[segment.Sequence] = true
		}
	}
	return captured
}

func capturedSequenceSetDS(t *domain.Track, epoch, discontinuitySequence uint64) map[uint64]bool {
	captured := make(map[uint64]bool)
	for _, segment := range t.Segments {
		if segment.SourceEpoch == epoch && segment.DiscontinuitySequence == discontinuitySequence {
			captured[segment.Sequence] = true
		}
	}
	return captured
}

func lastObservedDiscontinuitySequence(track *domain.Track, epoch, sequence uint64) (uint64, bool) {
	if track == nil {
		return 0, false
	}
	var selected uint64
	var latestOrdinal uint64
	found := false
	for _, segment := range track.Segments {
		if segment.SourceEpoch != epoch || segment.Sequence != sequence {
			continue
		}
		if !found || segment.ArchiveOrdinal >= latestOrdinal {
			selected, latestOrdinal, found = segment.DiscontinuitySequence, segment.ArchiveOrdinal, true
		}
	}
	if found {
		return selected, true
	}
	for _, pending := range track.PendingSegments {
		if pending.SourceEpoch != epoch || pending.Sequence != sequence {
			continue
		}
		if found && selected != pending.DiscontinuitySequence {
			return 0, false
		}
		selected, found = pending.DiscontinuitySequence, true
	}
	if found {
		return selected, true
	}
	if epoch == 0 {
		return 0, true // legacy recordings imply discontinuity sequence zero
	}
	return 0, false
}

// addMissingRangesDS is only the low-level Recording projection mutator.
// Canonical absence must already have been established by
// Manager.commitGapIfStillMissing while persistMu and the ownership fence are
// held; callers must not infer absence from Track.Segments alone for V2.
func addMissingRangesDS(r *domain.Recording, t *domain.Track, epoch, discontinuitySequence, from, to uint64, reason string, captured map[uint64]bool) {
	if to < from {
		return
	}
	type interval struct{ start, end uint64 }
	blocked := make([]interval, 0, len(captured)+len(r.Gaps))
	for seq := range captured {
		if seq >= from && seq <= to {
			blocked = append(blocked, interval{seq, seq})
		}
	}
	for _, gap := range r.Gaps {
		if gap.TrackID != t.ID || gap.SourceEpoch != epoch || gap.DiscontinuitySequence != discontinuitySequence || gap.ToSequence < from || gap.FromSequence > to {
			continue
		}
		start, end := gap.FromSequence, gap.ToSequence
		if start < from {
			start = from
		}
		if end > to {
			end = to
		}
		blocked = append(blocked, interval{start, end})
	}
	sort.Slice(blocked, func(i, j int) bool { return blocked[i].start < blocked[j].start })
	cursor := from
	for _, item := range blocked {
		if item.end < cursor {
			continue
		}
		if item.start > cursor {
			r.Gaps = append(r.Gaps, liveGapForRange(t, epoch, discontinuitySequence, cursor, item.start-1, reason))
		}
		if item.end == ^uint64(0) {
			return
		}
		if item.end >= cursor {
			cursor = item.end + 1
		}
		if cursor > to {
			return
		}
	}
	if cursor <= to {
		r.Gaps = append(r.Gaps, liveGapForRange(t, epoch, discontinuitySequence, cursor, to, reason))
	}
}

func liveGapForRange(track *domain.Track, epoch, discontinuitySequence, from, to uint64, reason string) domain.Gap {
	gap := domain.Gap{TrackID: track.ID, SourceEpoch: epoch, DiscontinuitySequence: discontinuitySequence, FromSequence: from, ToSequence: to, DetectedAt: time.Now().UTC(), Reason: reason}
	if ordinal, discSequence, boundary, ok := livePresentationForCoordinate(track, epoch, discontinuitySequence, from, false); ok {
		gap.LivePresentationOrdinal = ordinal
		gap.LiveDiscontinuitySequence = discSequence
		gap.LiveDiscontinuity = boundary
	}
	for _, pending := range track.PendingSegments {
		if pending.SourceEpoch == epoch && pending.DiscontinuitySequence == discontinuitySequence && pending.Sequence == from {
			gap.LiveDuration = pending.Duration
			gap.ProgramDateTime = cloneLiveTime(pending.ProgramDateTime)
			if pending.LivePresentationOrdinal != 0 {
				gap.LivePresentationOrdinal = pending.LivePresentationOrdinal
				gap.LiveDiscontinuity = pending.LiveDiscontinuity
				gap.LiveDiscontinuitySequence = pending.LiveDiscontinuitySequence
			}
			break
		}
	}
	return gap
}

func annotateLiveGap(recording *domain.Recording, track *domain.Track, epoch, discontinuitySequence, sequence uint64, duration float64, programTime *time.Time, discontinuity bool) {
	if recording == nil || track == nil {
		return
	}
	ordinal, discSequence, boundary, ok := livePresentationForCoordinate(track, epoch, discontinuitySequence, sequence, discontinuity)
	if !ok {
		return
	}
	for i := range recording.Gaps {
		gap := &recording.Gaps[i]
		if gap.TrackID == track.ID && gap.SourceEpoch == epoch && gap.DiscontinuitySequence == discontinuitySequence && sequence >= gap.FromSequence && sequence <= gap.ToSequence {
			gap.LivePresentationOrdinal = ordinal - (sequence - gap.FromSequence)
			gap.LiveDiscontinuity = boundary && sequence == gap.FromSequence
			gap.LiveDiscontinuitySequence = discSequence
			gap.LiveDuration = duration
			gap.ProgramDateTime = cloneLiveTime(programTime)
			return
		}
	}
}

func gapCovers(r *domain.Recording, track string, seq uint64) bool {
	return gapCoversEpoch(r, track, 0, seq)
}

func gapCoversEpoch(r *domain.Recording, track string, epoch, seq uint64) bool {
	for _, g := range r.Gaps {
		if g.TrackID == track && g.SourceEpoch == epoch && seq >= g.FromSequence && seq <= g.ToSequence {
			return true
		}
	}
	return false
}

func gapCoversCoordinate(r *domain.Recording, track string, epoch, discontinuitySequence, seq uint64) bool {
	for _, gap := range r.Gaps {
		if gap.TrackID == track && gap.SourceEpoch == epoch && gap.DiscontinuitySequence == discontinuitySequence && seq >= gap.FromSequence && seq <= gap.ToSequence {
			return true
		}
	}
	return false
}
func removeSequence(values []uint64, target uint64) []uint64 {
	out := values[:0]
	for _, v := range values {
		if v != target {
			out = append(out, v)
		}
	}
	return out
}
func (m *Manager) recordID(e *entry) string { return recordingID(e) }
func recordingID(e *entry) string           { e.mu.Lock(); defer e.mu.Unlock(); return e.recording.ID }
func cloneRange(b *domain.ByteRange) *domain.ByteRange {
	if b == nil {
		return nil
	}
	copy := *b
	return &copy
}
func extensionFor(raw string) string {
	u, err := url.Parse(raw)
	if err == nil {
		ext := strings.ToLower(path.Ext(u.Path))
		switch ext {
		case ".ts", ".m4s", ".mp4", ".aac", ".mp3", ".vtt":
			return ext
		}
	}
	return ".bin"
}
func pollDelay(target int) time.Duration {
	if target <= 1 {
		return 500 * time.Millisecond
	}
	if target >= 30 {
		return 15 * time.Second
	}
	return time.Duration(target) * time.Second / 2
}
func retryWait(ctx context.Context, attempt int) error {
	if attempt < 0 {
		attempt = 0
	}
	if attempt > 7 {
		attempt = 7
	}
	delay := time.Duration(150+attempt*250) * time.Millisecond
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
func wait(ctx context.Context, d time.Duration) error {
	if d < 0 {
		d = 0
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
