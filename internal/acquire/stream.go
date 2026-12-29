package acquire

import (
	"context"
	"errors"
	"io"
	"mime"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/integrated-recorder/core/internal/adapterproto"
	"github.com/integrated-recorder/core/internal/archiveindex"
	"github.com/integrated-recorder/core/internal/capture"
	"github.com/integrated-recorder/core/internal/domain"
	"github.com/integrated-recorder/core/internal/storage"
)

type mediaStreamOpener interface {
	Provenance(string) (adapterproto.AdapterProvenance, error)
	OpenMediaStream(context.Context, string, *adapterproto.ResourceRef, adapterproto.MediaSource) (io.ReadCloser, error)
}

// Adapter media types select an input/framing contract, never a platform.
// An unrecognized transport must not silently archive a manifest as media.
func sourceUnitKind(media adapterproto.MediaSource) (domain.UnitKind, error) {
	var kind domain.UnitKind
	switch media.Type {
	case "hls":
		kind = domain.UnitSegment
	case "stream":
		kind = domain.UnitBytes
	case "packet_stream":
		kind = domain.UnitPackets
	case "mpegts":
		kind = domain.UnitMPEGTS
	default:
		return "", errors.New("adapter returned invalid media source")
	}
	if adapterproto.ValidateMediaSource(media, []string{media.Type}) != nil {
		return "", errors.New("adapter returned invalid media source")
	}
	return kind, nil
}

func (m *Manager) runStreamWorker(ctx context.Context, e *entry, media adapterproto.MediaSource) {
	start, stop := m.captureObservers(ctx, e)
	// A prepared target has a duplicate endpoint, but may not consume a
	// single byte or publish an observer update before source detachment.
	var err error
	for _, receiver := range e.streamReceivers {
		defer receiver.Close()
	}
	for _, receiver := range e.streamReceivers {
		if err = receiver.AwaitCommit(ctx); err != nil {
			break
		}
	}
	e.mu.Lock()
	if e.streamDiscarded {
		e.mu.Unlock()
		return
	}
	if err == nil {
		e.stream = &streamCapture{ctx: ctx, start: start, stop: stop, tracks: 1 + len(media.AdditionalStreams)}
	}
	e.mu.Unlock()
	if err == nil {
		start()
		err = m.receiveStreams(ctx, e, media)
		e.mu.Lock()
		detached := e.stream.detached
		e.mu.Unlock()
		if detached {
			return
		}
		stop()
	}
	state := domain.StateCompleted
	if errors.Is(err, errStorageCommit) {
		m.fail(e, err)
		return
	}
	if e.stopWasRequested() || ctx.Err() != nil {
		state = domain.StateStopped
	} else if err != nil {
		m.fail(e, err)
		return
	}
	if err := m.update(e, func(r *domain.Recording) error {
		if r.State == domain.StateRecording {
			now := time.Now().UTC()
			r.State, r.StoppedAt = state, &now
		}
		return nil
	}); err != nil {
		m.recordStorageFailureDiagnostic(e, err)
		m.setTerminalError(e, sanitizedPersistenceError(err))
	}
}

// Independent representations retain their own clocks, offsets and original
// bytes. The ingest service still serializes canonical commits per recording.
// A failed component cancels its siblings and never yields a complete capture.
func (m *Manager) receiveStreams(ctx context.Context, e *entry, media adapterproto.MediaSource) error {
	if len(media.AdditionalStreams) == 0 {
		return m.receiveStream(ctx, e, "main", media)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	others := media.AdditionalStreams
	media.AdditionalStreams = nil
	results := make(chan error, 1+len(others))
	receive := func(id string, source adapterproto.MediaSource) {
		results <- m.receiveStream(ctx, e, id, source)
	}
	go receive("main", media)
	for _, track := range others {
		go receive(track.TrackID, track.Source())
	}
	var failure error
	for range 1 + len(others) {
		if err := <-results; err != nil {
			if failure == nil || errors.Is(err, errStorageCommit) {
				failure = err
			}
			cancel()
		}
	}
	return failure
}

// Keep the public-address dialer, redirect validator and header forwarding
// policy. The deadline applies per blocked network read, never to the entire
// broadcast or to time spent waiting for storage backpressure.
func (m *Manager) receiveStream(ctx context.Context, e *entry, trackID string, media adapterproto.MediaSource) error {
	defer e.streamEnded()
	inputCtx, cancelInput := context.WithCancel(ctx)
	defer cancelInput()
	if receiver := e.streamReceivers[trackID]; receiver != nil {
		conn := receiver.Conn()
		stop := context.AfterFunc(ctx, func() { interruptStreamRead(conn) })
		defer stop()
		cursor := e.streamCursors[trackID]
		src := &streamReceiver{conn: conn, offset: cursor.Offset}
		return m.captureStream(ctx, cancelInput, e, trackID, src, conn, cursor)
	}
	if media.StreamRef != "" {
		opener, ok := m.resolver.(mediaStreamOpener)
		if !ok {
			return newFetchError("adapter stream", 0, false, false)
		}
		e.mu.Lock()
		id, resource := e.adapterID, cloneResourceRef(e.resource)
		e.mu.Unlock()
		reader, err := opener.OpenMediaStream(inputCtx, id, resource, media)
		if err != nil {
			return newFetchError("adapter stream", 0, false, false)
		}
		defer reader.Close()
		return m.captureStream(ctx, cancelInput, e, trackID, reader, nil, StreamBoundary{})
	}
	requestCtx, cancel := context.WithCancel(inputCtx)
	defer cancel()
	req, err := http.NewRequestWithContext(requestCtx, http.MethodGet, media.ManifestURL, nil)
	if err != nil {
		return newFetchError("stream", 0, false, false)
	}
	client := *m.client
	idle := client.Timeout
	if idle <= 0 {
		idle = 25 * time.Second
	}
	client.Timeout = 0
	timer := time.AfterFunc(idle, cancel)
	resp, err := doMediaRequest(&client, req, media.Headers, media.ManifestURL, media.RequestPolicy)
	timer.Stop()
	if err != nil {
		return newFetchErrorCause("stream", 0, false, false, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return newFetchError("stream", resp.StatusCode, false, true)
	}
	if resp.Uncompressed || hasNonIdentityContentEncoding(resp.Header) || resp.Header.Get("Content-Range") != "" || isManifestOrError(resp.Header.Get("Content-Type")) {
		return newFetchError("stream response", 0, false, false)
	}
	return m.captureStream(ctx, cancelInput, e, trackID, idleStream{resp.Body, idle, cancel}, nil, StreamBoundary{})
}

func isManifestOrError(contentType string) bool {
	mediaType, _, _ := mime.ParseMediaType(contentType)
	switch strings.ToLower(mediaType) {
	case "application/vnd.apple.mpegurl", "application/x-mpegurl", "audio/mpegurl", "audio/x-mpegurl", "application/dash+xml", "application/json", "text/html":
		return true
	}
	return false
}

type idleStream struct {
	r       io.Reader
	timeout time.Duration
	cancel  context.CancelFunc
}

func (s idleStream) Read(p []byte) (int, error) {
	timer := time.AfterFunc(s.timeout, s.cancel)
	defer timer.Stop()
	return s.r.Read(p)
}

// captureStream consumes a single ordered input. A different transport can
// feed the same writer without exposing a playlist or inventing timestamps.
func (m *Manager) captureStream(ctx context.Context, cancelInput context.CancelFunc, e *entry, trackID string, src io.Reader, existing *net.UnixConn, cursor StreamBoundary) error {
	e.mu.Lock()
	id, kind, owner := e.recording.ID, e.recording.UnitKind, e.ownership
	e.mu.Unlock()
	reader, limit, err := capture.Open(src, kind, m.ingest.Options().MaxPayloadBytes)
	if err != nil {
		return err
	}
	offset, sequence, discontinuity := cursor.Offset, cursor.Sequence, cursor.Discontinuity
	for {
		if sequence > 0 {
			if m.atStreamBoundary(ctx, cancelInput, e, trackID, reader, existing, StreamBoundary{
				Sequence: sequence, Offset: offset, Discontinuity: discontinuity,
			}) {
				return nil
			}
			e.mu.Lock()
			owner = e.ownership // A failed activation may have advanced the fence.
			e.mu.Unlock()
		}
		var frame capture.Frame
		payload, readErr := m.ingest.ReadUnit(ctx, id, limit, func(dst []byte) (int, error) {
			var err error
			frame, err = reader.Next(dst)
			return frame.Size, err
		})
		if payload != nil {
			sequence++
			if frame.Discontinuity {
				discontinuity++
			}
			unit := domain.MediaUnit{
				UnitKind: kind, StreamOffset: offset, TrackID: trackID, Sequence: sequence,
				Duration: frame.Duration, Discontinuity: frame.Discontinuity, DiscontinuitySequence: discontinuity,
				SourceURI: "stream.bin", PayloadSize: payload.Result().Size, SHA256: payload.Result().SHA256,
			}
			if kind == domain.UnitMPEGTS {
				unit.SourceURI = "stream.ts"
			}
			// Do not read ahead past an uncommitted prefix. Ingest owns the
			// buffer across retries. No network I/O holds a canonical fence.
			done := make(chan error, 1)
			err := m.ingest.SubmitWithKind(ctx, payload, storage.IngestJobKindMediaPayload, func(data []byte) (storage.PayloadResult, error) {
				result, _, err := m.commitArchiveSegment(e, owner, unit, archiveindex.ClaimLiveOrigin, data)
				return result, err
			}, func(_ storage.PayloadResult, err error) { done <- err })
			if err != nil {
				payload.Release()
				return newStorageCommitFailure("stream admission", err)
			}
			if err := <-done; err != nil {
				return newStorageCommitFailure("stream unit commit", err)
			}
			offset += uint64(frame.Size)
		}
		if readErr == io.EOF && offset > 0 {
			return nil
		}
		if readErr != nil {
			if errors.Is(readErr, storage.ErrIngestCoordinatorUnavailable) || errors.Is(readErr, storage.ErrIngestClosed) {
				return newStorageCommitFailure("stream reservation", readErr)
			}
			return newFetchErrorCause("stream input", 0, false, false, readErr)
		}
	}
}
