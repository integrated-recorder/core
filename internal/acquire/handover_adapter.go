package acquire

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"reflect"

	"github.com/integrated-recorder/core/internal/adapterproto"
	"github.com/integrated-recorder/core/internal/archiveindex"
	"github.com/integrated-recorder/core/internal/domain"
	"github.com/integrated-recorder/core/internal/hls"
	"github.com/integrated-recorder/core/internal/sourceinfo"
	"github.com/integrated-recorder/core/internal/storage"
)

// The Host authorizes same-plugin, trusted forward updates before setting
// AdapterChanged. The target descriptor and refresh contract still have to
// accept the old source. Never log source material or persist it here.
type handoverDescriptorResolver interface {
	Descriptor(string) (adapterproto.Descriptor, error)
}

func (m *Manager) prepareChangedAdapterMedia(ctx context.Context, snapshot HandoverSnapshot) (adapterproto.MediaSource, func() error, bool, error) {
	rejected := func() (adapterproto.MediaSource, func() error, bool, error) {
		return adapterproto.MediaSource{}, nil, false, ErrHandoverUnavailable
	}
	describer, ok := m.resolver.(handoverDescriptorResolver)
	if !ok {
		return rejected()
	}
	descriptor, err := describer.Descriptor(snapshot.AdapterID)
	if err != nil || descriptor.ID != snapshot.AdapterID ||
		adapterproto.ValidateResourceRefForDescriptor(descriptor, snapshot.Resource) != nil ||
		adapterproto.ValidateMediaSource(snapshot.Media, descriptor.MediaTypes) != nil ||
		snapshot.Media.Type != "hls" || len(snapshot.Media.AdditionalStreams) != 0 {
		return rejected()
	}
	canRefresh := false
	for _, capability := range descriptor.Capabilities {
		if capability == adapterproto.CapabilityRefresh {
			canRefresh = true
		}
	}
	if !canRefresh {
		// Only an unchanged, self-contained locator can survive without the
		// target adapter's refresh contract. Opaque state and credentials
		// cannot be interpreted safely by Core.
		media := snapshot.Media
		locator, parseErr := url.Parse(media.ManifestURL)
		// Generic HLS feeds the exact existing URL back into Core's dialer.
		// Its signed query is never forwarded to an adapter for refresh.
		if parseErr != nil || (locator.RawQuery != "" && snapshot.AdapterID != "hls") || locator.Fragment != "" ||
			snapshot.Resource != nil || media.SessionRef != "" ||
			len(media.Headers) != 0 || media.RequestPolicy != nil ||
			len(media.Refresh) != 0 ||
			media.RefreshPolicy != nil || media.HistoricalAvailability != nil {
			return rejected()
		}
		if len(media.Metadata) != 0 {
			// A static manifest can include public channel identity. Only
			// carry the validated public schema, never opaque plugin state.
			var envelope map[string]sourceinfo.Public
			decoder := json.NewDecoder(bytes.NewReader(media.Metadata))
			decoder.DisallowUnknownFields()
			public, ok := sourceinfo.Read(media.Metadata)
			if !ok || public.Access == "age_restricted" || decoder.Decode(&envelope) != nil ||
				len(envelope) != 1 || !reflect.DeepEqual(envelope[sourceinfo.PublicKey], public) {
				return rejected()
			}
			media.Metadata, err = json.Marshal(envelope)
			if err != nil {
				return rejected()
			}
		}
		return cloneMediaSource(media), nil, false, nil
	}
	media, commit, err := m.prepareHandoverRefresh(ctx, snapshot, snapshot.Media)
	if err != nil || media.Type != "hls" || len(media.AdditionalStreams) != 0 ||
		snapshot.Media.SessionRef == "" || media.SessionRef != snapshot.Media.SessionRef {
		return rejected()
	}
	return media, commit, true, nil
}

// verifyChangedAdapterBoundary requires a byte-identical overlap with the
// immediately preceding committed segment. Sequence numbers alone can be
// reused by a different broadcast. A discontinuity or changed initialization
// segment is deliberately left to the original worker.
func (m *Manager) verifyChangedAdapterBoundary(ctx context.Context, recordingID string, recording *domain.Recording, playlist hls.MediaPlaylist, epoch uint64, next hls.MediaSegment, media adapterproto.MediaSource) bool {
	previous, overlap, ok := changedAdapterOverlap(recording, playlist, epoch, next)
	if !ok {
		return false
	}
	entry := &entry{recording: recording, media: cloneMediaSource(media)}
	payload, err := m.downloadObjectBufferedOnceAtGeneration(ctx, overlap.URI, overlap.ByteRange, recordingID, media, entry, 0)
	if err != nil || payload == nil {
		return false
	}
	defer payload.Release()
	result := payload.Result()
	return result.Size == previous.PayloadSize && result.SHA256 != "" && result.SHA256 == previous.SHA256
}

// Establish the cursor from the archive. The overlapping bytes are proved
// separately before the target can adopt it.
func (m *Manager) findChangedAdapterCandidate(ctx context.Context, recording *domain.Recording, playlist hls.MediaPlaylist) (uint64, hls.MediaSegment, bool, error) {
	if recording == nil || len(recording.Tracks) != 1 || recording.Tracks["main"] == nil {
		return 0, hls.MediaSegment{}, false, ErrHandoverUnavailable
	}
	track := recording.Tracks["main"]
	var last *domain.Segment
	for i := range track.Segments {
		segment := &track.Segments[i]
		if segment.SourceEpoch == track.SourceEpoch && (last == nil || segment.Sequence > last.Sequence) {
			last = segment
		}
	}
	if last == nil || last.Sequence == ^uint64(0) ||
		(track.HasLastObservedSequence && last.Sequence != track.LastObservedSequence) {
		return 0, hls.MediaSegment{}, false, ErrHandoverUnavailable
	}
	for _, segment := range playlist.Segments {
		if segment.Sequence != last.Sequence+1 || segment.DiscontinuitySequence != last.DiscontinuitySequence {
			continue
		}
		if segment.Gap || gapCoversCoordinate(recording, "main", track.SourceEpoch, segment.DiscontinuitySequence, segment.Sequence) {
			return 0, hls.MediaSegment{}, false, ErrHandoverUnavailable
		}
		if isShardedRecording(recording) {
			coordinate := archiveindex.Coordinate{SessionID: recording.SourceSessionID, TrackID: track.ID,
				SourceEpoch: track.SourceEpoch, DiscontinuitySequence: segment.DiscontinuitySequence,
				Sequence: segment.Sequence, Kind: archiveindex.ObjectMedia}
			_, err := m.store.LookupShardedMediaByCoordinate(ctx, recording.ID, coordinate)
			if !errors.Is(err, storage.ErrNotFound) {
				return 0, hls.MediaSegment{}, false, ErrHandoverUnavailable
			}
		}
		return track.SourceEpoch, cloneHandoverMediaSegment(segment), true, nil
	}
	return 0, hls.MediaSegment{}, false, nil
}

func changedAdapterOverlap(recording *domain.Recording, playlist hls.MediaPlaylist, epoch uint64, next hls.MediaSegment) (domain.Segment, hls.MediaSegment, bool) {
	fail := func() (domain.Segment, hls.MediaSegment, bool) {
		return domain.Segment{}, hls.MediaSegment{}, false
	}
	if recording == nil || len(recording.Tracks) != 1 || next.Sequence == 0 || next.Gap || next.Discontinuity {
		return fail()
	}
	track := recording.Tracks["main"]
	if track == nil || track.SourceEpoch != epoch {
		return fail()
	}
	if track.HasLastObservedSequence {
		var max uint64
		for _, segment := range playlist.Segments {
			if segment.Sequence > max {
				max = segment.Sequence
			}
		}
		if max < track.LastObservedSequence {
			return fail()
		}
	}
	capturedBySequence := make(map[uint64]*domain.Segment, len(track.Segments))
	var previous *domain.Segment
	for i := range track.Segments {
		segment := &track.Segments[i]
		if segment.SourceEpoch != epoch {
			continue
		}
		capturedBySequence[segment.Sequence] = segment
		if previous == nil || segment.Sequence > previous.Sequence {
			previous = segment
		}
	}
	if previous == nil || previous.SHA256 == "" || previous.PayloadSize <= 0 ||
		previous.Sequence != next.Sequence-1 || previous.DiscontinuitySequence != next.DiscontinuitySequence {
		return fail()
	}
	initID := ""
	if next.Init != nil {
		initID = initSegmentID(*next.Init, epoch, next.DiscontinuitySequence)
	}
	if previous.InitSegmentID != initID {
		return fail()
	}
	for _, segment := range playlist.Segments {
		// The live worker also checks URI identity for every overlapping
		// coordinate when observing its first playlist. A changed identity
		// would otherwise silently start a new epoch after ownership moves.
		if captured := capturedBySequence[segment.Sequence]; captured != nil {
			if captured.DiscontinuitySequence != segment.DiscontinuitySequence ||
				(captured.ProgramDateTime != nil && segment.ProgramTime != nil && !captured.ProgramDateTime.Equal(*segment.ProgramTime)) ||
				(captured.SourceURI != "" && segment.URI != "" && sourceURIIdentity(captured.SourceURI) != sourceURIIdentity(segment.URI)) {
				return fail()
			}
		}
		if segment.Sequence != previous.Sequence || segment.DiscontinuitySequence != previous.DiscontinuitySequence {
			continue
		}
		if segment.Gap || segment.URI == "" || !reflect.DeepEqual(segment.ByteRange, previous.ByteRange) ||
			(segment.ProgramTime != nil && previous.ProgramDateTime != nil && !segment.ProgramTime.Equal(*previous.ProgramDateTime)) {
			return fail()
		}
		overlapInit := ""
		if segment.Init != nil {
			overlapInit = initSegmentID(*segment.Init, epoch, segment.DiscontinuitySequence)
		}
		if overlapInit != initID {
			return fail()
		}
		return *previous, segment, true
	}
	return fail()
}
