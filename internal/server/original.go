package server

import (
	"archive/zip"
	"errors"
	"io"
	"net/http"
	"sort"
	"strconv"
	"time"

	"github.com/integrated-recorder/core/internal/domain"
)

// originalRecording exports the exact bytestream, including packet framing.
// It never concatenates an HLS object graph or transcodes opaque content.
func (s *Server) originalRecording(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !validRecordingPathID(id) {
		http.NotFound(w, r)
		return
	}
	lock := s.productLock(id)
	lock.RLock()
	defer lock.RUnlock()
	header, ok, err := s.shardedHeader(r.Context(), id)
	if err != nil {
		writeStorageError(w, err)
		return
	}
	if !ok || header.UnitKind == domain.UnitSegment || !header.UnitKind.Valid() {
		writeError(w, http.StatusNotFound, "recording has no continuous original")
		return
	}
	if header.State == domain.StateRecording || header.ShardedArchive == nil || header.ShardedArchive.MediaCount == 0 {
		writeError(w, http.StatusConflict, "original is available after a stream with captured data stops")
		return
	}
	filename := id
	if header.State == domain.StateInterrupted {
		filename += ".partial"
	}
	tracks := make([]string, 0, len(header.Tracks))
	for name, track := range header.Tracks {
		if track != nil && track.MediaCount > 0 {
			tracks = append(tracks, name)
		}
	}
	sort.Strings(tracks)
	serveOriginal(w, r, filename, header.UnitKind, header.ShardedArchive.PayloadBytes, len(header.Tracks) > 1, func(visit func(string, []byte) error) error {
		for _, track := range tracks {
			if err := s.storage.VisitOriginal(r.Context(), header, track, func(data []byte) error {
				return visit(track, data)
			}); err != nil {
				return err
			}
		}
		return nil
	})
}

// A single original is returned verbatim. For separate representations, ZIP
// is a streaming download projection only. Each entry uses Store (no codec,
// compression or rewriting). No local archive or temporary file is created.
func serveOriginal(w http.ResponseWriter, r *http.Request, filename string, kind domain.UnitKind, size uint64, multi bool, produce func(func(string, []byte) error) error) {
	contentType := "application/octet-stream"
	switch {
	case multi:
		filename += ".zip"
		contentType = "application/zip"
	case kind == domain.UnitMPEGTS:
		filename += ".ts"
	case kind == domain.UnitPackets:
		filename += ".packets"
	default:
		filename += ".bin"
	}
	if err := http.NewResponseController(w).SetWriteDeadline(time.Time{}); err != nil && !errors.Is(err, http.ErrNotSupported) {
		writeError(w, http.StatusInternalServerError, "original could not be streamed")
		return
	}
	var output io.Writer = w
	var bundle *zip.Writer
	var previous string
	var sent uint64
	entries := 0
	started := false
	err := produce(func(track string, data []byte) error {
		if len(data) == 0 || uint64(len(data)) > size-sent || track == "" {
			return io.ErrUnexpectedEOF
		}
		if track != previous {
			entries++
			if entries > domain.MaxStreamTracks || track < previous ||
				(multi && !domain.ValidStreamTrackID(track)) || (!multi && entries > 1) {
				return errors.New("invalid original track")
			}
		}
		if !started {
			w.Header().Set("Content-Disposition", `attachment; filename="`+filename+`"`)
			w.Header().Set("Content-Type", contentType)
			w.Header().Set("X-Content-Type-Options", "nosniff")
			w.Header().Set("Cache-Control", "private, no-store")
			if multi {
				bundle = zip.NewWriter(w)
			} else {
				w.Header().Set("Content-Length", strconv.FormatUint(size, 10))
			}
			started = true
		}
		if multi && previous != track {
			var err error
			output, err = bundle.CreateHeader(&zip.FileHeader{Name: track + ".bin", Method: zip.Store})
			if err != nil {
				return err
			}
		}
		previous = track
		n, err := output.Write(data)
		if err == nil && n != len(data) {
			return io.ErrShortWrite
		}
		sent += uint64(n)
		return err
	})
	if err == nil && sent == size && started {
		if bundle != nil && bundle.Close() != nil {
			panic(http.ErrAbortHandler)
		}
		return
	}
	// Never finish a failed ZIP or append a JSON error to media. For a single
	// original the advertised length already makes a truncated response fail.
	if started {
		if multi {
			panic(http.ErrAbortHandler)
		}
		return
	}
	if r.Context().Err() == nil {
		writeError(w, http.StatusServiceUnavailable, "original recording could not be verified")
	}
}
