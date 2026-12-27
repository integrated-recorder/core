package management

import (
	"errors"
	"os"
	"path/filepath"
	"strings"

	"github.com/integrated-recorder/core/internal/sourceinfo"
)

const sourceDirectory = "sources-v1"

var errSource = errors.New("recording source projection unavailable")
var errDifferentAdapter = errors.New("recording source belongs to another adapter")

type sourceDocument struct {
	RecordingID string            `json:"recording_id"`
	AdapterID   string            `json:"adapter_id"`
	Source      sourceinfo.Source `json:"source"`
}

// Source files are optional read models. A missing file is a legitimate
// unclassified (including legacy) recording. Keep failures out of startup
// recovery and load contents only for records being queried.
func (s *Store) sourceLocked(id, adapterID string) (*sourceinfo.Source, error) {
	if s.forgetting[id] {
		return nil, errSource
	}
	if s.sources == nil {
		entries, err := os.ReadDir(filepath.Join(s.root, sourceDirectory))
		if err != nil {
			return nil, errSource
		}
		s.sources = make(map[string]*sourceDocument, len(entries))
		for _, entry := range entries {
			if name, ok := strings.CutSuffix(entry.Name(), ".json"); ok && recordingIDRE.MatchString(name) {
				s.sources[name] = nil
			}
		}
	}
	d, exists := s.sources[id]
	if !exists {
		return nil, nil
	}
	if d == nil {
		b, err := readProjection(s.sourcePath(id))
		if err != nil || len(b) > 32<<10 {
			return nil, errSource
		}
		d = &sourceDocument{}
		if decodeStrict(b, d) != nil || d.RecordingID != id || !d.Source.Valid(d.AdapterID) {
			return nil, errSource
		}
		s.sources[id] = d
	}
	if d.AdapterID != adapterID {
		return nil, errDifferentAdapter
	}
	src := d.Source
	if src.StartedAt != nil {
		t := *src.StartedAt
		src.StartedAt = &t
	}
	return &src, nil
}

func (s *Store) sourcePath(id string) string {
	return filepath.Join(s.root, sourceDirectory, id+".json")
}

func (s *Store) RecordingSource(id, adapterID string) (*sourceinfo.Source, error) {
	if validRecordingID(id) != nil {
		return nil, errSource
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sourceLocked(id, adapterID)
}

// FindRecordingSource only considers validated projections for this adapter.
// A different adapter is an ordinary miss during a cross-adapter search.
// Missing legacy metadata is also a miss, but unreadable data is an error.
func (s *Store) FindRecordingSource(id, adapterID string) (*sourceinfo.Source, error) {
	source, err := s.RecordingSource(id, adapterID)
	if errors.Is(err, errDifferentAdapter) {
		return nil, nil
	}
	return source, err
}

// RecordSource never writes source URLs, raw adapter state or archive files.
// Refuse to change the identity of an already classified recording.
func (s *Store) RecordSource(id, adapterID string, src sourceinfo.Source) error {
	if validRecordingID(id) != nil || !validIdentifier(adapterID, 64) || !src.Valid(adapterID) {
		return errSource
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	existing, err := s.sourceLocked(id, adapterID)
	if err != nil {
		return err
	}
	if existing != nil {
		if existing.ChannelKey != src.ChannelKey || existing.BroadcastKey != src.BroadcastKey {
			return errSource
		}
		return nil
	}
	if src.StartedAt != nil {
		t := *src.StartedAt
		src.StartedAt = &t
	}
	d := &sourceDocument{RecordingID: id, AdapterID: adapterID, Source: src}
	if err := s.write(s.sourcePath(id), d); err != nil {
		return errSource
	}
	s.sources[id] = d
	return nil
}
