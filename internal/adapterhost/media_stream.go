package adapterhost

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/integrated-recorder/core/internal/adapterproto"
)

var errMediaStream = errors.New("adapter media stream failed")

// OpenMediaStream runs one producer per track. A blocked read must never
// occupy the control process used by resolve, watch, metadata and other users.
// No command, path or connection address comes from the media reference.
func (h *Host) OpenMediaStream(ctx context.Context, id string, resource *adapterproto.ResourceRef, media adapterproto.MediaSource) (io.ReadCloser, error) {
	d, err := h.Descriptor(id)
	if err != nil || media.StreamRef == "" || validateMediaForDescriptor(d, media) != nil ||
		adapterproto.ValidateResourceRefForDescriptor(d, resource) != nil {
		return nil, errMediaStream
	}
	e, err := h.entryFor(id)
	if err != nil {
		return nil, err
	}
	p, err := h.startProducer(ctx, e)
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithCancel(ctx)
	reader := &mediaReader{ctx: ctx, cancel: cancel, entry: e, process: p}
	child, err := describeProcess(ctx, p)
	if err != nil || child.ID != d.ID || child.Version != d.Version || descriptorFingerprint(child) != e.baseFingerprint {
		_ = reader.Close()
		return nil, errMediaStream
	}
	params, err := h.producerParams(id, resource, media)
	if err != nil {
		_ = reader.Close()
		return nil, errMediaStream
	}
	openCtx, stop := context.WithTimeout(ctx, defaultCallTimeout)
	defer stop()
	raw, err := p.call(openCtx, adapterproto.MethodMediaOpen, params)
	var result adapterproto.MediaOpenResult
	if err != nil || json.Unmarshal(raw, &result) != nil || !result.Ready {
		_ = reader.Close()
		return nil, errMediaStream
	}
	return reader, nil
}

// Recompose the same resource-scoped configuration as resolve, only after
// the dedicated process matches the pinned adapter. Adapter credentials
// and state must never be smuggled into a stream_ref or track URL.
func (h *Host) producerParams(id string, resource *adapterproto.ResourceRef, media adapterproto.MediaSource) (adapterproto.MediaOpenParams, error) {
	params := adapterproto.MediaOpenParams{Type: media.Type, StreamRef: media.StreamRef, Resource: cloneResourceRef(resource)}
	effective, err := h.effective(id, resource)
	if err != nil {
		return params, err
	}
	schema, err := h.Schema(id, resource)
	if err != nil {
		return params, err
	}
	params.Configuration, params.Secrets, err = effectiveConfiguration(schema, effective, true)
	if err != nil {
		return params, err
	}
	params.State, err = h.stateDocuments(id, resource)
	return params, err
}

// Serialize registration with disable and shutdown, not with the live stream.
func (h *Host) startProducer(ctx context.Context, e *entry) (*process, error) {
	e.opMu.Lock()
	defer e.opMu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if h.isClosed() {
		return nil, ErrAdapterHostClosed
	}
	e.stateMu.Lock()
	defer e.stateMu.Unlock()
	switch {
	case e.disabled:
		return nil, ErrAdapterDisabled
	case e.restartRejected:
		return nil, ErrAdapterRestartRejected
	case e.restarting:
		return nil, ErrAdapterBusy
	}
	p, err := startAdapterCommand(producerCommand(e.path))
	if err != nil {
		return nil, errMediaStream
	}
	if e.mediaProcesses == nil {
		e.mediaProcesses = make(map[*process]struct{})
	}
	e.mediaProcesses[p] = struct{}{}
	return p, nil
}

type mediaReader struct {
	ctx       context.Context
	cancel    context.CancelFunc
	entry     *entry
	process   *process
	closeOnce sync.Once
	offset    uint64
	eof       bool
}

func (r *mediaReader) Read(buf []byte) (int, error) {
	if len(buf) == 0 {
		return 0, nil
	}
	if r.eof {
		return 0, io.EOF
	}
	limit := min(len(buf), adapterproto.MaxMediaReadBytes)
	// Per pull, never an overall timeout on the recording.
	ctx, cancel := context.WithTimeout(r.ctx, 25*time.Second)
	defer cancel()
	raw, err := r.process.call(ctx, adapterproto.MethodMediaRead, adapterproto.MediaReadParams{Offset: r.offset, Limit: limit})
	if err != nil {
		return 0, errMediaStream
	}
	n, eof, err := decodeMediaRead(raw, r.offset, buf[:limit])
	if err != nil {
		return 0, err
	}
	r.offset += uint64(n)
	r.eof = eof
	if eof {
		return n, io.EOF
	}
	return n, nil
}

func decodeMediaRead(raw json.RawMessage, offset uint64, dst []byte) (int, bool, error) {
	maxEncoded := base64.StdEncoding.EncodedLen(len(dst))
	if len(raw) > maxEncoded+256 {
		return 0, false, errMediaStream
	}
	// Struct decoding silently accepts duplicate and case-folded fields.
	// Ambiguous offsets and end markers must not advance a canonical stream.
	var position *uint64
	var eof *bool
	var encoded *string
	dec := json.NewDecoder(bytes.NewReader(raw))
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		return 0, false, errMediaStream
	}
	for dec.More() {
		key, err := dec.Token()
		if err != nil {
			return 0, false, errMediaStream
		}
		switch key {
		case "offset":
			if position != nil || dec.Decode(&position) != nil || position == nil || *position != offset {
				return 0, false, errMediaStream
			}
		case "eof":
			if eof != nil || dec.Decode(&eof) != nil || eof == nil {
				return 0, false, errMediaStream
			}
		case "data":
			if encoded != nil || dec.Decode(&encoded) != nil || encoded == nil ||
				len(*encoded) > maxEncoded || strings.ContainsAny(*encoded, "\r\n") {
				return 0, false, errMediaStream
			}
		default:
			return 0, false, errMediaStream
		}
	}
	if tok, err := dec.Token(); err != nil || tok != json.Delim('}') || position == nil || eof == nil ||
		len(bytes.TrimSpace(raw[dec.InputOffset():])) != 0 {
		return 0, false, errMediaStream
	}
	if encoded == nil || len(*encoded) == 0 {
		if !*eof {
			return 0, false, errMediaStream
		}
		return 0, true, nil
	}
	data, err := base64.StdEncoding.Strict().DecodeString(*encoded)
	if err != nil || len(data) > len(dst) || offset+uint64(len(data)) < offset {
		return 0, false, errMediaStream
	}
	return copy(dst, data), *eof, nil
}

func (r *mediaReader) Close() error {
	r.closeOnce.Do(func() {
		r.cancel()
		r.process.shutdown()
		r.entry.stateMu.Lock()
		delete(r.entry.mediaProcesses, r.process)
		r.entry.stateMu.Unlock()
	})
	return nil
}
