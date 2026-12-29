package acquire_test

import (
	"archive/zip"
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/acquire"
	"github.com/integrated-recorder/core/internal/adapterhost"
	"github.com/integrated-recorder/core/internal/adapterproto"
	"github.com/integrated-recorder/core/internal/domain"
	"github.com/integrated-recorder/core/internal/pluginconfig"
	"github.com/integrated-recorder/core/internal/server"
	"github.com/integrated-recorder/core/internal/storage"
)

const producerToken = "private-test-reference-"
const producerSetting = "synthetic-open-setting"

// This opt-in test exercises the separately compiled adapter-sdk-go example
// without introducing any SDK dependency in Core.
func TestExternalSDKStreamArchive(t *testing.T) {
	path := os.Getenv("IR_EXTERNAL_STREAM_ADAPTER_BINARY")
	if path == "" {
		t.Skip("set IR_EXTERNAL_STREAM_ADAPTER_BINARY to the adapter-sdk-go examples/media-stream executable")
	}
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0111 == 0 {
		t.Fatal("expected a compiled SDK example")
	}
	executable, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "integrated-recorder-adapter-example-memory-stream"), executable, 0700); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	host, err := adapterhost.Discover(ctx, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer host.Close()
	store, err := storage.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	m, err := acquire.NewManager(store, nil, host, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close(ctx)
	r, err := m.Start(ctx, "example-memory-stream", json.RawMessage(`{}`), nil, "")
	if err != nil {
		t.Fatal(err)
	}
	for r.State == domain.StateRecording {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
		r, err = m.GetManagementHeader(ctx, r.ID)
		if err != nil {
			t.Fatal(err)
		}
	}
	var got bytes.Buffer
	err = store.VisitOriginal(ctx, r, "main", func(data []byte) error { _, err := got.Write(data); return err })
	if err != nil || r.State != domain.StateCompleted || r.UnitKind != domain.UnitBytes || got.String() != "Integrated Recorder SDK stream fixture\n" {
		t.Fatalf("state=%s size=%d verification=%v", r.State, got.Len(), err)
	}
}

func producerBytes() []byte {
	return bytes.Repeat([]byte{0, 5, 0, 1, 2, 3, 4, 0, 0}, 40000)
}

// A real protocol-v1 child process. It intentionally cannot run resolve and
// media.open in the same instance. No HTTP listener or playlist is involved.
func runProducerHelper() int {
	scanner := bufio.NewReader(os.Stdin)
	var sent uint64
	var mode string
	var data []byte
	var handledResolve bool
	var rtc loopbackRTP
	defer rtc.close()
	for {
		req, err := adapterproto.ReadRequest(scanner)
		if err != nil {
			return 1
		}
		var result any
		switch req.Method {
		case adapterproto.MethodDescribe:
			result = adapterproto.Descriptor{
				ID: "producer", Name: "Producer", Version: "1", ProtocolVersion: 1,
				Capabilities: []string{"resolve", "media_stream"}, MediaTypes: []string{"stream", "packet_stream"},
				InputSchema: adapterproto.Schema{Fields: []adapterproto.Field{{Key: "mode", Control: "text", Label: "Mode", Required: true}}},
				ConfigurationSchema: adapterproto.Schema{Fields: []adapterproto.Field{
					{Key: "profile", Control: "text", Label: "Profile"},
					{Key: "test_key", Control: "secret", Label: "Fixture only"},
				}},
			}
		case adapterproto.MethodResolve:
			handledResolve = true
			var params adapterproto.ResolveParams
			var input struct {
				Mode string `json:"mode"`
			}
			if json.Unmarshal(req.Params, &params) != nil || json.Unmarshal(params.Input, &input) != nil {
				return 2
			}
			kind := "stream"
			if input.Mode == "packets" || input.Mode == "rtc" {
				kind = "packet_stream"
			}
			source := adapterproto.MediaSource{Type: kind, StreamRef: producerToken + input.Mode}
			if input.Mode == "multi" {
				source.AdditionalStreams = []adapterproto.StreamTrack{{TrackID: "audio", StreamRef: producerToken + "audio"}}
			}
			result = source
		case adapterproto.MethodMediaOpen:
			var open adapterproto.MediaOpenParams
			if handledResolve || mode != "" || json.Unmarshal(req.Params, &open) != nil || !strings.HasPrefix(open.StreamRef, producerToken) {
				return 3
			}
			if string(open.Configuration["profile"]) != `"source"` || len(open.Secrets) != 1 ||
				open.Secrets["test_key"] != producerSetting || len(open.State) != 1 || open.State[0].Resource != nil {
				return 12
			}
			mode = strings.TrimPrefix(open.StreamRef, producerToken)
			if mode == "rtc" {
				if rtc.start() != nil {
					return 8
				}
			} else if mode == "audio" {
				data = []byte("independent audio")
			} else {
				data = producerBytes()
			}
			result = adapterproto.MediaOpenResult{Ready: true}
		case adapterproto.MethodMediaRead:
			var pull adapterproto.MediaReadParams
			if mode == "" || json.Unmarshal(req.Params, &pull) != nil || pull.Offset != sent || pull.Limit <= 0 || pull.Limit > adapterproto.MaxMediaReadBytes {
				return 4
			}
			if mode == "stall" && sent > 0 {
				if os.WriteFile(os.Getenv("IR_PULL_MARK"), []byte("ready"), 0600) != nil {
					return 5
				}
				time.Sleep(time.Minute)
			}
			if mode == "rtc" {
				wire, err := rtc.next()
				if err != nil || len(wire) > pull.Limit {
					return 9
				}
				// Independent reference at the receiver, before the IPC boundary.
				f, err := os.OpenFile(os.Getenv("IR_PULL_MARK")+".rtp", os.O_APPEND|os.O_WRONLY|os.O_CREATE, 0600)
				if err != nil {
					return 10
				}
				_, err = f.Write(wire)
				if f.Close() != nil || err != nil {
					return 11
				}
				result = adapterproto.MediaReadResult{Offset: sent, Data: wire, EOF: rtc.sequence == loopbackPacketCount}
				sent += uint64(len(wire))
				break
			}
			n := min(pull.Limit, len(data), 19001)
			if sent == 0 {
				n = 1
			} // split the first packet's length prefix
			offset := sent
			if mode == "bad" && sent > 0 {
				offset++
			}
			result = adapterproto.MediaReadResult{Offset: offset, Data: data[:n], EOF: n == len(data)}
			data = data[n:]
			sent += uint64(n)
		case adapterproto.MethodShutdown:
			result = struct{}{}
		default:
			return 6
		}
		resp, err := adapterproto.Success(req.ID, result)
		if err != nil || adapterproto.WriteResponse(os.Stdout, resp) != nil {
			return 7
		}
		if req.Method == adapterproto.MethodShutdown {
			return 0
		}
	}
}

func TestProducerMediaLifecycle(t *testing.T) {
	for _, scenario := range []string{"stop", "shutdown", "webrtc"} {
		t.Run(scenario, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			dir, root := t.TempDir(), t.TempDir()
			bin, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			mark := filepath.Join(dir, "admitted")
			script := "#!/bin/sh\nIR_ACQUIRE_ADAPTER_HELPER=producer IR_PULL_MARK=" + shellQuote(mark) + " exec " + shellQuote(bin) + "\n"
			if err := os.WriteFile(filepath.Join(dir, "integrated-recorder-adapter-producer"), []byte(script), 0700); err != nil {
				t.Fatal(err)
			}
			c, s, err := pluginconfig.NewTypedFileStores(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			conf, err := pluginconfig.NewService(c, s)
			if err != nil {
				t.Fatal(err)
			}
			host, err := adapterhost.Discover(ctx, dir, conf)
			if err != nil {
				t.Fatal(err)
			}
			defer host.Close()
			schema, err := host.Schema("producer", nil)
			if err != nil {
				t.Fatal(err)
			}
			for _, id := range []string{"unrelated", "producer"} {
				key := producerSetting
				if id != "producer" {
					key = "other-configuration"
				}
				if err := conf.Put(pluginconfig.Scope{PluginID: id}, schema,
					map[string]json.RawMessage{"profile": json.RawMessage(`"source"`)},
					map[string]string{"test_key": key}); err != nil {
					t.Fatal(err)
				}
			}
			store, err := storage.New(root)
			if err != nil {
				t.Fatal(err)
			}
			m, err := acquire.NewManager(store, nil, host, func(context.Context, string) error {
				t.Error("producer reached URL resolver")
				return errors.New("no URL accepted")
			})
			if err != nil {
				t.Fatal(err)
			}
			defer m.Close(ctx)
			api := server.NewWithOptions(m, host, conf, server.Options{Storage: store})
			create := func(mode string) string {
				t.Helper()
				resp := httptest.NewRecorder()
				body := fmt.Sprintf(`{"adapter_id":"producer","input":{"mode":%q}}`, mode)
				api.ServeHTTP(resp, httptest.NewRequest(http.MethodPost, "/api/recordings", strings.NewReader(body)))
				var rec domain.Recording
				if resp.Code != 201 || json.Unmarshal(resp.Body.Bytes(), &rec) != nil || rec.ID == "" ||
					bytes.Contains(resp.Body.Bytes(), []byte(producerToken)) || bytes.Contains(resp.Body.Bytes(), []byte(producerSetting)) {
					t.Fatalf("producer rejected or exposed reference: %d", resp.Code)
				}
				return rec.ID
			}
			var multiID string
			original := func(id string, state domain.RecordingState, want []byte) {
				t.Helper()
				for {
					h, err := m.GetManagementHeader(ctx, id)
					if err != nil {
						t.Fatal(err)
					}
					if h.State != domain.StateRecording {
						if h.State != state || h.Adapter == nil || h.Adapter.Fingerprint == "" {
							t.Fatalf("state %s, expected %s, error %s", h.State, state, h.LastError)
						}
						break
					}
					select {
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					case <-time.After(10 * time.Millisecond):
					}
				}
				resp := httptest.NewRecorder()
				api.ServeHTTP(resp, httptest.NewRequest(http.MethodGet, "/api/recordings/"+id+"/original", nil))
				if id == multiID {
					bundle, err := zip.NewReader(bytes.NewReader(resp.Body.Bytes()), int64(resp.Body.Len()))
					if err != nil || resp.Header().Get("Content-Type") != "application/zip" || resp.Code != http.StatusOK || len(bundle.File) != 2 {
						t.Fatalf("multi-stream archive: %d %v", resp.Code, err)
					}
					for i, entry := range bundle.File {
						file, err := entry.Open()
						if err != nil {
							t.Fatal(err)
						}
						got, err := io.ReadAll(file)
						closeErr := file.Close()
						if err != nil || closeErr != nil || entry.Method != zip.Store ||
							(i == 0 && (entry.Name != "audio.bin" || string(got) != "independent audio")) ||
							(i == 1 && (entry.Name != "main.bin" || !bytes.Equal(got, want))) {
							t.Fatalf("incorrect original for entry %d", i)
						}
					}
					return
				}
				if want == nil {
					var err error
					want, err = os.ReadFile(mark + ".rtp")
					if err != nil || len(want) < loopbackPacketCount*17 {
						t.Fatalf("missing WebRTC reference: %v", err)
					}
					t.Logf("receiver: %d RTP packets, %d framed bytes", loopbackPacketCount, len(want))
				}
				if resp.Code != 200 || !bytes.Equal(resp.Body.Bytes(), want) {
					t.Fatalf("original status=%d size=%d want %d", resp.Code, resp.Body.Len(), len(want))
				}
			}
			if scenario == "webrtc" {
				original(create("rtc"), domain.StateCompleted, nil)
				return
			}
			badPin, err := host.Provenance("producer")
			if err != nil {
				t.Fatal(err)
			}
			badPin.Fingerprint = "changed"
			if _, err = m.StartResolved(ctx, "producer", adapterproto.MediaSource{Type: "stream", StreamRef: producerToken + "test"}, nil, "", &badPin); err == nil {
				t.Fatal("different adapter accepted")
			}
			stall := create("stall")
			for {
				if _, err := os.Stat(mark); err == nil {
					break
				}
				select {
				case <-ctx.Done():
					t.Fatal("read did not start")
				case <-time.After(10 * time.Millisecond):
				}
			}
			if !errors.Is(host.SetEnabled("producer", false), adapterhost.ErrAdapterBusy) {
				t.Fatal("disabled live producer")
			}
			if scenario == "stop" {
				// This must work while the first process is blocked on a pull.
				original(create("packets"), domain.StateCompleted, producerBytes())
				multiID = create("multi")
				original(multiID, domain.StateCompleted, producerBytes())
				original(create("bad"), domain.StateInterrupted, producerBytes()[:1])
				if _, err := m.StopContext(ctx, stall); err != nil {
					t.Fatal(err)
				}
			} else if err := m.Close(ctx); err != nil {
				t.Fatal(err)
			}
			original(stall, domain.StateStopped, producerBytes()[:1])
			if err := host.SetEnabled("producer", false); err != nil {
				t.Fatal(err)
			}
			err = filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
				if err != nil || d.IsDir() {
					return err
				}
				f, err := os.Open(path)
				if err != nil {
					return err
				}
				defer f.Close()
				raw, err := io.ReadAll(f)
				if bytes.Contains(raw, []byte(producerToken)) || bytes.Contains(raw, []byte(producerSetting)) {
					return errors.New("producer reference or private setting persisted with recording")
				}
				return err
			})
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}
