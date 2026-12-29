package recorderengine_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/acquire"
	"github.com/integrated-recorder/core/internal/adapterhost"
	"github.com/integrated-recorder/core/internal/adapterproto"
	"github.com/integrated-recorder/core/internal/archivecatalog"
	"github.com/integrated-recorder/core/internal/domain"
	"github.com/integrated-recorder/core/internal/recorderengine"
	"github.com/integrated-recorder/core/internal/runtimehost/generation"
	"github.com/integrated-recorder/core/internal/runtimehost/recordingowner"
	"github.com/integrated-recorder/core/internal/runtimehost/resources"
	"github.com/integrated-recorder/core/internal/runtimeipc"
	"github.com/integrated-recorder/core/internal/storage"
)

type continuousTransport struct{ waiting chan string }
type continuousTail struct {
	request *http.Request
	waiting chan string
}

func (b continuousTail) Read([]byte) (int, error) {
	b.waiting <- b.request.URL.Path
	<-b.request.Context().Done()
	return 0, b.request.Context().Err()
}

func (s continuousTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	body := io.MultiReader(strings.NewReader("original"+req.URL.Path), continuousTail{req, s.waiting})
	return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(body), ContentLength: -1, Request: req}, nil
}

const streamEngineID = "e000000000000000000000000000000000-00000000000000000000000000000003"

type streamHost struct {
	*resources.RecordingOwnerAuthority
}

func (h streamHost) ClaimRecording(_ context.Context, id string) (recordingowner.Owner, error) {
	return h.Claim(streamEngineID, id)
}
func (h streamHost) ReleaseRecording(_ context.Context, owner recordingowner.Owner) error {
	return h.Release(streamEngineID, owner)
}

func TestManagedStreamRefusesCutoffAndSealsOriginalsOverIPC(t *testing.T) {
	transport := continuousTransport{waiting: make(chan string, 2)}
	root, err := os.MkdirTemp("/tmp", "ir-stream-ipc-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(root)
	store, err := storage.New(root)
	if err != nil {
		t.Fatal(err)
	}
	owners, err := recordingowner.Open(root)
	if err != nil {
		t.Fatal(err)
	}
	registry, err := generation.Open(filepath.Join(root, "runtime/state/generations.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err = registry.Stage(generation.Generation{ID: fixtureGenerationID, Version: "1.0.0", Commit: "test", InstalledAt: time.Now().UTC(),
		State: generation.StateStaging, ControlProtocol: 1, EngineProtocol: 1, ArchiveReadCompatibility: generation.CompatibilityRange{Minimum: 2, Maximum: 2}, ArchiveWriteFormat: 2}); err != nil {
		t.Fatal(err)
	}
	for _, step := range []func(string) error{registry.MarkVerified, registry.MarkReady, registry.Activate, registry.FinalizeActivation} {
		if err = step(fixtureGenerationID); err != nil {
			t.Fatal(err)
		}
	}
	authority, err := resources.NewRecordingOwnerAuthority(owners, registry)
	if err != nil {
		t.Fatal(err)
	}
	if err = authority.RegisterEngine(streamEngineID, fixtureGenerationID, fixtureWorkerInstanceID); err != nil {
		t.Fatal(err)
	}
	worker, err := acquire.NewManagerWithFencedRecovery(store, &http.Client{Transport: transport, Timeout: 10 * time.Second}, nil, func(context.Context, string) error { return nil }, owners, owners)
	if err != nil {
		t.Fatal(err)
	}
	engine, err := recorderengine.New(worker, &adapterhost.Host{}, fixtureGenerationID, fixtureWorkerInstanceID)
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close(context.Background())
	if err = engine.ConfigureRecordingOwnerClient(streamHost{authority}); err != nil {
		t.Fatal(err)
	}
	catalog, err := archivecatalog.Open(filepath.Join(root, "catalog"))
	if err != nil {
		t.Fatal(err)
	}
	if err = engine.ConfigureArchiveCatalog(catalog); err != nil {
		t.Fatal(err)
	}
	token := bytes.Repeat([]byte{13}, 32)
	socket := filepath.Join(root, "engine.sock")
	srv, err := runtimeipc.NewServer(socket, fixtureGenerationID, token, engine)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx) }()
	defer func() {
		cancel()
		select {
		case err := <-done:
			if err != nil && !errors.Is(err, context.Canceled) {
				t.Errorf("IPC: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Error("IPC failed to stop")
		}
	}()
	client, err := runtimeipc.NewClient(socket, fixtureGenerationID, token, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	manager, err := recorderengine.NewManagerClient(client)
	if err != nil {
		t.Fatal(err)
	}
	media := adapterproto.MediaSource{Type: "stream", ManifestURL: "https://fixture.example/main",
		AdditionalStreams: []adapterproto.StreamTrack{{TrackID: "audio", URL: "https://fixture.example/audio"}}}
	r, err := manager.StartResolved(ctx, "fixture", media, nil, "originals", nil)
	if err != nil {
		t.Fatal(err)
	}
	if r.UnitKind != domain.UnitBytes || len(r.Tracks) != 2 {
		t.Fatal("stream shape lost at IPC boundary")
	}
	for range 2 {
		select {
		case <-transport.waiting:
		case <-time.After(time.Second):
			t.Fatal("stream did not start")
		}
	}
	owner, err := owners.Current(r.ID)
	if err != nil || owner.EngineGeneration != fixtureGenerationID || len(registry.Snapshot().Leases) != 1 {
		t.Fatal("unexpected stream owner lifecycle")
	}
	if err := manager.RequestHandoverCutoff(ctx, r.ID, owner); !errors.Is(err, recorderengine.ErrHandoverOperation) {
		t.Fatalf("unexpected handover result: %v", err)
	}
	if active, err := manager.Get(r.ID); err != nil || active.State != domain.StateRecording {
		t.Fatalf("failed handover interrupted existing stream: %v", err)
	}
	if _, err := manager.Stop(r.ID); err != nil {
		t.Fatal(err)
	}
	if len(registry.Snapshot().Leases) != 0 {
		t.Fatal("original owner not released exactly once")
	}
	header, err := store.LoadRecordingReadOnly(r.ID)
	if err != nil || header.State != domain.StateStopped {
		t.Fatalf("stored stream state: %v", err)
	}
	for _, track := range []string{"main", "audio"} {
		var out bytes.Buffer
		err = store.VisitOriginal(ctx, header, track, func(b []byte) error { _, e := out.Write(b); return e })
		if err != nil || out.String() != "original/"+track {
			t.Fatalf("stopped track %s: %v", track, err)
		}
	}
	if _, err = manager.CompleteRecording(ctx, r.ID); err != nil {
		t.Fatal(err)
	}
	if err = manager.SealArchiveContext(ctx, r.ID); err != nil {
		t.Fatal(err)
	}
	head, err := catalog.Head(ctx, r.ArchiveID)
	if err != nil || len(head.Content.Objects) != 2 {
		t.Fatalf("stream seal: %v", err)
	}
	if len(registry.Snapshot().Leases) != 0 {
		t.Fatal("terminal operation leaked the generation lease")
	}
}
