package bootstrap

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/plugintrust"
	"github.com/integrated-recorder/core/internal/runtimehost/generation"
	"github.com/integrated-recorder/core/internal/runtimehost/storagecatalog"
	"github.com/integrated-recorder/core/internal/storageproto"
)

func (f startupStorageCatalogFixture) UpdateStorageInstanceSet(id, setID string) error {
	instance, err := f.LoadStorageInstance(id)
	if err != nil {
		return err
	}
	instance.DesiredSetID = setID
	f.instances[id] = instance
	return nil
}

func TestLiveStorageRecoversNamedLocalPinAfterCommit(t *testing.T) {
	bundled := plugintrust.NewBundled()
	active := storagecatalog.Set{ID: "active", Attestation: &bundled,
		Artifact: storagecatalog.Artifact{ID: "local", Digest: "new", Version: "0.2.8", ProtocolVersion: storageproto.Version},
		Config:   storagecatalog.SetConfig{Values: map[string]json.RawMessage{"root": json.RawMessage(`"/archive"`)}},
	}
	prior := active
	prior.ID, prior.Artifact.Digest, prior.Artifact.Version = "prior", "old", "0.2.7"
	instance := storagecatalog.StorageInstance{ID: "named", ProviderID: "local", DesiredSetID: prior.ID}
	state := generation.Snapshot{ActiveGenerationID: "g", Generations: map[string]generation.Generation{
		"g": {ID: "g", State: generation.StateActive, StorageProviderSetID: active.ID, StorageInstanceID: instance.ID},
	}}
	catalog := startupStorageCatalogFixture{sets: map[string]storagecatalog.Set{active.ID: active, prior.ID: prior},
		instances: map[string]storagecatalog.StorageInstance{instance.ID: instance}}
	id, _, err := resolveStartupStoragePin(catalog, state, active.ID)
	if err != nil || id != active.ID || catalog.instances[instance.ID].DesiredSetID != active.ID {
		t.Fatalf("committed provider reverted after restart: %s %v", id, err)
	}
	prior.Config.Values = map[string]json.RawMessage{"root": json.RawMessage(`"/different"`)}
	catalog.sets[prior.ID], catalog.instances[instance.ID] = prior, instance
	id, _, err = resolveStartupStoragePin(catalog, state, active.ID)
	if err != nil || id != active.ID || catalog.instances[instance.ID].DesiredSetID != prior.ID {
		t.Fatalf("pending root edit was activated or overwritten: %s %v", id, err)
	}
}

func TestLiveStorageSetsCompatible(t *testing.T) {
	official := plugintrust.NewOfficialRegistry(plugintrust.FirstParty)
	bundled := plugintrust.NewBundled()
	custom := plugintrust.NewCustomRegistry()
	makeSet := func(id string, att *plugintrust.Attestation) storagecatalog.Set {
		return storagecatalog.Set{
			Artifact:    storagecatalog.Artifact{ID: id, ProtocolVersion: storageproto.Version},
			Attestation: att,
			Config:      storagecatalog.SetConfig{Values: map[string]json.RawMessage{"root": json.RawMessage(`"/data/recordings"`)}},
		}
	}
	for _, id := range []string{"local", "nfs"} {
		t.Run(id, func(t *testing.T) {
			att := &official
			if id == "local" {
				att = &bundled
			}
			from, next := makeSet(id, att), makeSet(id, att)
			from.Artifact.Digest, next.Artifact.Digest = "old", "new"
			if !liveStorageSetsCompatible(from, next) {
				t.Fatal("same trusted provider and config rejected")
			}
			for name, change := range map[string]func(*storagecatalog.Set){
				"root": func(s *storagecatalog.Set) {
					s.Config.Values = map[string]json.RawMessage{"root": json.RawMessage(`"/other"`)}
				},
				"secret":   func(s *storagecatalog.Set) { s.Config.Secrets = map[string]string{"password": "changed"} },
				"provider": func(s *storagecatalog.Set) { s.Artifact.ID = "different" },
				"protocol": func(s *storagecatalog.Set) { s.Artifact.ProtocolVersion++ },
				"trust":    func(s *storagecatalog.Set) { s.Attestation = &custom },
			} {
				t.Run(name, func(t *testing.T) {
					bad := next
					change(&bad)
					if liveStorageSetsCompatible(from, bad) {
						t.Fatal("unsafe replacement accepted")
					}
				})
			}
		})
	}
	if liveStorageSetsCompatible(makeSet("nfs", &custom), makeSet("nfs", &custom)) {
		t.Fatal("custom NFS accepted")
	}
	if liveStorageSetsCompatible(makeSet("other", nil), makeSet("other", nil)) ||
		liveStorageSetsCompatible(makeSet("other", &official), makeSet("other", &official)) {
		t.Fatal("provider without a cross-version contract accepted")
	}
}

func TestLiveStorageCompatiblePinIdentity(t *testing.T) {
	c := &updateController{}
	from := generation.Generation{StorageProviderSetID: "same", StorageInstanceID: "instance"}
	to := from
	if !c.liveStorageCompatible(from, to) {
		t.Fatal("identical pins rejected")
	}
	to.StorageInstanceID = "other"
	if c.liveStorageCompatible(from, to) {
		t.Fatal("different instances accepted")
	}
	to = from
	to.StorageProviderSetID = ""
	if c.liveStorageCompatible(from, to) {
		t.Fatal("missing pin accepted")
	}
}

func TestLiveStoragePromotionPreservesPinnedGeneration(t *testing.T) {
	f := newControllerFixture(t, false)
	c := f.controller
	catalog, err := storagecatalog.Open(filepath.Join(f.root, "runtime", "storage-providers"))
	if err != nil {
		t.Fatal(err)
	}
	c.storageCatalog = catalog
	v1 := buildLiveNFSFixture(t, "1.0.0")
	v2 := buildLiveNFSFixture(t, "2.0.0")
	install := func(path, version string) {
		t.Helper()
		data := mustReadStorageBinary(t, path)
		artifact, err := catalog.Import(context.Background(), path, storagecatalog.Expected{
			ID: "nfs", Version: version, ProtocolVersion: storageproto.Version,
			SHA256: storageBinaryDigest(data), Size: int64(len(data)),
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := catalog.InstallWithAttestation(artifact, plugintrust.NewOfficialRegistry(plugintrust.FirstParty)); err != nil {
			t.Fatal(err)
		}
	}
	install(v1, "1.0.0")
	root, _ := json.Marshal(filepath.Join(f.root, "archive"))
	old, err := catalog.CreateInstalledSet("nfs", storagecatalog.SetConfig{Values: map[string]json.RawMessage{"root": root}})
	if err != nil {
		t.Fatal(err)
	}
	instance, err := catalog.CreateStorageInstance("Test archive", "nfs", old.ID)
	if err != nil {
		t.Fatal(err)
	}
	active := f.registry.Snapshot().Generations[f.registry.Snapshot().ActiveGenerationID]
	if err := c.activateStorageGeneration(context.Background(), active, old.ID, instance.ID); err != nil {
		t.Fatal(err)
	}
	before := f.registry.Snapshot()
	source := before.Generations[before.ActiveGenerationID]
	lease := generation.Lease{RecordingID: strings.Repeat("e", 32), EngineGeneration: source.ID, WorkerInstance: strings.Repeat("c", 32), StartedAt: time.Now().UTC()}
	if err := f.registry.PinRecording(lease); err != nil {
		t.Fatal(err)
	}
	install(v2, "2.0.0")
	changed, err := c.reconcileLiveStorageUpdateLocked(context.Background())
	if err != nil || !changed {
		t.Fatalf("promotion: changed=%t err=%v", changed, err)
	}
	after := f.registry.Snapshot()
	target := after.Generations[after.ActiveGenerationID]
	if target.ID == source.ID || target.StorageInstanceID != instance.ID || target.StorageProviderSetID == old.ID ||
		after.Generations[source.ID].StorageProviderSetID != old.ID || after.Leases[lease.RecordingID].EngineGeneration != source.ID ||
		!c.liveStorageCompatible(source, target) {
		t.Fatalf("promotion did not preserve source pin: source=%+v target=%+v", source, target)
	}
	if changed, err := c.reconcileLiveStorageUpdateLocked(context.Background()); changed || err != nil {
		t.Fatalf("repeat promotion: changed=%t err=%v", changed, err)
	}
}

func buildLiveNFSFixture(t *testing.T, version string) string {
	t.Helper()
	sourcePath, err := filepath.Abs("../../../internal/storageproto/testdata/provider/main.go")
	if err != nil {
		t.Fatal(err)
	}
	source, err := os.ReadFile(sourcePath)
	if err != nil {
		t.Fatal(err)
	}
	text := strings.Replace(string(source), `ID: "fixture-storage"`, `ID: "nfs"`, 1)
	text = strings.Replace(text, `Version: "1.0.0"`, `Version: "`+version+`"`, 1)
	dir := t.TempDir()
	replacement := filepath.Join(dir, "main.go")
	if err := os.WriteFile(replacement, []byte(text), 0600); err != nil {
		t.Fatal(err)
	}
	overlay := filepath.Join(dir, "overlay.json")
	data, err := json.Marshal(map[string]map[string]string{"Replace": {sourcePath: replacement}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(overlay, data, 0600); err != nil {
		t.Fatal(err)
	}
	binary := filepath.Join(dir, "provider")
	cmd := exec.Command("go", "build", "-overlay", overlay, "-o", binary, ".")
	cmd.Dir = filepath.Dir(sourcePath)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build NFS fixture: %v: %s", err, out)
	}
	return binary
}
