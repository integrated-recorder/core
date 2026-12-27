package bootstrap

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/integrated-recorder/core/internal/plugintrust"
	"github.com/integrated-recorder/core/internal/runtimehost/generation"
	"github.com/integrated-recorder/core/internal/runtimehost/storagecatalog"
)

func TestArchiveAdoptionRequiresPinnedOfficialPair(t *testing.T) {
	bundle, official := plugintrust.NewBundled(), plugintrust.NewOfficialRegistry(plugintrust.FirstParty)
	local := storagecatalog.Set{Artifact: storagecatalog.Artifact{ID: "local", ProtocolVersion: 1}, Attestation: &bundle}
	nfs := storagecatalog.Set{Artifact: storagecatalog.Artifact{ID: "nfs", ProtocolVersion: 1}, Attestation: &official}
	if !adoptionPair(local, nfs) || !adoptionPair(nfs, local) || adoptionPair(local, local) || adoptionPair(nfs, nfs) {
		t.Fatal("invalid adoption policy")
	}
	untrusted := []plugintrust.Attestation{plugintrust.NewCustomRegistry(), plugintrust.NewOfficialRegistry(plugintrust.ThirdParty), plugintrust.Legacy(), plugintrust.NewOperator()}
	for _, a := range untrusted {
		bad := nfs
		bad.Attestation = &a
		if adoptionPair(bad, local) || adoptionPair(local, bad) || sameStorageConfiguration(bad, nfs) {
			t.Error("trusted provider ID alone")
		}
		bad = local
		bad.Attestation = &a
		if adoptionPair(bad, nfs) || adoptionPair(nfs, bad) {
			t.Error("untrusted local")
		}
	}
	bad := nfs
	bad.Attestation = nil
	if adoptionPair(local, bad) {
		t.Error("legacy without evidence")
	}
	bad = nfs
	bad.Config.Secrets = map[string]string{"other": "placeholder"}
	if adoptionPair(local, bad) {
		t.Error("unexpected secret")
	}
}
func TestAdoptionRejectsStagedDataAndUnsafeDirectory(t *testing.T) {
	var c updateController
	c.config.DataDir = t.TempDir()
	path := filepath.Join(c.config.DataDir, "runtime", "storage-staging")
	if !c.stagingIdle() {
		t.Fatal("unused staging should be idle")
	}
	if err := os.MkdirAll(path, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(path, "outstanding"), []byte("pending"), 0600); err != nil {
		t.Fatal(err)
	}
	if c.stagingIdle() {
		t.Fatal("staged recording ignored")
	}
	if err := os.Rename(path, path+"-saved"); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(t.TempDir(), path); err != nil {
		t.Fatal(err)
	}
	if c.stagingIdle() {
		t.Fatal("redirected staging treated as empty")
	}
}

func TestRestartDoesNotApplyUnactivatedArchiveEdit(t *testing.T) {
	for provider, field := range map[string]string{"nfs": "export", "local": "root"} {
		t.Run(provider, func(t *testing.T) {
			id := "si_" + strings.Repeat("1", 32)
			activeID := strings.Repeat("a", 32)
			current := storagecatalog.Set{
				ID: strings.Repeat("b", 64), Artifact: storagecatalog.Artifact{ID: provider},
				Config: storagecatalog.SetConfig{Values: map[string]json.RawMessage{field: json.RawMessage(`"/recordings"`)}},
			}
			desired := current
			desired.ID = strings.Repeat("c", 64)
			desired.Config = storagecatalog.SetConfig{Values: map[string]json.RawMessage{field: json.RawMessage(`"/another"`)}}
			catalog := startupStorageCatalogFixture{
				sets:      map[string]storagecatalog.Set{current.ID: current, desired.ID: desired},
				instances: map[string]storagecatalog.StorageInstance{id: {ID: id, ProviderID: provider, DesiredSetID: desired.ID}},
			}
			state := generation.Snapshot{ActiveGenerationID: activeID, Generations: map[string]generation.Generation{
				activeID: {StorageProviderSetID: current.ID, StorageInstanceID: id},
			}}
			pinned, instance, err := resolveStartupStoragePin(catalog, state, strings.Repeat("d", 64))
			if err != nil || pinned != current.ID || instance != id {
				t.Fatal("restart switched to an unverified archive location")
			}
		})
	}
}
