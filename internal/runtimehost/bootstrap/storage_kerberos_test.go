package bootstrap

import (
	"encoding/json"
	"testing"

	"github.com/integrated-recorder/core/internal/plugintrust"
	"github.com/integrated-recorder/core/internal/runtimehost/generation"
	"github.com/integrated-recorder/core/internal/runtimehost/httpapi"
	"github.com/integrated-recorder/core/internal/runtimehost/storagecatalog"
	"github.com/integrated-recorder/core/internal/storageproto"
)

func kerberosSet(t *testing.T, id, version string) storagecatalog.Set {
	t.Helper()
	official := plugintrust.NewOfficialRegistry(plugintrust.FirstParty)
	var values map[string]json.RawMessage
	if err := json.Unmarshal([]byte(`{"version":"4.1","security":"krb5p","server":"nfs.lab.invalid","export":"/export","username":"tester@IR.TEST","kdc":"kdc.lab.invalid"}`), &values); err != nil {
		t.Fatal(err)
	}
	return storagecatalog.Set{ID: id, Artifact: storagecatalog.Artifact{ID: "nfs", Digest: id, Version: version, ProtocolVersion: storageproto.Version},
		Attestation: &official, Config: storagecatalog.SetConfig{Values: values, Secrets: map[string]string{"password": "fixture"}}}
}

func TestKerberosStorageAdmissionAndArchiveAdoption(t *testing.T) {
	old := kerberosSet(t, "first", "0.2.0")
	next := kerberosSet(t, "second", "0.2.1")
	v3 := kerberosSet(t, "legacy", "0.1.0")
	v3.Config = storagecatalog.SetConfig{Values: map[string]json.RawMessage{"server": json.RawMessage(`"10.0.0.5"`), "export": json.RawMessage(`"/srv/export"`)}}
	if !old.OfficialNFS() || !v3.OfficialNFS() || !adoptionPair(v3, old) || !adoptionPair(old, v3) || adoptionPair(old, old) ||
		liveStorageSetsCompatible(old, v3) || sameStorageConfiguration(old, v3) ||
		!liveStorageSetsCompatible(old, next) || !canCarryNFSConfig(old, next.Artifact, next.EffectiveAttestation()) {
		t.Fatal("explicit adoption and automatic replacement boundaries")
	}
	if canCarryNFSConfig(next, old.Artifact, old.EffectiveAttestation()) ||
		canCarryNFSConfig(old, next.Artifact, plugintrust.NewCustomRegistry()) {
		t.Fatal("credentials may not follow a downgrade or change of authority")
	}
	for _, v := range []string{`"4.0"`, `"4.1"`, `"4.2"`} {
		for _, flavor := range []string{`"krb5"`, `"krb5i"`, `"krb5p"`} {
			set := kerberosSet(t, "v4", "0.2.0")
			set.Config.Values["version"], set.Config.Values["security"] = json.RawMessage(v), json.RawMessage(flavor)
			if !set.OfficialNFS() {
				t.Errorf("supported combination rejected %s %s", v, flavor)
			}
		}
	}
	for name, mutate := range map[string]func(*storagecatalog.Set){
		"v3":               func(s *storagecatalog.Set) { s.Config.Values["version"] = json.RawMessage(`"3"`) },
		"sys":              func(s *storagecatalog.Set) { s.Config.Values["security"] = json.RawMessage(`"sys"`) },
		"other flavor":     func(s *storagecatalog.Set) { s.Config.Values["security"] = json.RawMessage(`"auto"`) },
		"no service name":  func(s *storagecatalog.Set) { s.Config.Values["server"] = json.RawMessage(`"10.0.0.5"`) },
		"missing realm":    func(s *storagecatalog.Set) { s.Config.Values["username"] = json.RawMessage(`"tester"`) },
		"missing kdc":      func(s *storagecatalog.Set) { delete(s.Config.Values, "kdc") },
		"missing password": func(s *storagecatalog.Set) { s.Config.Secrets = nil },
		"empty password":   func(s *storagecatalog.Set) { s.Config.Secrets["password"] = "" },
		"plain value":      func(s *storagecatalog.Set) { s.Config.Values["password"] = json.RawMessage(`"should-not-be-a-value"`) },
		"other secret":     func(s *storagecatalog.Set) { s.Config.Secrets["another"] = "fixture" },
		"custom":           func(s *storagecatalog.Set) { a := plugintrust.NewCustomRegistry(); s.Attestation = &a },
		"no attestation":   func(s *storagecatalog.Set) { s.Attestation = nil },
	} {
		t.Run(name, func(t *testing.T) {
			bad := kerberosSet(t, "bad", "0.2.1")
			mutate(&bad)
			if bad.OfficialNFS() || adoptionPair(old, bad) || adoptionPair(bad, old) || liveStorageSetsCompatible(bad, bad) {
				t.Fatal("invalid or untrusted credential accepted")
			}
		})
	}
}

func TestKerberosStorageReferenceAndPasswordRemoval(t *testing.T) {
	set := kerberosSet(t, "immutable", "0.2.0")
	before := storageSetReference("first", set)
	if before == set.ID || before != storageSetReference("first", set) || before == storageSetReference("other", set) ||
		!(httpapi.StorageAdoptionRequest{ExpectedSetID: before, ConfirmSameArchive: true}).Valid() {
		t.Fatal("public configuration reference is not opaque, stable and scoped")
	}
	set.ID = "edited"
	if storageSetReference("first", set) == before {
		t.Fatal("a pending confirmation survived an edit")
	}
	schema := storageproto.Schema{Fields: []storageproto.Field{{Key: "password", Control: "secret"}}}
	old := kerberosSet(t, "immutable", "0.2.0")
	set.Config.Values["security"] = json.RawMessage(`"sys"`)
	change := httpapi.StorageConfigRequest{Values: map[string]json.RawMessage{"security": set.Config.Values["security"]}}
	if !applyStorageSecretEdits("nfs", schema, &set.Config, change) || retainedStoragePasswordAllowed(old, set.Config, nil) || set.OfficialNFS() {
		t.Fatal("implicit downgrade of a Kerberos credential")
	}
	change.ClearSecrets = []string{"unknown"}
	if applyStorageSecretEdits("nfs", schema, &set.Config, change) {
		t.Fatal("unknown configuration key accepted")
	}
	change.ClearSecrets = []string{"password"}
	if !applyStorageSecretEdits("nfs", schema, &set.Config, change) || !retainedStoragePasswordAllowed(old, set.Config, nil) ||
		!set.OfficialNFS() || len(set.Config.Secrets) != 0 || storageSetReference("first", set) != set.ID {
		t.Fatal("explicit AUTH_SYS conversion did not release the credential")
	}
}

func TestKerberosPasswordBindingAndRestart(t *testing.T) {
	old := kerberosSet(t, "first", "0.2.0")
	for _, key := range []string{"kdc", "server", "username", "security", "export", "directory"} {
		next := kerberosSet(t, "next", "0.2.1")
		next.Config.Values[key] = json.RawMessage(`"other"`)
		if retainedStoragePasswordAllowed(old, next.Config, nil) != (key == "export" || key == "directory") {
			t.Fatalf("incorrect password reuse on %s change", key)
		}
		if !retainedStoragePasswordAllowed(old, next.Config, map[string]string{"password": "replaced"}) {
			t.Fatal("explicit reentry refused")
		}
	}
	edit := kerberosSet(t, "next", "0.2.1")
	edit.Config.Secrets["password"] = "updated"
	if liveStorageSetsCompatible(old, edit) || sameStorageConfiguration(old, edit) || !adoptionPair(old, edit) {
		t.Fatal("credential edits require explicit same-archive proof")
	}
	instance := storagecatalog.StorageInstance{ID: "named", ProviderID: "nfs", DesiredSetID: edit.ID}
	state := generation.Snapshot{ActiveGenerationID: "g", Generations: map[string]generation.Generation{
		"g": {ID: "g", State: generation.StateActive, StorageProviderSetID: old.ID, StorageInstanceID: instance.ID},
	}}
	cat := startupStorageCatalogFixture{sets: map[string]storagecatalog.Set{old.ID: old, edit.ID: edit}, instances: map[string]storagecatalog.StorageInstance{instance.ID: instance}}
	if id, _, err := resolveStartupStoragePin(cat, state, "unused"); err != nil || id != old.ID {
		t.Fatal("restart applied pending password")
	}
	cat.sets[edit.ID] = kerberosSet(t, edit.ID, "0.2.1")
	if id, _, err := resolveStartupStoragePin(cat, state, "unused"); err != nil || id != edit.ID {
		t.Fatal("trusted unchanged update did not resume")
	}
}
