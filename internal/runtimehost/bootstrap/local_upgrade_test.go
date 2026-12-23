package bootstrap

import (
	"encoding/json"
	"github.com/integrated-recorder/core/internal/buildinfo"
	"testing"

	"github.com/integrated-recorder/core/internal/plugintrust"
	"github.com/integrated-recorder/core/internal/runtimehost/storagecatalog"
)

func TestBundledLocalTransitionRequiresSameLocationAndTrust(t *testing.T) {
	att := plugintrust.NewBundled()
	local := storagecatalog.LegacyStorageInstanceID("local")
	old := storagecatalog.Set{ID: "old", Artifact: storagecatalog.Artifact{ID: "local"}, Attestation: &att, Config: storagecatalog.SetConfig{Values: map[string]json.RawMessage{"root": json.RawMessage(`"/data/recordings"`)}}}
	next := old
	next.ID = "new"
	if !compatibleLocalUpgrade(old, next, local) || compatibleLocalUpgrade(old, next, "other") {
		t.Fatal("wrong instance decision")
	}
	for _, mutate := range []func(*storagecatalog.Set){
		func(s *storagecatalog.Set) { s.Artifact.ID = "external" },
		func(s *storagecatalog.Set) { s.Attestation = nil },
		func(s *storagecatalog.Set) {
			s.Config.Values = map[string]json.RawMessage{"root": json.RawMessage(`"/other"`)}
		},
	} {
		bad := old
		mutate(&bad)
		if compatibleLocalUpgrade(bad, next, local) || compatibleLocalUpgrade(old, bad, local) {
			t.Fatal("unsafe provider replacement")
		}
	}
}

func TestImagePatchOnlyForKnownSignedPredecessors(t *testing.T) {
	target := buildinfo.Info{Version: "0.2.1", ReleaseChannel: "stable"}
	prior := buildinfo.Info{Version: "0.2.0", ReleaseChannel: "stable", Commit: "46f5f4b092755bfd9bcc08e7f8b45bb40376c866"}
	if !supportsImagePatch(prior, target) {
		t.Fatal("known predecessor rejected")
	}
	prior.Commit = "abcdef"
	if supportsImagePatch(prior, target) {
		t.Fatal("unknown predecessor accepted")
	}
	prior.Commit = "1111111111111111111111111111111111111111"
	prior.Version = "0.2.0-dev.g" + prior.Commit
	prior.ReleaseChannel = "prerelease"
	if !supportsImagePatch(prior, target) {
		t.Fatal("development predecessor rejected")
	}
	target.ReleaseChannel = "development"
	if supportsImagePatch(prior, target) {
		t.Fatal("development target accepted")
	}
}
