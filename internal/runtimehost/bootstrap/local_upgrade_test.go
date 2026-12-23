package bootstrap

import (
	"encoding/json"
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
