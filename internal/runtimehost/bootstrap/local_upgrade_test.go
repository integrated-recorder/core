package bootstrap

import (
	"encoding/json"
	"testing"

	"github.com/integrated-recorder/core/internal/buildinfo"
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

func TestImagePatch024RequiresExactSignedPredecessor(t *testing.T) {
	target := buildinfo.Info{Version: "0.2.4", ReleaseChannel: "stable", Commit: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}
	for _, prior := range []buildinfo.Info{
		{Version: "0.2.0", Commit: "46f5f4b092755bfd9bcc08e7f8b45bb40376c866", ReleaseChannel: "stable"},
		{Version: "0.2.1", Commit: "0b49929f5576b034ed3da9cb61a7d8ba6625159f", ReleaseChannel: "stable"},
		{Version: "0.2.2", Commit: "153673bc994c9b85e14c579391168bde4e2a505b", ReleaseChannel: "stable"},
		{Version: "0.2.3", Commit: "6eb8a412bf5ed82f2af6745d8d757c1438351870", ReleaseChannel: "stable"},
		{Version: "0.2.0-dev.g1111111111111111111111111111111111111111", Commit: "1111111111111111111111111111111111111111", ReleaseChannel: "prerelease"},
	} {
		t.Run(prior.Version, func(t *testing.T) {
			if !supportsImagePatch(prior, target) {
				t.Fatal("rejected verified predecessor during explicit 0.2.4 image upgrade")
			}
			bad := prior
			bad.Commit = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
			if supportsImagePatch(bad, target) {
				t.Fatal("accepted mismatched predecessor commit")
			}
			bad = prior
			if prior.ReleaseChannel == "stable" {
				bad.ReleaseChannel = "prerelease"
			} else {
				bad.ReleaseChannel = "stable"
			}
			if supportsImagePatch(bad, target) {
				t.Fatal("accepted mismatched predecessor channel")
			}
			for _, version := range []string{"0.2.4", "0.2.5", "0.2.3-local"} {
				bad = prior
				bad.Version = version
				if supportsImagePatch(bad, target) {
					t.Fatalf("accepted unexpected predecessor %s", version)
				}
			}
			bad = target
			bad.ReleaseChannel = "prerelease"
			if supportsImagePatch(prior, bad) {
				t.Fatal("accepted non-stable target")
			}
			bad = target
			bad.Version = "0.2.7"
			if supportsImagePatch(prior, bad) {
				t.Fatal("accepted an unreviewed target")
			}
			bad.Version = "0.2.1"
			if prior.ReleaseChannel == "stable" && prior.Version != "0.2.0" && supportsImagePatch(prior, bad) {
				t.Fatal("new predecessor pins must not widen the previous 0.2.1 transition")
			}
		})
	}
}

func TestImagePatch028RequiresExactSignedPredecessor(t *testing.T) {
	target := buildinfo.Info{Version: "0.2.8", ReleaseChannel: "stable"}
	prior := buildinfo.Info{Version: "0.2.7", ReleaseChannel: "stable", Commit: "f52dd25ad6506f47c45e22ec6f1a0eba94e3a266"}
	if !supportsImagePatch(prior, target) {
		t.Fatal("rejected verified 0.2.7 predecessor")
	}
	for _, mutate := range []func(*buildinfo.Info, *buildinfo.Info){
		func(p, _ *buildinfo.Info) { p.Commit = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" },
		func(p, _ *buildinfo.Info) { p.ReleaseChannel = "development" },
		func(p, _ *buildinfo.Info) { p.Version = "0.2.6" },
		func(_, n *buildinfo.Info) { n.ReleaseChannel = "development" },
		func(_, n *buildinfo.Info) { n.Version = "0.2.9" },
		func(_, n *buildinfo.Info) { n.Version = "0.2.7" },
	} {
		a, b := prior, target
		mutate(&a, &b)
		if supportsImagePatch(a, b) {
			t.Fatal("allowed an unverified image transition")
		}
	}
}

func TestImagePatch027RequiresExactSignedPredecessor(t *testing.T) {
	target := buildinfo.Info{Version: "0.2.7", ReleaseChannel: "stable"}
	prior := buildinfo.Info{Version: "0.2.6", ReleaseChannel: "stable", Commit: "97b3e92c081fc5d140f5c867a1733abc79418925"}
	if !supportsImagePatch(prior, target) {
		t.Fatal("rejected verified 0.2.6 predecessor")
	}
	for _, mutate := range []func(*buildinfo.Info, *buildinfo.Info){
		func(p, _ *buildinfo.Info) { p.Commit = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" },
		func(p, _ *buildinfo.Info) { p.ReleaseChannel = "prerelease" },
		func(p, _ *buildinfo.Info) { p.Version = "0.2.5" },
		func(_, n *buildinfo.Info) { n.ReleaseChannel = "development" },
		func(_, n *buildinfo.Info) { n.Version = "0.2.8" },
		func(_, n *buildinfo.Info) { n.Version = "0.2.6" },
	} {
		a, b := prior, target
		mutate(&a, &b)
		if supportsImagePatch(a, b) {
			t.Fatal("allowed an unverified image transition")
		}
	}
}

func TestImagePatch026RequiresExactSignedPredecessor(t *testing.T) {
	target := buildinfo.Info{Version: "0.2.6", ReleaseChannel: "stable"}
	prior := buildinfo.Info{Version: "0.2.5", ReleaseChannel: "stable", Commit: "e52fe6185ece0ea7dad6de62e7020f20454296d7"}
	if !supportsImagePatch(prior, target) {
		t.Fatal("rejected signed 0.2.5 predecessor")
	}
	for _, version := range []string{"0.2.1", "0.2.4", "0.2.5", "0.2.7"} {
		bad := target
		bad.Version = version
		if supportsImagePatch(prior, bad) {
			t.Fatalf("allowed 0.2.5 predecessor for %s", version)
		}
	}
	bad := prior
	bad.Commit = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	if supportsImagePatch(bad, target) {
		t.Fatal("accepted unknown 0.2.5 commit")
	}
	bad = prior
	bad.ReleaseChannel = "prerelease"
	if supportsImagePatch(bad, target) {
		t.Fatal("accepted mismatched predecessor channel")
	}
	target.ReleaseChannel = "development"
	if supportsImagePatch(prior, target) {
		t.Fatal("accepted development target")
	}
}

func TestImagePatch025RequiresExactSignedPredecessor(t *testing.T) {
	target := buildinfo.Info{Version: "0.2.5", ReleaseChannel: "stable", Commit: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}
	for _, prior := range []buildinfo.Info{
		{Version: "0.2.0", Commit: "46f5f4b092755bfd9bcc08e7f8b45bb40376c866", ReleaseChannel: "stable"},
		{Version: "0.2.1", Commit: "0b49929f5576b034ed3da9cb61a7d8ba6625159f", ReleaseChannel: "stable"},
		{Version: "0.2.2", Commit: "153673bc994c9b85e14c579391168bde4e2a505b", ReleaseChannel: "stable"},
		{Version: "0.2.3", Commit: "6eb8a412bf5ed82f2af6745d8d757c1438351870", ReleaseChannel: "stable"},
		{Version: "0.2.4", Commit: "f2cb82654360214e08b3b9279df22c5d41cfe4dc", ReleaseChannel: "stable"},
	} {
		t.Run(prior.Version, func(t *testing.T) {
			next := buildinfo.Info{Version: "0.2.6", ReleaseChannel: "stable"}
			if !supportsImagePatch(prior, target) || !supportsImagePatch(prior, next) {
				t.Fatal("rejected verified predecessor")
			}
			bad := prior
			bad.Commit = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
			if supportsImagePatch(bad, target) || supportsImagePatch(bad, next) {
				t.Fatal("accepted mismatched predecessor commit")
			}
			bad = prior
			bad.ReleaseChannel = "prerelease"
			if supportsImagePatch(bad, target) {
				t.Fatal("accepted mismatched predecessor channel")
			}
			bad = prior
			bad.Version = "0.2.5"
			if supportsImagePatch(bad, target) {
				t.Fatal("accepted unreviewed predecessor")
			}
			badTarget := target
			badTarget.ReleaseChannel = "development"
			if supportsImagePatch(prior, badTarget) {
				t.Fatal("accepted non-stable target")
			}
		})
	}
}
