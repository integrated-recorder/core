package bootstrap

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/integrated-recorder/core/internal/runtimehost/generation"
	"github.com/integrated-recorder/core/internal/runtimehost/httpapi"
	"github.com/integrated-recorder/core/internal/runtimehost/install"
	"github.com/integrated-recorder/core/internal/runtimehost/pluginregistry"
)

func setAutomaticTestManifest(t *testing.T, f *controllerFixture, version, commit string) {
	t.Helper()
	m := f.manifest
	m.ReleaseVersion, m.Commit = version, commit
	data, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	f.source.manifest = data
	f.source.signature = base64.StdEncoding.EncodeToString(ed25519.Sign(f.privateKey, data))
}

func enableAutomaticTestController(t *testing.T, f *controllerFixture) *updateController {
	t.Helper()
	c := f.controller
	c.installation = readyInstallation(t, f.root)
	c.applicationAutoUpdateStatus.Enabled = true
	return c
}

func TestAutomaticApplicationStableVersionOrdering(t *testing.T) {
	for _, tc := range []struct {
		next, old string
		newer     bool
	}{
		{"0.2.10", "0.2.9", true}, {"1.0.0", "0.99.99", true}, {"v0.2.1", "0.2.0", true},
		{"0.2.0", "v0.2.0", false}, {"0.2.9", "0.2.10", false},
		{"999999999999999999999.0.0", "99999999999999999999.0.0", true},
		{"0.2.01", "0.2.0", false}, {"1.0.0-rc1", "0.9.0", false},
		{"1.0.0+build", "0.9.0", false}, {"dev", "0.1.0", false},
	} {
		if got := newerStableVersion(tc.next, tc.old); got != tc.newer {
			t.Errorf("newerStableVersion(%q,%q)=%t want %t", tc.next, tc.old, got, tc.newer)
		}
	}
}

func TestAutomaticApplicationDoesNotTakeManualStage(t *testing.T) {
	f := newControllerFixture(t, false)
	c := enableAutomaticTestController(t, f)
	if _, err := c.Stage(context.Background()); err != nil {
		t.Fatal(err)
	}
	before := f.registry.Snapshot()
	if before.StagedGenerationID == "" {
		t.Fatal("manual stage missing")
	}
	if retry := c.reconcileApplicationAutomatically(context.Background()); !retry || c.applicationAutoUpdateStatus.State != "deferred" {
		t.Fatalf("manual stage was not deferred: retry=%t status=%+v", retry, c.applicationAutoUpdateStatus)
	}
	after := f.registry.Snapshot()
	if after.ActiveGenerationID != before.ActiveGenerationID || after.StagedGenerationID != before.StagedGenerationID || f.sup.startEngineCalls != 0 {
		t.Fatalf("manual stage was modified: before=%+v after=%+v", before, after)
	}
}

func TestAutomaticApplicationResumesOnlyItsVerifiedStage(t *testing.T) {
	for _, superseded := range []bool{false, true} {
		t.Run(map[bool]string{false: "resume", true: "superseded"}[superseded], func(t *testing.T) {
			f := newControllerFixture(t, false)
			c := enableAutomaticTestController(t, f)
			ctx := context.Background()
			if err := c.lockOperation(ctx, true); err != nil {
				t.Fatal(err)
			}
			manifest, source, err := c.fetchCandidate(ctx)
			if err == nil {
				_, err = c.stageLocked(ctx, &manifest, source)
			}
			c.releaseOperation()
			if err != nil {
				t.Fatal(err)
			}
			staged := f.registry.Snapshot().StagedGenerationID
			intent, err := readAutomaticIntent(f.root)
			if err != nil || staged == "" || intent.PendingID != staged {
				t.Fatalf("intent=%+v staged=%s err=%v", intent, staged, err)
			}
			// Reopen durable stores as a restarted Host would.
			reopened, err := generation.Open(filepath.Join(f.root, "runtime", "state", "generations.json"))
			if err != nil {
				t.Fatal(err)
			}
			c.registry = reopened
			if superseded {
				setAutomaticTestManifest(t, f, "1.2.0", strings.Repeat("d", 40))
			}
			if retry := c.reconcileApplicationAutomatically(ctx); retry || c.applicationAutoUpdateStatus.State != "idle" {
				t.Fatalf("reconcile retry=%t status=%+v", retry, c.applicationAutoUpdateStatus)
			}
			after := reopened.Snapshot()
			active := after.Generations[after.ActiveGenerationID]
			if superseded {
				if active.Version != "1.2.0" || after.ActiveGenerationID == staged || after.Generations[staged].State != generation.StateFailed {
					t.Fatalf("superseded stage was not replaced: %+v", after)
				}
			} else if after.ActiveGenerationID != staged || active.Version != "1.1.0" {
				t.Fatalf("verified automatic stage not resumed: %+v", after)
			}
		})
	}
}

func TestAutomaticApplicationRejectsTamperedAndNonForwardCandidates(t *testing.T) {
	for _, tc := range []struct {
		name, version string
		tamper        bool
		state         string
	}{
		{"tampered", "1.1.0", true, "failed"}, {"equal", "1.0.0", false, "idle"},
		{"older", "0.9.9", false, "idle"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newControllerFixture(t, false)
			c := enableAutomaticTestController(t, f)
			setAutomaticTestManifest(t, f, tc.version, strings.Repeat("c", 40))
			if tc.tamper {
				f.source.manifest = append(f.source.manifest, ' ')
			}
			c.reconcileApplicationAutomatically(context.Background())
			s := f.registry.Snapshot()
			if s.ActiveGenerationID != f.initialID || s.StagedGenerationID != "" || c.applicationAutoUpdateStatus.State != tc.state ||
				c.applicationAutoUpdateStatus.LastSuccessAt != nil || f.sup.startEngineCalls != 0 {
				t.Fatalf("unexpected result: snapshot=%+v status=%+v", s, c.applicationAutoUpdateStatus)
			}
		})
	}
}

func TestAutomaticApplicationRechecksInterruptedStageArtifacts(t *testing.T) {
	f := newControllerFixture(t, false)
	c := enableAutomaticTestController(t, f)
	ctx := context.Background()
	if err := c.lockOperation(ctx, true); err != nil {
		t.Fatal(err)
	}
	manifest, source, err := c.fetchCandidate(ctx)
	if err == nil {
		_, err = c.stageLocked(ctx, &manifest, source)
	}
	c.releaseOperation()
	if err != nil {
		t.Fatal(err)
	}
	staged := f.registry.Snapshot().StagedGenerationID
	if staged == "" {
		t.Fatal("missing automatic stage")
	}
	artifact := filepath.Join(f.root, "runtime", "releases", install.ReleaseDirectoryID(manifest.ReleaseVersion, manifest.Commit), manifest.Artifacts[0].Filename)
	if err := os.Chmod(artifact, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(artifact, []byte("tampered"), 0600); err != nil {
		t.Fatal(err)
	}
	c.reconcileApplicationAutomatically(ctx)
	if c.applicationAutoUpdateStatus.State != "failed" || f.registry.Snapshot().ActiveGenerationID != f.initialID || f.sup.startEngineCalls != 0 {
		t.Fatalf("tampered stage was launched: status=%+v snapshot=%+v", c.applicationAutoUpdateStatus, f.registry.Snapshot())
	}
}

func TestAutomaticApplicationRollbackHoldSurvivesRestart(t *testing.T) {
	f := newControllerFixture(t, false)
	c := enableAutomaticTestController(t, f)
	from := generation.Generation{Version: "1.1.0"}
	to := generation.Generation{Version: "1.0.0"}
	if err := c.holdRolledBackRelease(from, to); err != nil {
		t.Fatal(err)
	}
	// Only durable intent is consulted, so a new controller must honor it.
	reopened, err := generation.Open(filepath.Join(f.root, "runtime", "state", "generations.json"))
	if err != nil {
		t.Fatal(err)
	}
	c.registry = reopened
	c.reconcileApplicationAutomatically(context.Background())
	if c.applicationAutoUpdateStatus.State != "held" || reopened.Snapshot().ActiveGenerationID != f.initialID {
		t.Fatalf("rollback hold ignored: %+v", c.applicationAutoUpdateStatus)
	}
	setAutomaticTestManifest(t, f, "1.2.0", strings.Repeat("d", 40))
	c.reconcileApplicationAutomatically(context.Background())
	s := reopened.Snapshot()
	if s.Generations[s.ActiveGenerationID].Version != "1.2.0" {
		t.Fatalf("newer release blocked by hold: %+v", s)
	}
}

func TestAutomaticApplicationDefersBusyAndFailsClosedOnInvalidIntent(t *testing.T) {
	f := newControllerFixture(t, false)
	c := enableAutomaticTestController(t, f)
	ctx := context.Background()
	if err := c.lockOperation(ctx, true); err != nil {
		t.Fatal(err)
	}
	retry := c.reconcileApplicationAutomatically(ctx)
	c.releaseOperation()
	if !retry || c.applicationAutoUpdateStatus.State != "deferred" {
		t.Fatalf("busy gate status=%+v retry=%t", c.applicationAutoUpdateStatus, retry)
	}
	path := autoIntentPath(f.root)
	if err := os.WriteFile(path, []byte(`{"pending_generation":"invalid"}`), 0600); err != nil {
		t.Fatal(err)
	}
	c.reconcileApplicationAutomatically(ctx)
	if c.applicationAutoUpdateStatus.State != "failed" || f.registry.Snapshot().ActiveGenerationID != f.initialID {
		t.Fatalf("invalid intent did not fail closed: %+v", c.applicationAutoUpdateStatus)
	}
}

func TestAutomaticApplicationConfigDefaultsAndOptOut(t *testing.T) {
	for _, tc := range []struct {
		name             string
		env              map[string]string
		enabled, invalid bool
	}{
		{"default", nil, true, false},
		{"opt out", map[string]string{"IR_APPLICATION_AUTO_UPDATE": "0"}, false, false},
		{"local inbox", map[string]string{"IR_RELEASE_BUNDLE_DIR": "/tmp/ir-signed-inbox"}, false, false},
		{"local opt in", map[string]string{"IR_RELEASE_BUNDLE_DIR": "/tmp/ir-signed-inbox", "IR_APPLICATION_AUTO_UPDATE": "1"}, true, false},
		{"dev cannot opt in", map[string]string{"IR_RELEASE_BUNDLE_DIR": "/tmp/ir-signed-inbox", "IR_DEVELOPMENT_UPDATES": "1", "IR_APPLICATION_AUTO_UPDATE": "1", "IR_RELEASE_TRUSTED_KEYS_JSON": `[{"key_id":"test-key","public_key_base64":"` + base64.StdEncoding.EncodeToString(make([]byte, ed25519.PublicKeySize)) + `"}]`}, false, false},
		{"invalid flag", map[string]string{"IR_APPLICATION_AUTO_UPDATE": "yes"}, false, true},
		{"unbound install receipt", map[string]string{"IR_INSTALL_COMMIT_ID": strings.Repeat("1", 32)}, false, true},
		{"invalid interval", map[string]string{"IR_APPLICATION_AUTO_UPDATE_INTERVAL_SECONDS": "1"}, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config, err := ConfigFromEnv(func(key string) string { return tc.env[key] })
			if (err != nil) != tc.invalid || err == nil && config.ApplicationAutoUpdate != tc.enabled {
				t.Fatalf("config enabled=%t err=%v", config.ApplicationAutoUpdate, err)
			}
		})
	}
}

func TestAutomaticApplicationRejectsUnrelatedPluginChangesAtActivation(t *testing.T) {
	f := newControllerFixture(t, false)
	current := f.registry.Snapshot().Generations[f.initialID]
	if !f.controller.applicationPinsMatch(current, current, f.manifest) {
		t.Fatal("rejected identical plugin pins")
	}
	for _, mutate := range []func(*generation.Generation){
		func(g *generation.Generation) { g.AdapterSetID = strings.Repeat("e", 64) },
		func(g *generation.Generation) { g.StorageProviderSetID = strings.Repeat("d", 64) },
		func(g *generation.Generation) { g.StorageInstanceID = "different-archive" },
	} {
		staged := current
		mutate(&staged)
		if f.controller.applicationPinsMatch(current, staged, f.manifest) {
			t.Fatal("approved unrelated plugin changes")
		}
	}
}

func TestAutomaticPluginRejectsChangedSelectionAfterRefresh(t *testing.T) {
	item := httpapi.PluginStatusItem{ID: "one", Type: pluginregistry.TypeSource, Installed: true, UpdateAvailable: true, InstalledVersion: "0.2.5", AvailableVersion: "0.2.7"}
	status := httpapi.PluginStatus{Plugins: []httpapi.PluginStatusItem{item}}
	if !pluginCandidateCurrent(status, item) {
		t.Fatal("rejected current candidate")
	}
	// Both versions would be forward changes, but one might be held after
	// rollback. A stale pass cannot substitute it after checking the hold.
	status.Plugins[0].AvailableVersion = "0.2.6"
	if pluginCandidateCurrent(status, item) {
		t.Fatal("accepted changed selection")
	}
	status.Plugins[0] = item
	status.Plugins[0].InstalledVersion = "0.2.6"
	if pluginCandidateCurrent(status, item) {
		t.Fatal("accepted changed installed version")
	}
}

func TestAutomaticApplicationInstallerCommitScope(t *testing.T) {
	config := DefaultConfig()
	config.DataDir = t.TempDir()
	config.UpgradeBundledLocal = true
	config.BundleUpgradeFrom.Version = "0.2.6"
	config.InstallCommitID = strings.Repeat("b", 32)
	config.TrustedReleaseKeys = map[string]ed25519.PublicKey{"dev-old": {}, "stable": {}}
	path := filepath.Join(config.DataDir, "runtime", "state", "install-commit")
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	for _, value := range []string{"", strings.Repeat("a", 32), config.InstallCommitID + "\n"} {
		// Model incomplete or foreign receipts, including an empty file that
		// our production atomic writer intentionally refuses to create.
		if err := os.WriteFile(path, []byte(value), 0600); err != nil {
			t.Fatal(err)
		}
		config.consumeInstallReceipt()
		if config.installerCommitted() || !config.UpgradeBundledLocal || config.BundleUpgradeFrom.Version != "0.2.6" {
			t.Fatal("invalid receipt unlocked pending migration")
		}
	}
	if err := writeAtomicPrivate(path, []byte(config.InstallCommitID)); err != nil {
		t.Fatal(err)
	}
	config.consumeInstallReceipt()
	if !config.installerCommitted() || config.UpgradeBundledLocal || config.BundleUpgradeFrom.Version != "" || len(config.TrustedReleaseKeys) != 1 || config.TrustedReleaseKeys["stable"] == nil {
		t.Fatal("matching receipt did not consume the one-time migration and trust")
	}
}
