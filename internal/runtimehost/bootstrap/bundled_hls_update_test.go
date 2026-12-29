package bootstrap

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/integrated-recorder/core/internal/plugintrust"
	"github.com/integrated-recorder/core/internal/runtimehost/adaptercatalog"
	"github.com/integrated-recorder/core/internal/runtimehost/generation"
	"github.com/integrated-recorder/core/internal/runtimehost/install"
	"github.com/integrated-recorder/core/internal/runtimehost/release"
)

func TestBundledHLSSignedReleasePromotion(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	config := DefaultConfig()
	config.DataDir = root
	config.BundledHLSBinary = filepath.Join(t.TempDir(), adaptercatalog.BinaryPrefix+"hls")
	buildHLS := func(output, version string) {
		t.Helper()
		cmd := exec.Command("go", "build", "-ldflags", "-X github.com/integrated-recorder/core/internal/buildinfo.version="+version, "-o", output, "../../../cmd/adapters/hls")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("build HLS: %v: %s", err, out)
		}
	}
	buildHLS(config.BundledHLSBinary, "1.0.0")
	nextPath := filepath.Join(t.TempDir(), "hls")
	buildHLS(nextPath, "1.1.0")
	nextBytes, err := os.ReadFile(nextPath)
	if err != nil {
		t.Fatal(err)
	}
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	manifest, _, _, payloads := signedTestRelease(t, private)
	payloads["adapter.bin"] = nextBytes
	for i := range manifest.Artifacts {
		if manifest.Artifacts[i].Role == release.RoleAdapterRuntime {
			sum := sha256.Sum256(nextBytes)
			manifest.Artifacts[i].Size = int64(len(nextBytes))
			manifest.Artifacts[i].SHA256 = hex.EncodeToString(sum[:])
		}
	}
	manifestBytes, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	signature := base64.StdEncoding.EncodeToString(ed25519.Sign(private, manifestBytes))
	keys := map[string]ed25519.PublicKey{"test-key": public}
	compat := compatibilityForTest()
	installer, err := install.NewInstaller(filepath.Join(root, "runtime"), keys, compat)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := installer.Stage(ctx, &controllerSource{manifest: manifestBytes, signature: signature, payloads: payloads}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = filepath.Walk(filepath.Join(root, "runtime"), func(path string, info os.FileInfo, err error) error {
			if err == nil {
				mode := os.FileMode(0600)
				if info.IsDir() {
					mode = 0700
				}
				_ = os.Chmod(path, mode)
			}
			return nil
		})
	})
	catalog, err := adaptercatalog.Open(filepath.Join(root, "runtime", "adapters"), nil)
	if err != nil {
		t.Fatal(err)
	}
	bundled := func(path string) []adaptercatalog.Source {
		return []adaptercatalog.Source{{Path: path, Attestation: plugintrust.NewBundled(), AllowedIDs: []string{"hls"}}}
	}
	initial, err := catalog.ReconcileClassified(ctx, "", bundled(config.BundledHLSBinary))
	if err != nil || len(initial.Entries) != 1 {
		t.Fatalf("initial: %+v %v", initial, err)
	}
	target := generation.Generation{Version: manifest.ReleaseVersion, Commit: manifest.Commit}
	path, clean, err := prepareBundledHLSSource(ctx, config, target, initial.ID, catalog, keys, compat)
	if err != nil {
		t.Fatal(err)
	}
	selected, err := catalog.ReconcileClassified(ctx, initial.ID, bundled(path))
	clean()
	if err != nil || len(selected.Entries) != 1 || selected.Entries[0].Version != "1.1.0" {
		t.Fatalf("signed selection: %+v %v", selected, err)
	}
	// Repeated reconciliation and image fallback retain the upgraded pin.
	for _, candidate := range []generation.Generation{target, {Version: "0.9.0", Commit: strings.Repeat("d", 40)}} {
		path, clean, err = prepareBundledHLSSource(ctx, config, candidate, selected.ID, catalog, keys, compat)
		if err != nil {
			t.Fatal(err)
		}
		repeated, err := catalog.ReconcileClassified(ctx, selected.ID, bundled(path))
		clean()
		if err != nil || repeated.ID != selected.ID {
			t.Fatalf("pin changed on refresh: %+v %v", repeated, err)
		}
	}
	// Older signed manifests used the adapter-runtime role for executables
	// that need not implement the bundled HLS protocol.
	legacy := manifest
	legacy.Artifacts = append([]release.Artifact(nil), manifest.Artifacts...)
	legacy.ReleaseVersion, legacy.Commit = "1.2.0", strings.Repeat("e", 40)
	payloads["adapter.bin"] = []byte("legacy adapter runtime")
	for i := range legacy.Artifacts {
		if legacy.Artifacts[i].Role == release.RoleAdapterRuntime {
			sum := sha256.Sum256(payloads["adapter.bin"])
			legacy.Artifacts[i].Size = int64(len(payloads["adapter.bin"]))
			legacy.Artifacts[i].SHA256 = hex.EncodeToString(sum[:])
		}
	}
	legacyBytes, err := json.Marshal(legacy)
	if err != nil {
		t.Fatal(err)
	}
	legacySignature := base64.StdEncoding.EncodeToString(ed25519.Sign(private, legacyBytes))
	if _, err := installer.Stage(ctx, &controllerSource{manifest: legacyBytes, signature: legacySignature, payloads: payloads}); err != nil {
		t.Fatal(err)
	}
	path, clean, err = prepareBundledHLSSource(ctx, config, generation.Generation{Version: legacy.ReleaseVersion, Commit: legacy.Commit}, selected.ID, catalog, keys, compat)
	if err != nil {
		t.Fatal(err)
	}
	legacySelected, err := catalog.ReconcileClassified(ctx, selected.ID, bundled(path))
	clean()
	if err != nil || legacySelected.ID != selected.ID {
		t.Fatalf("legacy role replaced HLS: %+v %v", legacySelected, err)
	}
	if _, clean, err = prepareBundledHLSSource(ctx, config, target, initial.ID, catalog, nil, compat); err == nil {
		clean()
		t.Fatal("unsigned authority accepted")
	}
}

func TestCopyVerifiedBundledHLSRejectsChangedBytes(t *testing.T) {
	dir := t.TempDir()
	source := filepath.Join(dir, "source")
	if err := os.WriteFile(source, []byte("bad"), 0600); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte("yes"))
	artifact := release.Artifact{Role: release.RoleAdapterRuntime, Filename: "adapter.bin", Size: 3, SHA256: hex.EncodeToString(sum[:])}
	if err := copyVerifiedBundledHLS(context.Background(), source, filepath.Join(dir, "copy"), artifact); err == nil {
		t.Fatal("changed artifact accepted")
	}
}
