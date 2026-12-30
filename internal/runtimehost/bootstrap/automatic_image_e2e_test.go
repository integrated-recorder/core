package bootstrap

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/domain"
	"github.com/integrated-recorder/core/internal/runtimehost/httpapi"
	"github.com/integrated-recorder/core/internal/runtimehost/install"
)

// Exercise the bootstrap step a web-only upgrade cannot perform. Build the
// previous release from the actual Git object and sign its local test package
// with an ephemeral key. This is a process test, not Docker acceptance.
func TestProductionAutomaticImageAdoptionE2E(t *testing.T) {
	if testing.Short() || runtime.GOOS == "windows" {
		t.Skip("requires production binaries and Unix process controls")
	}
	for _, pair := range []struct{ priorVersion, prior, target, next string }{
		{"0.2.6", "97b3e92c081fc5d140f5c867a1733abc79418925", "0.2.7", "0.2.8"},
		{"0.2.7", "f52dd25ad6506f47c45e22ec6f1a0eba94e3a266", "0.2.8", "0.2.9"},
	} {
		t.Run(pair.priorVersion, func(t *testing.T) {
			exerciseImageAdoption(t, pair.priorVersion, pair.prior, pair.target, pair.next)
		})
	}
}

func exerciseImageAdoption(t *testing.T, priorVersion, prior, target, next string) {
	root := findRuntimeE2EModuleRoot(t)
	if err := exec.Command("git", "-C", root, "cat-file", "-e", prior+"^{commit}").Run(); err != nil {
		if os.Getenv("IR_REQUIRE_UPDATE_BASELINE") == "1" {
			t.Fatalf("missing v%s baseline", priorVersion)
		}
		t.Skipf("fetch the v%s commit to run this migration test", priorVersion)
	}
	fixture := newRuntimeUpdateFixture(t)
	a := buildRuntimeUpdateArtifacts(t, fixture.server.URL, runtimeUpdateBuildOptions{
		versionA: target, versionB: next, channel: "stable",
	})
	old, data := filepath.Join(a.root, "old"), filepath.Join(a.root, "data")
	bundle := filepath.Join(old, "initial")
	for _, path := range []string{old, bundle, data} {
		if err := os.Mkdir(path, 0700); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { makeRuntimeE2ETreeWritable(data); makeRuntimeE2ETreeWritable(old) })
	archive := filepath.Join(a.root, "prior.tar")
	runCommand(t, root, time.Minute, nil, "git", "archive", "-o", archive, prior)
	runCommand(t, old, time.Minute, nil, "tar", "-xf", archive)
	build := func(out, pkg, extra string) string {
		t.Helper()
		const module = "github.com/integrated-recorder/core/internal/buildinfo."
		flags := "-X " + module + "version=" + priorVersion + " -X " + module + "commit=" + prior +
			" -X " + module + "buildTime=2026-09-30T00:00:00Z -X " + module + "releaseChannel=stable " + extra
		runBuildCommand(t, old, 3*time.Minute, "build", "-tags", "runtime_e2e", "-o", out, "-ldflags", flags, pkg)
		return out
	}
	hls := build(filepath.Join(old, "integrated-recorder-adapter-hls"), "./cmd/adapters/hls", "")
	local := build(filepath.Join(old, "storage-local"), "./cmd/storage-local", "")
	control := build(filepath.Join(bundle, "control-plane"), "./cmd/control-plane", "")
	engine := build(filepath.Join(bundle, "recorder-engine"), "./cmd/recorder-engine", "-X main.runtimeE2EFixtureOrigin="+fixture.server.URL)
	const bootstrap = "github.com/integrated-recorder/core/internal/runtimehost/bootstrap."
	host := build(filepath.Join(old, "runtime-host"), "./cmd/runtime-host",
		"-X "+bootstrap+"defaultBundleDir="+bundle+" -X "+bootstrap+"defaultBundledHLSBinary="+hls)
	for _, path := range []string{control, engine, bundle} {
		if err := os.Chmod(path, 0555); err != nil {
			t.Fatal(err)
		}
	}
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	priorPackage := filepath.Join(a.root, "prior-package")
	packageReleaseWithProductionTool(t, a.root, filepath.Join(a.root, "bin", "release-pack"),
		base64.StdEncoding.EncodeToString(priv), priorPackage, priorVersion, prior, host, control, engine, hls, "old-test", "stable")
	var keys []map[string]string
	if err := json.Unmarshal([]byte(a.publicKeys), &keys); err != nil {
		t.Fatal(err)
	}
	trust, err := json.Marshal(append(keys, map[string]string{"key_id": "old-test", "public_key_base64": base64.StdEncoding.EncodeToString(pub)}))
	if err != nil {
		t.Fatal(err)
	}
	addr := reserveRuntimeAddress(t)
	base := "http://" + addr
	start := func(binary, storage string, extra ...string) *runtimeHostProcess {
		t.Helper()
		cmd := exec.Command(binary)
		cmd.Env = minimalRuntimeE2EEnv(append([]string{"ADDR=" + addr, "DATA_DIR=" + data,
			"IR_STORAGE_LOCAL_PLUGIN=" + storage, "IR_RELEASE_TRUSTED_KEYS_JSON=" + string(trust),
			"IR_RELEASE_BUNDLE_DIR=" + a.packageB}, extra...))
		p := &runtimeHostProcess{command: cmd, done: make(chan struct{})}
		cmd.Stdout, cmd.Stderr = &p.output, &p.output
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		go func() { p.err = cmd.Wait(); close(p.done) }()
		t.Cleanup(func() {
			stopRuntimeHostProcess(p)
			if t.Failed() {
				t.Log(boundedOutput([]byte(p.output.String())))
			}
		})
		return p
	}
	original := start(host, local, "IR_APPLICATION_AUTO_UPDATE=0")
	client, _ := setupRuntimeAcceptanceOwner(t, base, original)
	const stream = "before-image-adoption"
	fixture.reset(stream, "Existing", "Archive", "old-session")
	fixture.advance(stream, 4)
	recording := createRuntimeRecordingWithAdapter(t, client, base, "hls", "Preserve", map[string]string{
		"manifest_url": fixture.server.URL + "/hls/stream.m3u8?stream=" + stream + "&token=token-0",
	})
	waitRecordingSequenceCount(t, client, base, recording.ID, 4, 40*time.Second)
	stopRecording(t, client, base, recording.ID)
	waitRuntimeRecordingState(t, client, base, recording.ID, domain.StateStopped, 20*time.Second)
	stopRuntimeHostProcess(original)
	client.CloseIdleConnections()

	// Make the existing application a signed installed predecessor. Selection
	// on the next Host must reverify it before switching to its image.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	installer, err := install.NewInstaller(filepath.Join(data, "runtime"), map[string]ed25519.PublicKey{"old-test": pub}, currentHostCompatibility())
	if err != nil {
		t.Fatal(err)
	}
	if _, err = installer.Stage(ctx, install.LocalDirectorySource{Directory: priorPackage}); err != nil {
		t.Fatal(err)
	}
	receipt := strings.Repeat("7a", 16)
	transition := []string{"IR_UPGRADE_BUNDLED_LOCAL=1", "IR_IMAGE_BUNDLE_UPGRADE_FROM_VERSION=" + priorVersion,
		"IR_IMAGE_BUNDLE_UPGRADE_FROM_COMMIT=" + prior, "IR_INSTALL_COMMIT_ID=" + receipt,
		"IR_APPLICATION_AUTO_UPDATE=1", "IR_APPLICATION_AUTO_UPDATE_INTERVAL_SECONDS=2"}
	current := start(a.hostA, a.storageLocalBinary, transition...)
	waitRuntimeStatus(t, ctx, client, base, func(s httpapi.Status) bool {
		return s.Host.Version == target && s.Application.Version == target && s.AutomaticUpdate != nil && s.AutomaticUpdate.State == "deferred"
	}, current)
	check := func() {
		t.Helper()
		kept := getRecording(t, data, client, base, recording.ID)
		if kept.ID != recording.ID || kept.State != domain.StateStopped || len(kept.Gaps) != 0 {
			t.Fatal("archived recording changed")
		}
		verifyRuntimeRecordingSegments(t, data, kept, stream, 1, 4)
	}
	check()
	if err := writeAtomicPrivate(filepath.Join(data, "runtime", "state", "install-commit"), []byte(receipt)); err != nil {
		t.Fatal(err)
	}
	advanced := func(s httpapi.Status) bool {
		return s.Host.Version == target && s.Application.Version == next && s.DefaultEngine != nil && s.DefaultEngine.Version == next
	}
	waitRuntimeStatus(t, ctx, client, base, advanced, current)
	check()
	stopRuntimeHostProcess(current)
	client.CloseIdleConnections()
	restarted := start(a.hostA, a.storageLocalBinary, transition...)
	waitRuntimeStatus(t, ctx, client, base, advanced, restarted)
	check()
}
