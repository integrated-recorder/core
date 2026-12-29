package bootstrap

import (
	"context"
	"crypto/ed25519"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"time"

	"github.com/integrated-recorder/core/internal/adapterhost"
	"github.com/integrated-recorder/core/internal/buildinfo"
	"github.com/integrated-recorder/core/internal/plugintrust"
	"github.com/integrated-recorder/core/internal/runtimehost/adaptercatalog"
	"github.com/integrated-recorder/core/internal/runtimehost/generation"
	"github.com/integrated-recorder/core/internal/runtimehost/install"
	"github.com/integrated-recorder/core/internal/runtimehost/release"
)

// A web update stages the signed generic adapter alongside the new Engine,
// keeping every other immutable pin. A scan of mutable plugin sources here
// could accidentally install an unrelated edit as part of an application.
func (c *updateController) stageBundledHLS(ctx context.Context, candidate generation.Generation, manifest release.Manifest) (string, error) {
	current := candidate.AdapterSetID
	classified, ok := c.adapterCatalog.(classifiedAdapterCatalog)
	if !ok || current == "" || manifest.Channel != "stable" || !numericRelease.MatchString(candidate.Version) {
		return current, nil
	}
	from, err := c.adapterCatalog.Load(current)
	if err != nil {
		return "", err
	}
	var sources []adaptercatalog.Source
	var replacement bool
	for _, e := range from.Entries {
		path := filepath.Join(from.Directory, e.BinaryName)
		if e.AdapterID == "hls" && e.EffectiveAttestation() == plugintrust.NewBundled() && newerStableVersion(candidate.Version, e.Version) {
			binary, cleanup, err := prepareBundledHLSSource(ctx, c.config, candidate, current, c.adapterCatalog, c.trustedKeys, c.compatibility)
			if err != nil {
				return "", err
			}
			defer cleanup()
			if binary == path {
				return current, nil // Legacy signed role without an HLS adapter.
			}
			path, replacement = binary, true
		}
		sources = append(sources, adaptercatalog.Source{Path: path, Attestation: e.EffectiveAttestation(), AllowedIDs: []string{e.AdapterID}})
	}
	if !replacement {
		return current, nil
	}
	selected, err := classified.ReconcileClassified(ctx, current, sources)
	if err != nil || selected.RejectedCount != 0 || !onlySignedHLSChanged(from, selected, manifest) {
		return "", errors.New("signed bundled adapter set invalid")
	}
	return selected.ID, nil
}

// Revalidate both pinned sets at the launch boundary. An application
// candidate cannot smuggle in a Registry selection or an instance edit.
func (c *updateController) applicationPinsMatch(active, staged generation.Generation, manifest release.Manifest) bool {
	if active.State != generation.StateActive || !c.signedStoragePinsMatch(active, staged, manifest) {
		return false
	}
	if active.AdapterSetID == staged.AdapterSetID {
		return true
	}
	if c.adapterCatalog == nil {
		return false
	}
	from, err := c.adapterCatalog.Load(active.AdapterSetID)
	if err != nil || from.ID != active.AdapterSetID {
		return false
	}
	to, err := c.adapterCatalog.Load(staged.AdapterSetID)
	return err == nil && to.ID == staged.AdapterSetID && onlySignedHLSChanged(from, to, manifest)
}

func onlySignedHLSChanged(from, to adaptercatalog.Snapshot, manifest release.Manifest) bool {
	if len(from.Entries) != len(to.Entries) || manifest.Channel != "stable" {
		return false
	}
	var artifact release.Artifact
	for _, a := range manifest.Artifacts {
		if a.Role == release.RoleAdapterRuntime {
			artifact = a
		}
	}
	changed := false
	for i, e := range from.Entries {
		t := to.Entries[i]
		if e.AdapterID != "hls" {
			if !reflect.DeepEqual(e, t) {
				return false
			}
			continue
		}
		if t.AdapterID != e.AdapterID || t.ProtocolVersion != e.ProtocolVersion ||
			e.EffectiveAttestation() != plugintrust.NewBundled() || t.EffectiveAttestation() != plugintrust.NewBundled() ||
			!newerStableVersion(t.Version, e.Version) || t.Version != manifest.ReleaseVersion ||
			artifact.SHA256 == "" || t.ArtifactSHA256 != artifact.SHA256 || t.ArtifactSize != artifact.Size {
			return false
		}
		changed = true
	}
	return changed
}

// Preserve a signed web update on both periodic scans and Host restart.
// Never execute an arbitrary path in active application state.
func pinnedBundledHLS(catalog hostAdapterCatalog, active generation.Generation, imagePath string) (string, error) {
	if catalog == nil || active.AdapterSetID == "" || !numericRelease.MatchString(active.Version) {
		return imagePath, nil
	}
	set, err := catalog.Load(active.AdapterSetID)
	if err != nil {
		return "", err
	}
	for _, e := range set.Entries {
		if e.AdapterID == "hls" && e.EffectiveAttestation() == plugintrust.NewBundled() &&
			e.BinaryName == adaptercatalog.BinaryPrefix+"hls" && numericRelease.MatchString(e.Version) &&
			!newerStableVersion(buildinfo.Current().Version, e.Version) {
			return filepath.Join(set.Directory, e.BinaryName), nil
		}
	}
	return imagePath, nil
}

// prepareBundledHLSSource selects only Host-owned bundled HLS bytes. A signed
// release's historical adapter-runtime role is not necessarily HLS. Probe its
// verified bytes before giving them bundled HLS authority. The caller must
// invoke cleanup after ReconcileClassified has finished importing the source.
func prepareBundledHLSSource(ctx context.Context, config Config, target generation.Generation, fallbackSetID string, catalog hostAdapterCatalog, keys map[string]ed25519.PublicKey, compatibility release.HostCompatibility) (string, func(), error) {
	noop := func() {}
	fallback := config.BundledHLSBinary
	var pinned *adaptercatalog.Entry
	if catalog != nil && fallbackSetID != "" {
		snapshot, err := catalog.Load(fallbackSetID)
		if err != nil {
			return "", noop, err
		}
		for _, entry := range snapshot.Entries {
			if entry.AdapterID == "hls" && entry.BinaryName == adaptercatalog.BinaryPrefix+"hls" &&
				entry.EffectiveAttestation() == plugintrust.NewBundled() {
				copy := entry
				pinned = &copy
				fallback = filepath.Join(snapshot.Directory, entry.BinaryName)
				break
			}
		}
	}
	if ctx == nil || target.Version == "" || target.Commit == "" {
		return fallback, noop, nil
	}
	runtimeRoot := filepath.Join(config.DataDir, "runtime")
	present, err := installedReleaseDirectoryPresent(runtimeRoot, target.Version, target.Commit)
	if err != nil || !present {
		return fallback, noop, err
	}
	installed, err := install.InspectInstalledRelease(runtimeRoot, install.ReleaseDirectoryID(target.Version, target.Commit), keys, compatibility)
	if err != nil {
		return fallback, noop, err
	}
	if installed.Manifest.ReleaseVersion != target.Version || !strings.EqualFold(installed.Manifest.Commit, target.Commit) || installed.Manifest.Channel != "stable" {
		return fallback, noop, nil
	}
	// An equal version with different bytes is an identity conflict. Never
	// replace an existing pin, and never regress to an older image or release.
	if pinned != nil && !newerStableVersion(installed.Manifest.ReleaseVersion, pinned.Version) {
		return fallback, noop, nil
	}
	var artifact release.Artifact
	for _, item := range installed.Manifest.Artifacts {
		if item.Role == release.RoleAdapterRuntime {
			artifact = item
			break
		}
	}
	source := installed.ArtifactPaths[release.RoleAdapterRuntime]
	if source == "" || artifact.Role == "" || filepath.Dir(source) != installed.Directory {
		return fallback, noop, nil
	}
	// The catalog recognizes the canonical basename for its reserved HLS
	// collision policy. Copy into a private directory and reverify the copied
	// bytes before executing or importing them.
	dir, err := os.MkdirTemp(runtimeRoot, "bundled-hls-")
	if err != nil {
		return "", noop, err
	}
	cleanup := func() { _ = os.RemoveAll(dir) }
	path := filepath.Join(dir, adaptercatalog.BinaryPrefix+"hls")
	if err := copyVerifiedBundledHLS(ctx, source, path, artifact); err != nil {
		cleanup()
		return "", noop, err
	}
	probeCtx, cancel := context.WithTimeout(ctx, 6*time.Second)
	host, err := adapterhost.DiscoverDirs(probeCtx, []string{dir}, nil)
	valid := false
	if err == nil {
		for _, item := range host.List() {
			if item.Status.State == "ready" && item.Descriptor != nil &&
				item.Descriptor.ID == "hls" && item.Descriptor.Version == installed.Manifest.ReleaseVersion {
				valid = true
			}
		}
		host.Close()
	}
	cancel()
	if !valid {
		cleanup()
		return fallback, noop, nil
	}
	return path, cleanup, nil
}

func copyVerifiedBundledHLS(ctx context.Context, source, destination string, artifact release.Artifact) error {
	if ctx == nil {
		return errors.New("bundled adapter context is unavailable")
	}
	input, err := os.Open(source)
	if err != nil {
		return err
	}
	defer input.Close()
	output, err := os.OpenFile(destination, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0500)
	if err != nil {
		return err
	}
	// The signed size is bounded by InspectInstalledRelease. Reverify the
	// private copy before it can be launched even if the source changed.
	_, copyErr := io.CopyN(output, input, artifact.Size)
	closeErr := output.Close()
	if copyErr != nil {
		return copyErr
	}
	if closeErr != nil {
		return closeErr
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return release.VerifyArtifactFile(destination, artifact)
}
