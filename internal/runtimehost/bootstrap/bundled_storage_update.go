package bootstrap

import (
	"context"
	"debug/buildinfo"
	"errors"
	"path/filepath"

	"github.com/integrated-recorder/core/internal/plugintrust"
	"github.com/integrated-recorder/core/internal/runtimehost/generation"
	"github.com/integrated-recorder/core/internal/runtimehost/install"
	"github.com/integrated-recorder/core/internal/runtimehost/release"
	"github.com/integrated-recorder/core/internal/runtimehost/storagecatalog"
	"github.com/integrated-recorder/core/internal/storageproto"
)

// Existing v1 Hosts require exactly four signed roles. New adapter-runtime
// binaries can also serve storage.local in a separate process. Build metadata
// distinguishes the legacy HLS-only executable. Authority comes from the
// verified release, the re-hashed import, and its actual provider descriptor.
func (c *updateController) stageBundledStorage(ctx context.Context, active generation.Generation, installed install.VerifiedRelease) (string, error) {
	current := active.StorageProviderSetID
	manifest := installed.Manifest
	if c.storageCatalog == nil || current == "" || active.StorageInstanceID == "" || manifest.Channel != "stable" || !numericRelease.MatchString(manifest.ReleaseVersion) {
		return current, nil
	}
	path := installed.ArtifactPaths[release.RoleAdapterRuntime]
	if path == "" || filepath.Dir(path) != installed.Directory {
		return "", errors.New("bundled plugin path invalid")
	}
	info, err := buildinfo.ReadFile(path)
	if err != nil || info.Path != "github.com/integrated-recorder/core/cmd/bundled-plugins" {
		return current, nil
	}
	from, err := c.storageCatalog.LoadSet(current)
	if err != nil {
		return "", err
	}
	if from.Artifact.ID != "local" || from.EffectiveAttestation() != plugintrust.NewBundled() || !newerStableVersion(manifest.ReleaseVersion, from.Artifact.Version) {
		return current, nil
	}
	expected := storagecatalog.Expected{ID: "local", Version: manifest.ReleaseVersion, ProtocolVersion: storageproto.Version}
	for _, a := range manifest.Artifacts {
		if a.Role == release.RoleAdapterRuntime {
			expected.SHA256, expected.Size = a.SHA256, a.Size
		}
	}
	artifact, err := c.storageCatalog.Import(ctx, path, expected)
	if err != nil {
		return "", err
	}
	next, err := c.storageCatalog.CreateSetWithAttestation(artifact.Digest, from.Config, plugintrust.NewBundled())
	if err != nil || !liveStorageSetsCompatible(from, next) {
		return "", errors.New("incompatible bundled provider")
	}
	if err := c.probeStorageProvider(ctx, next.ID); err != nil {
		return "", err
	}
	return next.ID, nil
}

func (c *updateController) signedStoragePinsMatch(active, staged generation.Generation, manifest release.Manifest) bool {
	if active.StorageInstanceID != staged.StorageInstanceID {
		return false
	}
	if active.StorageProviderSetID == staged.StorageProviderSetID {
		return true
	}
	if !c.liveStorageCompatible(active, staged) {
		return false
	}
	from, err := c.storageCatalog.LoadSet(active.StorageProviderSetID)
	if err != nil || from.Artifact.ID != "local" || !newerStableVersion(manifest.ReleaseVersion, from.Artifact.Version) {
		return false
	}
	to, err := c.storageCatalog.LoadSet(staged.StorageProviderSetID)
	if err != nil || to.Artifact.Version != manifest.ReleaseVersion {
		return false
	}
	for _, a := range manifest.Artifacts {
		if a.Role == release.RoleAdapterRuntime {
			return a.SHA256 == to.Artifact.Digest && a.Size == to.Artifact.Size
		}
	}
	return false
}

// The durable active generation is authoritative. Publish catalog defaults
// only after the switch, without applying or replacing a pending root edit.
// Startup can reconstruct these pointers from the immutable active pin.
func (c *updateController) publishBundledStorage(previous, active generation.Generation) error {
	if previous.StorageProviderSetID == active.StorageProviderSetID || !c.liveStorageCompatible(previous, active) {
		return nil
	}
	next, err := c.storageCatalog.LoadSet(active.StorageProviderSetID)
	if err != nil || next.Artifact.ID != "local" {
		return err
	}
	if err := c.storageCatalog.InstallWithAttestation(next.Artifact, plugintrust.NewBundled()); err != nil {
		return err
	}
	instance, err := c.storageCatalog.LoadStorageInstance(active.StorageInstanceID)
	if err != nil || instance.DesiredSetID != previous.StorageProviderSetID {
		return err
	}
	return c.storageCatalog.UpdateStorageInstanceSet(instance.ID, next.ID)
}

func pinnedBundledLocal(catalog *storagecatalog.Catalog, active generation.Generation, imagePath, imageVersion string) (string, error) {
	if active.StorageProviderSetID == "" || !numericRelease.MatchString(active.Version) {
		return imagePath, nil
	}
	set, err := catalog.LoadSet(active.StorageProviderSetID)
	if err != nil {
		return "", err
	}
	if set.Artifact.ID == "local" && set.EffectiveAttestation() == plugintrust.NewBundled() &&
		numericRelease.MatchString(set.Artifact.Version) && !newerStableVersion(imageVersion, set.Artifact.Version) {
		return catalog.ArtifactPath(set.Artifact.Digest)
	}
	return imagePath, nil
}
