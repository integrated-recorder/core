package bootstrap

import (
	"context"
	"errors"
	"reflect"

	"github.com/integrated-recorder/core/internal/plugintrust"
	"github.com/integrated-recorder/core/internal/runtimehost/generation"
	"github.com/integrated-recorder/core/internal/runtimehost/storagecatalog"
	"github.com/integrated-recorder/core/internal/storageproto"
)

// liveStorageCompatible permits recording ownership transfer only when both
// generations use the same instance and the same physical storage contract.
// The caller must still perform the normal fenced recording handover.
func (c *updateController) liveStorageCompatible(source, target generation.Generation) bool {
	if source.StorageInstanceID != target.StorageInstanceID {
		return false
	}
	if source.StorageProviderSetID == "" || target.StorageProviderSetID == "" {
		return false
	}
	if source.StorageProviderSetID == target.StorageProviderSetID {
		return true
	}
	if source.StorageInstanceID == "" || c == nil || c.storageCatalog == nil {
		return false
	}
	from, err := c.storageCatalog.LoadSet(source.StorageProviderSetID)
	if err != nil {
		return false
	}
	to, err := c.storageCatalog.LoadSet(target.StorageProviderSetID)
	return err == nil && liveStorageSetsCompatible(from, to)
}

// A provider version must retain its identity, protocol, admission authority
// and exact configuration. Registry versions are admitted by the official
// authority. Local is bundled by the Host. Different roots and NFS exports
// always require the separate explicit archive adoption procedure.
func liveStorageSetsCompatible(from, to storagecatalog.Set) bool {
	if from.Artifact.ID == "" || from.Artifact.ID != to.Artifact.ID ||
		from.Artifact.ProtocolVersion != storageproto.Version || to.Artifact.ProtocolVersion != storageproto.Version ||
		!reflect.DeepEqual(from.Config, to.Config) {
		return false
	}
	a, b := from.EffectiveAttestation(), to.EffectiveAttestation()
	if a != b {
		return false
	}
	if from.Artifact.ID == "local" {
		return a == plugintrust.NewBundled() && len(from.Config.Values["root"]) > 0
	}
	if from.Artifact.ID == "nfs" {
		return from.OfficialNFS() && to.OfficialNFS()
	}
	// Other providers do not currently declare a cross-version archive
	// layout contract. Keep their generations pinned until one is available.
	return false
}

// reconcileLiveStorageUpdateLocked advances only the active instance to an
// installed, compatible provider version. The Host operation gate must be
// held. Existing generations and their provider processes retain their pins.
// A failed probe or activation leaves the old generation serving recordings.
func (c *updateController) reconcileLiveStorageUpdateLocked(ctx context.Context) (bool, error) {
	if ctx == nil || c == nil || c.registry == nil || c.storageCatalog == nil {
		return false, nil
	}
	snapshot := c.registry.Snapshot()
	active, ok := snapshot.Generations[snapshot.ActiveGenerationID]
	if !ok || active.State != generation.StateActive || snapshot.StagedGenerationID != "" ||
		snapshot.ActivationPending() || active.StorageProviderSetID == "" || active.StorageInstanceID == "" {
		return false, nil
	}
	from, err := c.storageCatalog.LoadSet(active.StorageProviderSetID)
	if err != nil {
		return false, err
	}
	instance, err := c.storageCatalog.LoadStorageInstance(active.StorageInstanceID)
	if err != nil || instance.ProviderID != from.Artifact.ID {
		return false, errors.New("active storage instance is unavailable")
	}
	desired, err := c.storageCatalog.LoadSet(instance.DesiredSetID)
	if err != nil {
		return false, err
	}
	// A pending location or credential edit must never become an automatic
	// storage switch, even when a new provider version is installed.
	if !reflect.DeepEqual(from.Config, desired.Config) || desired.Artifact.ID != from.Artifact.ID {
		return false, nil
	}
	installed, err := c.installedStorageArtifact(from.Artifact.ID)
	if err != nil {
		return false, err
	}
	if installed.Digest == from.Artifact.Digest || !newerStableVersion(installed.Version, from.Artifact.Version) {
		return false, nil
	}
	if from.Artifact.ID == "nfs" {
		authority, ok, err := c.storageCatalog.InstalledAttestation("nfs")
		if err != nil || !ok || !canCarryNFSConfig(from, installed, authority) {
			return false, err
		}
	}
	next, err := c.storageCatalog.CreateInstalledSet(from.Artifact.ID, from.Config)
	if err != nil {
		return false, err
	}
	if !liveStorageSetsCompatible(from, next) {
		return false, nil
	}
	intent, err := readAutomaticIntent(c.config.DataDir)
	if err != nil || intent.HeldStorageSet == next.ID {
		return false, err
	}
	// A previously activated version still present in the registry may have
	// been explicitly rolled back. Do not immediately promote it again.
	for _, prior := range snapshot.Generations {
		if prior.StorageInstanceID == instance.ID && prior.StorageProviderSetID == next.ID &&
			(prior.State == generation.StateDraining || prior.State == generation.StateRetired) {
			return false, nil
		}
	}
	// A desired set from another version is not ours to overwrite.
	if desired.ID != from.ID && desired.ID != next.ID {
		return false, nil
	}
	if err := c.probeStorageProvider(ctx, next.ID); err != nil {
		return false, err
	}
	// Persist the desired version before activation, as with other instance
	// configuration. On failure the active pin remains unchanged and a later
	// pass can retry the same validated candidate.
	if desired.ID != next.ID {
		if err := c.storageCatalog.UpdateStorageInstanceSet(instance.ID, next.ID); err != nil {
			return false, err
		}
	}
	if err := c.activateStorageGeneration(ctx, active, next.ID, instance.ID); err != nil {
		return false, err
	}
	return true, nil
}
