package bootstrap

import (
	"context"
	"errors"
	"path/filepath"

	"github.com/integrated-recorder/core/internal/plugintrust"
	"github.com/integrated-recorder/core/internal/runtimehost/generation"
	"github.com/integrated-recorder/core/internal/runtimehost/httpapi"
	"github.com/integrated-recorder/core/internal/runtimehost/storagecatalog"
	"github.com/integrated-recorder/core/internal/storage"
	"github.com/integrated-recorder/core/internal/storageprocess"
)

func adoptionPair(from, to storagecatalog.Set) bool {
	local := func(s storagecatalog.Set) bool {
		return s.Artifact.ID == "local" && s.EffectiveAttestation() == plugintrust.NewBundled()
	}
	// Different protocol versions may expose the same archive at different
	// paths. This only admits the pair to the two live archive proofs below.
	if from.OfficialNFS() {
		return local(to) || (from.ID != to.ID && to.OfficialNFS())
	}
	return local(from) && to.OfficialNFS()
}

// AdoptStorageInstance switches only between two views of the same archive.
// Ordinary activation retains its empty-archive rule for different backends.
func (c *updateController) AdoptStorageInstance(ctx context.Context, id string, request httpapi.StorageAdoptionRequest) (httpapi.StorageProviderStatus, error) {
	var empty httpapi.StorageProviderStatus
	if !request.Valid() {
		return empty, httpapi.NewControllerError("invalid_request")
	}
	op, cancel, err := c.beginStorageActivation(ctx)
	if err != nil {
		return empty, err
	}
	defer cancel()
	defer c.releaseOperation()
	if c.registry == nil || c.storageCatalog == nil {
		return empty, httpapi.NewControllerError("storage_provider_unavailable")
	}
	snap := c.registry.Snapshot()
	active, ok := snap.Generations[snap.ActiveGenerationID]
	if !ok || active.State != generation.StateActive || snap.StagedGenerationID != "" || snap.ActivationPending() {
		return empty, httpapi.NewControllerError("storage_operation_conflict")
	}
	target, instance, err := c.currentStorageInstanceSet(id)
	if err != nil {
		return empty, err
	}
	if storageSetReference(instance.ID, target) != request.ExpectedSetID {
		return empty, httpapi.NewControllerError("storage_operation_conflict")
	}
	if active.StorageProviderSetID == target.ID && active.StorageInstanceID == instance.ID {
		return c.StorageStatus(op)
	}
	source, err := c.storageCatalog.LoadSet(active.StorageProviderSetID)
	if err != nil || !adoptionPair(source, target) {
		return empty, httpapi.NewControllerError("storage_adoption_unavailable")
	}
	if len(snap.Leases) > 0 || !c.stagingIdle() {
		return empty, httpapi.NewControllerError("storage_backend_in_use")
	}
	if err := c.probeStorageProvider(op, target.ID); err != nil {
		return empty, httpapi.NewControllerError("storage_provider_probe_failed")
	}
	// Reject another root before allowing the candidate engine to open it.
	if err := c.verifyArchiveViews(op, source.ID, target.ID); err != nil {
		return empty, err
	}
	var fenceErr error
	err = c.commitStorageGeneration(op, active, target.ID, instance.ID, func(next string) error {
		// The previous Control has now stopped accepting work and drained.
		// Recheck at the handoff boundary, not only before starting the Engine.
		fenceErr = c.finishAdoption(op, active, next, instance)
		return fenceErr
	})
	if err != nil {
		if fenceErr != nil {
			return empty, fenceErr
		}
		return empty, httpapi.NewControllerError("storage_activation_failed")
	}
	return c.StorageStatus(op)
}

func (c *updateController) stagingIdle() bool {
	entries, err := readDirIfPresent(filepath.Join(c.config.DataDir, "runtime", "storage-staging"))
	return err == nil && len(entries) == 0
}
func (c *updateController) verifyArchiveViews(ctx context.Context, from, to string) error {
	root := filepath.Join(c.config.DataDir, "runtime", "storage-providers")
	source, err := storageprocess.StartSet(ctx, root, from)
	if err != nil {
		return httpapi.NewControllerError("storage_provider_unavailable")
	}
	defer source.Close()
	target, err := storageprocess.StartSet(ctx, root, to)
	if err != nil {
		return httpapi.NewControllerError("storage_provider_unavailable")
	}
	defer target.Close()
	if err = storage.VerifySharedArchive(ctx, source.ObjectStore(), target.ObjectStore()); err != nil {
		return httpapi.NewControllerError("storage_archive_mismatch")
	}
	return nil
}
func (c *updateController) finishAdoption(ctx context.Context, active generation.Generation, next string, instance storagecatalog.StorageInstance) error {
	if len(c.registry.Snapshot().Leases) != 0 || !c.stagingIdle() {
		return httpapi.NewControllerError("storage_backend_in_use")
	}
	if err := c.verifyArchiveViews(ctx, active.StorageProviderSetID, instance.DesiredSetID); err != nil {
		return err
	}
	set, _, err := c.currentStorageInstanceSet(instance.ID)
	if err != nil || set.ID != instance.DesiredSetID {
		return httpapi.NewControllerError("storage_operation_conflict")
	}
	activate := func(protected []generation.Lease) error {
		if len(protected) != 0 || !c.stagingIdle() {
			return httpapi.NewControllerError("storage_backend_in_use")
		}
		if ctx.Err() != nil {
			return httpapi.NewControllerError("storage_operation_conflict")
		}
		if e := c.registry.ActivateQuiescent(next, active.ID); e != nil {
			if errors.Is(e, generation.ErrLeaseExists) {
				return httpapi.NewControllerError("storage_backend_in_use")
			}
			return httpapi.NewControllerError("storage_operation_conflict")
		}
		return nil
	}
	if c.ownerAuthority != nil {
		return c.ownerAuthority.WithProtectedLeases(activate)
	}
	return activate(nil)
}
