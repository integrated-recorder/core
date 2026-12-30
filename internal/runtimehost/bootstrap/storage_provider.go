package bootstrap

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"sync"
	"time"

	"github.com/integrated-recorder/core/internal/plugintrust"
	"github.com/integrated-recorder/core/internal/runtimehost/generation"
	"github.com/integrated-recorder/core/internal/runtimehost/httpapi"
	"github.com/integrated-recorder/core/internal/runtimehost/installation"
	"github.com/integrated-recorder/core/internal/runtimehost/storagecatalog"
	"github.com/integrated-recorder/core/internal/storage"
	"github.com/integrated-recorder/core/internal/storageprocess"
	"github.com/integrated-recorder/core/internal/storageproto"
)

var _ httpapi.StorageController = (*updateController)(nil)
var _ httpapi.StorageInstanceController = (*updateController)(nil)

// Set IDs pin the complete configuration, including secrets. Keep those IDs
// private. A Host restart deliberately invalidates pending confirmations.
var storageReferenceKey = sync.OnceValue(func() []byte {
	key := make([]byte, 32)
	rand.Read(key)
	return key
})

func storageSetReference(instanceID string, set storagecatalog.Set) string {
	if len(set.Config.Secrets) == 0 {
		return set.ID
	}
	mac := hmac.New(sha256.New, storageReferenceKey())
	mac.Write([]byte(instanceID + "\x00" + set.ID))
	return hex.EncodeToString(mac.Sum(nil))
}

func ensureBundledLocalStorage(ctx context.Context, catalog *storagecatalog.Catalog, binary, archiveRoot string) (storagecatalog.Set, error) {
	if ctx == nil {
		return storagecatalog.Set{}, storageproto.NewDiagnosticError("bundled_storage_configuration", "context_unavailable")
	}
	if err := ctx.Err(); err != nil {
		return storagecatalog.Set{}, err
	}
	if catalog == nil || !filepath.IsAbs(binary) || filepath.Clean(binary) != binary ||
		!filepath.IsAbs(archiveRoot) || filepath.Clean(archiveRoot) != archiveRoot {
		return storagecatalog.Set{}, storageproto.NewDiagnosticError("bundled_storage_configuration", "invalid_configuration")
	}
	artifact, err := catalog.ImportBundled(ctx, binary, "local")
	if err != nil {
		// ImportBundled returns a safe, stage-specific diagnostic while retaining
		// ErrInvalidArtifact compatibility. Do not replace it with a generic
		// message: the startup log is the operator's only source for this stage.
		return storagecatalog.Set{}, err
	}
	rootValue, err := json.Marshal(archiveRoot)
	if err != nil {
		return storagecatalog.Set{}, storageproto.NewDiagnosticError("bundled_storage_configuration", "archive_root_encoding_failed", err)
	}
	if err := catalog.InstallWithAttestation(artifact, plugintrust.NewBundled()); err != nil {
		return storagecatalog.Set{}, storageproto.NewDiagnosticError("bundled_storage_install", "artifact_install_failed", err)
	}
	set, err := catalog.CreateInstalledSet("local", storagecatalog.SetConfig{
		Values: map[string]json.RawMessage{"root": rootValue},
	})
	if err != nil {
		return storagecatalog.Set{}, storageproto.NewDiagnosticError("bundled_storage_set_create", "storage_set_create_failed", err)
	}
	if err := catalog.SelectDesiredSet("local", set.ID); err != nil {
		return storagecatalog.Set{}, storageproto.NewDiagnosticError("bundled_storage_set_select", "storage_set_select_failed", err)
	}
	return set, nil
}

func probeStorageProviderSet(ctx context.Context, catalogRoot, setID string) error {
	if ctx == nil {
		return storageproto.NewDiagnosticError("storage_provider_set_probe", "context_unavailable")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if setID == "" {
		return storageproto.NewDiagnosticError("storage_provider_set_probe", "invalid_probe_input")
	}
	provider, err := storageprocess.StartSet(ctx, catalogRoot, setID)
	if err != nil {
		return err
	}
	closed := false
	defer func() {
		if !closed {
			_ = provider.Close()
		}
	}()
	if err := storage.ProbePhysicalObjectStore(ctx, provider.ObjectStore()); err != nil {
		code := "provider_probe_failed"
		var probeErr *storage.ProbeError
		if errors.As(err, &probeErr) && probeErr != nil {
			code = probeErr.OperationCode()
		}
		return storageproto.NewDiagnosticError("physical_storage_probe", code, err)
	}
	if err := provider.Close(); err != nil {
		return storageproto.NewDiagnosticError("storage_provider_process_cleanup", "process_cleanup_failed", err)
	}
	closed = true
	return nil
}

func (c *updateController) StorageStatus(ctx context.Context) (httpapi.StorageProviderStatus, error) {
	if ctx == nil || ctx.Err() != nil || c.registry == nil {
		return httpapi.StorageProviderStatus{}, httpapi.NewControllerError("internal_error")
	}
	snapshot := c.registry.Snapshot()
	active, exists := snapshot.Generations[snapshot.ActiveGenerationID]
	if !exists || active.State != generation.StateActive {
		return httpapi.StorageProviderStatus{}, httpapi.NewControllerError("storage_provider_unavailable")
	}
	status := httpapi.StorageProviderStatus{
		Primary:   httpapi.PrimaryStorageStatus{Kind: "plugin", ProviderID: "local", State: "ready"},
		Providers: []httpapi.StorageProviderSummary{},
	}
	activeSet := storagecatalog.Set{}
	if c.storageCatalog == nil || active.StorageProviderSetID == "" {
		return httpapi.StorageProviderStatus{}, httpapi.NewControllerError("storage_provider_unavailable")
	}
	set, err := c.storageCatalog.LoadSet(active.StorageProviderSetID)
	if err != nil {
		return httpapi.StorageProviderStatus{}, httpapi.NewControllerError("storage_provider_unavailable")
	}
	activeSet = set
	status.Primary = httpapi.PrimaryStorageStatus{Kind: "plugin", ProviderID: set.Artifact.ID, InstanceID: active.StorageInstanceID, Version: set.Artifact.Version, State: "ready"}
	installed, err := c.storageCatalog.Installed()
	if err != nil {
		return httpapi.StorageProviderStatus{}, httpapi.NewControllerError("storage_provider_unavailable")
	}
	byID := make(map[string]storagecatalog.Artifact, len(installed)+1)
	for _, artifact := range installed {
		byID[artifact.ID] = artifact
	}
	// An active or draining generation may pin an artifact that is no longer
	// the installed default. Keep it visible only when there is no current
	// installed artifact for that provider; never let an older generation
	// overwrite the installed version in the inventory projection.
	if activeSet.ID != "" {
		if _, exists := byID[activeSet.Artifact.ID]; !exists {
			byID[activeSet.Artifact.ID] = activeSet.Artifact
		}
	}
	generationIDs := make([]string, 0, len(snapshot.Generations))
	for id, item := range snapshot.Generations {
		if item.State == generation.StateActive || item.State == generation.StateDraining {
			generationIDs = append(generationIDs, id)
		}
	}
	sort.Strings(generationIDs)
	for _, id := range generationIDs {
		item := snapshot.Generations[id]
		if item.StorageProviderSetID == "" || id == active.ID {
			continue
		}
		set, setErr := c.storageCatalog.LoadSet(item.StorageProviderSetID)
		if setErr != nil {
			return httpapi.StorageProviderStatus{}, httpapi.NewControllerError("storage_provider_unavailable")
		}
		if _, exists := byID[set.Artifact.ID]; !exists {
			byID[set.Artifact.ID] = set.Artifact
		}
	}
	ids := make([]string, 0, len(byID))
	for id := range byID {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		artifact := byID[id]
		_, descriptor, describeErr := c.storageCatalog.DescribeArtifact(artifact.Digest)
		if describeErr != nil {
			return httpapi.StorageProviderStatus{}, httpapi.NewControllerError("storage_provider_unavailable")
		}
		configured := false
		providerSet, setErr := c.storageCatalog.DesiredSet(id)
		if setErr == nil {
			configured = providerSet.Artifact.Digest == artifact.Digest
		} else if !errors.Is(setErr, storagecatalog.ErrSetMissing) {
			return httpapi.StorageProviderStatus{}, httpapi.NewControllerError("storage_provider_unavailable")
		}
		activeProvider := activeSet.ID != "" && activeSet.Artifact.ID == id && activeSet.Artifact.Digest == artifact.Digest
		health := "unknown"
		if activeProvider {
			health = "ready" // Engine and Control readiness require a successful provider Probe.
		}
		summary := httpapi.StorageProviderSummary{
			ID: id, Name: descriptor.Name, Version: artifact.Version, Configured: configured,
			Active: activeProvider, Health: health, ConfigurationSchema: descriptor.ConfigurationSchema,
			Distribution: "registry", Uninstallable: true,
		}
		if id == "local" {
			summary.Distribution = "bundled"
			summary.ConfigurationManaged = true
			summary.Uninstallable = false
			// The provider configuration contains the Host-selected archive root.
			// Do not publish even its schema in a public response.
			summary.ConfigurationSchema = storageproto.Schema{Fields: []storageproto.Field{}}
		}
		status.Providers = append(status.Providers, summary)
	}
	return status, nil
}

func (c *updateController) ListStorageInstances(ctx context.Context) ([]httpapi.StorageInstanceSummary, error) {
	if ctx == nil || ctx.Err() != nil || c.storageCatalog == nil || c.registry == nil {
		return nil, httpapi.NewControllerError("storage_provider_unavailable")
	}
	snapshot := c.registry.Snapshot()
	active, activeOK := snapshot.Generations[snapshot.ActiveGenerationID]
	// Advertise this operation only on Hosts that implement it and only
	// for a pinned, trusted pair. The mutation rechecks both identities.
	var source storagecatalog.Set
	if activeOK && active.State == generation.StateActive && active.StorageProviderSetID != "" {
		set, err := c.storageCatalog.LoadSet(active.StorageProviderSetID)
		if err != nil {
			return nil, httpapi.NewControllerError("storage_provider_unavailable")
		}
		source = set
	}
	instances, err := c.storageCatalog.ListStorageInstances()
	if err != nil {
		return nil, httpapi.NewControllerError("storage_provider_unavailable")
	}
	installed, err := c.storageCatalog.Installed()
	if err != nil {
		return nil, httpapi.NewControllerError("storage_provider_unavailable")
	}
	installedByID := make(map[string]storagecatalog.Artifact, len(installed))
	for _, artifact := range installed {
		installedByID[artifact.ID] = artifact
	}
	result := make([]httpapi.StorageInstanceSummary, 0, len(instances))
	for _, instance := range instances {
		if err := ctx.Err(); err != nil {
			return nil, httpapi.NewControllerError("storage_provider_unavailable")
		}
		set, setErr := c.storageCatalog.LoadSet(instance.DesiredSetID)
		if setErr != nil || set.Artifact.ID != instance.ProviderID {
			return nil, httpapi.NewControllerError("storage_provider_unavailable")
		}
		_, descriptor, describeErr := c.storageCatalog.DescribeArtifact(set.Artifact.Digest)
		if describeErr != nil {
			return nil, httpapi.NewControllerError("storage_provider_unavailable")
		}
		health := "unknown"
		if current, ok := installedByID[instance.ProviderID]; !ok || current.Digest != set.Artifact.Digest {
			health = "unavailable"
		}
		isActive := activeOK && active.State == generation.StateActive && active.StorageProviderSetID == set.ID &&
			(active.StorageInstanceID == "" || active.StorageInstanceID == instance.ID)
		if isActive {
			health = "ready"
		}
		result = append(result, httpapi.StorageInstanceSummary{
			ID: instance.ID, DisplayName: instance.DisplayName, ProviderID: instance.ProviderID,
			ProviderName: descriptor.Name, DesiredSetID: storageSetReference(instance.ID, set),
			Active: isActive, Health: health,
			AdoptionAvailable: !isActive && health != "unavailable" && adoptionPair(source, set),
		})
	}
	return result, nil
}

func (c *updateController) CreateStorageInstance(ctx context.Context, request httpapi.StorageInstanceCreateRequest) (httpapi.StorageInstanceSummary, error) {
	if request.Validate() != nil {
		return httpapi.StorageInstanceSummary{}, httpapi.NewControllerError("invalid_request")
	}
	operationCtx, cancel, err := c.beginStorageOperation(ctx)
	if err != nil {
		return httpapi.StorageInstanceSummary{}, err
	}
	defer cancel()
	defer c.releaseOperation()
	if c.storageCatalog == nil || !pluginregistryIDValid(request.ProviderID) {
		return httpapi.StorageInstanceSummary{}, httpapi.NewControllerError("storage_provider_not_installed")
	}
	artifact, err := c.installedStorageArtifact(request.ProviderID)
	if err != nil {
		return httpapi.StorageInstanceSummary{}, httpapi.NewControllerError("storage_provider_not_installed")
	}
	if _, _, err := c.storageCatalog.DescribeArtifact(artifact.Digest); err != nil {
		return httpapi.StorageInstanceSummary{}, httpapi.NewControllerError("storage_provider_unavailable")
	}
	if err := operationCtx.Err(); err != nil {
		return httpapi.StorageInstanceSummary{}, httpapi.NewControllerError("storage_operation_conflict")
	}
	set, err := c.storageCatalog.CreateInstalledSet(request.ProviderID, storagecatalog.SetConfig{
		Values: cloneRawValues(request.Values), Secrets: cloneSecretValues(request.Secrets),
	})
	if err != nil {
		return httpapi.StorageInstanceSummary{}, httpapi.NewControllerError("storage_provider_not_configured")
	}
	if err := operationCtx.Err(); err != nil {
		return httpapi.StorageInstanceSummary{}, httpapi.NewControllerError("storage_operation_conflict")
	}
	instance, err := c.storageCatalog.CreateStorageInstance(request.DisplayName, request.ProviderID, set.ID)
	if err != nil {
		return httpapi.StorageInstanceSummary{}, httpapi.NewControllerError("storage_provider_not_configured")
	}
	return c.storageInstanceSummary(instance, false, "unknown")
}

func (c *updateController) StorageInstanceConfig(ctx context.Context, id string) (httpapi.StorageConfigView, error) {
	if ctx == nil || ctx.Err() != nil || c.storageCatalog == nil {
		return httpapi.StorageConfigView{}, httpapi.NewControllerError("storage_provider_unavailable")
	}
	instance, err := c.storageCatalog.LoadStorageInstance(id)
	if err != nil {
		return httpapi.StorageConfigView{}, httpapi.NewControllerError("storage_instance_not_found")
	}
	set, err := c.storageCatalog.LoadSet(instance.DesiredSetID)
	if err != nil || set.Artifact.ID != instance.ProviderID {
		return httpapi.StorageConfigView{}, httpapi.NewControllerError("storage_provider_unavailable")
	}
	_, descriptor, err := c.storageCatalog.DescribeArtifact(set.Artifact.Digest)
	if err != nil {
		return httpapi.StorageConfigView{}, httpapi.NewControllerError("storage_provider_unavailable")
	}
	return storageConfigView(set.Config, descriptor.ConfigurationSchema), nil
}

func (c *updateController) ConfigureStorageInstance(ctx context.Context, id string, request httpapi.StorageConfigRequest) (httpapi.StorageConfigView, error) {
	operationCtx, cancel, err := c.beginStorageOperation(ctx)
	if err != nil {
		return httpapi.StorageConfigView{}, err
	}
	defer cancel()
	defer c.releaseOperation()
	if c.storageCatalog == nil {
		return httpapi.StorageConfigView{}, httpapi.NewControllerError("storage_provider_not_installed")
	}
	instance, err := c.storageCatalog.LoadStorageInstance(id)
	if err != nil {
		return httpapi.StorageConfigView{}, httpapi.NewControllerError("storage_instance_not_found")
	}
	artifact, err := c.installedStorageArtifact(instance.ProviderID)
	if err != nil {
		return httpapi.StorageConfigView{}, httpapi.NewControllerError("storage_provider_not_installed")
	}
	_, descriptor, err := c.storageCatalog.DescribeArtifact(artifact.Digest)
	if err != nil {
		return httpapi.StorageConfigView{}, httpapi.NewControllerError("storage_provider_unavailable")
	}
	config := storagecatalog.SetConfig{Values: cloneRawValues(request.Values), Secrets: cloneSecretValues(request.Secrets)}
	old, oldErr := c.storageCatalog.LoadSet(instance.DesiredSetID)
	if oldErr != nil {
		return httpapi.StorageConfigView{}, httpapi.NewControllerError("storage_provider_unavailable")
	}
	reuse := old.Artifact.Digest == artifact.Digest
	if instance.ProviderID == "nfs" {
		authority, ok, err := c.storageCatalog.InstalledAttestation("nfs")
		if err != nil || !ok {
			return httpapi.StorageConfigView{}, httpapi.NewControllerError("storage_provider_unavailable")
		}
		reuse = reuse && authority == old.EffectiveAttestation() ||
			canCarryNFSConfig(old, artifact, authority)
	}
	if reuse {
		config.Values = cloneRawValues(old.Config.Values)
		config.Secrets = cloneSecretValues(old.Config.Secrets)
		for key, value := range request.Values {
			config.Values[key] = append(json.RawMessage(nil), value...)
		}
		for _, field := range descriptor.ConfigurationSchema.Fields {
			if field.Control == "secret" && request.Secrets[field.Key] != "" {
				config.Secrets[field.Key] = request.Secrets[field.Key]
			}
		}
	}
	if !applyStorageSecretEdits(instance.ProviderID, descriptor.ConfigurationSchema, &config, request) ||
		(reuse && !retainedStoragePasswordAllowed(old, config, request.Secrets)) {
		return httpapi.StorageConfigView{}, httpapi.NewControllerError("storage_provider_not_configured")
	}
	if err := operationCtx.Err(); err != nil {
		return httpapi.StorageConfigView{}, httpapi.NewControllerError("storage_operation_conflict")
	}
	set, err := c.storageCatalog.CreateInstalledSet(instance.ProviderID, config)
	if err != nil {
		return httpapi.StorageConfigView{}, httpapi.NewControllerError("storage_provider_not_configured")
	}
	if err := c.storageCatalog.UpdateStorageInstanceSet(id, set.ID); err != nil {
		return httpapi.StorageConfigView{}, httpapi.NewControllerError("storage_provider_not_configured")
	}
	return storageConfigView(set.Config, descriptor.ConfigurationSchema), nil
}

func (c *updateController) ProbeStorageInstance(ctx context.Context, id string) (httpapi.StorageProbeResult, error) {
	operationCtx, cancel, err := c.beginStorageOperation(ctx)
	if err != nil {
		return httpapi.StorageProbeResult{}, err
	}
	defer cancel()
	defer c.releaseOperation()
	set, _, err := c.currentStorageInstanceSet(id)
	if err != nil {
		return httpapi.StorageProbeResult{}, err
	}
	if err := c.probeStorageProvider(operationCtx, set.ID); err != nil {
		return httpapi.StorageProbeResult{}, httpapi.NewControllerError("storage_provider_probe_failed")
	}
	return httpapi.StorageProbeResult{State: "ready"}, nil
}

func (c *updateController) ActivateStorageInstance(ctx context.Context, id string) (httpapi.StorageProviderStatus, error) {
	operationCtx, cancel, err := c.beginStorageActivation(ctx)
	if err != nil {
		return httpapi.StorageProviderStatus{}, err
	}
	defer cancel()
	defer c.releaseOperation()
	if c.registry == nil || c.storageCatalog == nil {
		return httpapi.StorageProviderStatus{}, httpapi.NewControllerError("storage_provider_not_installed")
	}
	snapshot := c.registry.Snapshot()
	active, exists := snapshot.Generations[snapshot.ActiveGenerationID]
	if !exists || active.State != generation.StateActive {
		return httpapi.StorageProviderStatus{}, httpapi.NewControllerError("storage_provider_unavailable")
	}
	if snapshot.StagedGenerationID != "" {
		return httpapi.StorageProviderStatus{}, httpapi.NewControllerError("storage_operation_conflict")
	}
	set, instance, err := c.currentStorageInstanceSet(id)
	if err != nil {
		return httpapi.StorageProviderStatus{}, err
	}
	if err := c.probeStorageProvider(operationCtx, set.ID); err != nil {
		return httpapi.StorageProviderStatus{}, httpapi.NewControllerError("storage_provider_probe_failed")
	}
	if active.StorageProviderSetID == set.ID && active.StorageInstanceID == instance.ID {
		return c.StorageStatus(operationCtx)
	}
	samePhysicalBackend := samePhysicalStorageIdentity(c.storageCatalog, active.StorageProviderSetID, set)
	if !samePhysicalBackend {
		if len(snapshot.Leases) > 0 {
			return httpapi.StorageProviderStatus{}, httpapi.NewControllerError("storage_backend_in_use")
		}
		activeEmpty, err := c.archiveEmpty(operationCtx, active.StorageProviderSetID)
		if err != nil {
			return httpapi.StorageProviderStatus{}, httpapi.NewControllerError("storage_provider_unavailable")
		}
		candidateEmpty, err := c.archiveEmpty(operationCtx, set.ID)
		if err != nil {
			return httpapi.StorageProviderStatus{}, httpapi.NewControllerError("storage_provider_unavailable")
		}
		if !activeEmpty || !candidateEmpty {
			return httpapi.StorageProviderStatus{}, httpapi.NewControllerError("storage_backend_switch_requires_empty_archive")
		}
	}
	if err := c.activateStorageGeneration(operationCtx, active, set.ID, instance.ID); err != nil {
		return httpapi.StorageProviderStatus{}, httpapi.NewControllerError("storage_activation_failed")
	}
	return c.StorageStatus(operationCtx)
}

func (c *updateController) currentStorageInstanceSet(id string) (storagecatalog.Set, storagecatalog.StorageInstance, error) {
	if c.storageCatalog == nil {
		return storagecatalog.Set{}, storagecatalog.StorageInstance{}, httpapi.NewControllerError("storage_provider_not_installed")
	}
	instance, err := c.storageCatalog.LoadStorageInstance(id)
	if err != nil {
		return storagecatalog.Set{}, storagecatalog.StorageInstance{}, httpapi.NewControllerError("storage_instance_not_found")
	}
	installed, err := c.installedStorageArtifact(instance.ProviderID)
	if err != nil {
		return storagecatalog.Set{}, storagecatalog.StorageInstance{}, httpapi.NewControllerError("storage_provider_not_installed")
	}
	set, err := c.storageCatalog.LoadSet(instance.DesiredSetID)
	if err != nil || set.Artifact.ID != instance.ProviderID || set.Artifact.Digest != installed.Digest {
		return storagecatalog.Set{}, storagecatalog.StorageInstance{}, httpapi.NewControllerError("storage_provider_not_configured")
	}
	return set, instance, nil
}

func (c *updateController) storageInstanceSummary(instance storagecatalog.StorageInstance, active bool, health string) (httpapi.StorageInstanceSummary, error) {
	set, err := c.storageCatalog.LoadSet(instance.DesiredSetID)
	if err != nil {
		return httpapi.StorageInstanceSummary{}, httpapi.NewControllerError("storage_provider_unavailable")
	}
	_, descriptor, err := c.storageCatalog.DescribeArtifact(set.Artifact.Digest)
	if err != nil {
		return httpapi.StorageInstanceSummary{}, httpapi.NewControllerError("storage_provider_unavailable")
	}
	return httpapi.StorageInstanceSummary{
		ID: instance.ID, DisplayName: instance.DisplayName, ProviderID: instance.ProviderID,
		ProviderName: descriptor.Name, DesiredSetID: storageSetReference(instance.ID, set), Active: active, Health: health,
	}, nil
}

func (c *updateController) StorageConfig(ctx context.Context, id string) (httpapi.StorageConfigView, error) {
	if id == "local" {
		return httpapi.StorageConfigView{Values: map[string]json.RawMessage{}, ConfiguredSecrets: []string{}}, nil
	}
	if ctx == nil || ctx.Err() != nil || c.storageCatalog == nil || !pluginregistryIDValid(id) {
		return httpapi.StorageConfigView{}, httpapi.NewControllerError("storage_provider_not_installed")
	}
	installed, err := c.installedStorageArtifact(id)
	if errors.Is(err, storagecatalog.ErrArtifactMissing) {
		return httpapi.StorageConfigView{}, httpapi.NewControllerError("storage_provider_not_installed")
	}
	if err != nil {
		return httpapi.StorageConfigView{}, httpapi.NewControllerError("storage_provider_unavailable")
	}
	_, descriptor, err := c.storageCatalog.DescribeArtifact(installed.Digest)
	if err != nil {
		return httpapi.StorageConfigView{}, httpapi.NewControllerError("storage_provider_unavailable")
	}
	set, err := c.storageCatalog.DesiredSet(id)
	if errors.Is(err, storagecatalog.ErrSetMissing) {
		return storageConfigView(storagecatalog.SetConfig{}, descriptor.ConfigurationSchema), nil
	}
	if err != nil {
		return httpapi.StorageConfigView{}, httpapi.NewControllerError("storage_provider_unavailable")
	}
	if set.Artifact.Digest != installed.Digest {
		// A prior immutable set may still be pinned by an active or draining
		// generation, but its values and secret-presence indicators belong to
		// that old descriptor and must not be projected as current configuration.
		return storageConfigView(storagecatalog.SetConfig{}, descriptor.ConfigurationSchema), nil
	}
	return storageConfigView(set.Config, descriptor.ConfigurationSchema), nil
}

func (c *updateController) ConfigureStorage(ctx context.Context, id string, request httpapi.StorageConfigRequest) (httpapi.StorageConfigView, error) {
	if id == "local" {
		return httpapi.StorageConfigView{}, httpapi.NewControllerError("storage_provider_config_managed")
	}
	operationCtx, cancel, err := c.beginStorageOperation(ctx)
	if err != nil {
		return httpapi.StorageConfigView{}, err
	}
	defer cancel()
	defer c.releaseOperation()
	if c.storageCatalog == nil || !pluginregistryIDValid(id) {
		return httpapi.StorageConfigView{}, httpapi.NewControllerError("storage_provider_not_installed")
	}
	artifact, err := c.installedStorageArtifact(id)
	if err != nil {
		return httpapi.StorageConfigView{}, httpapi.NewControllerError("storage_provider_not_installed")
	}
	_, descriptor, err := c.storageCatalog.DescribeArtifact(artifact.Digest)
	if err != nil {
		return httpapi.StorageConfigView{}, httpapi.NewControllerError("storage_provider_unavailable")
	}
	config := storagecatalog.SetConfig{Values: cloneRawValues(request.Values), Secrets: cloneSecretValues(request.Secrets)}
	if old, oldErr := c.storageCatalog.DesiredSet(id); oldErr == nil {
		reuse := old.Artifact.Digest == artifact.Digest
		if reuse && id == "nfs" {
			authority, ok, err := c.storageCatalog.InstalledAttestation(id)
			if err != nil || !ok || authority != old.EffectiveAttestation() {
				return httpapi.StorageConfigView{}, httpapi.NewControllerError("storage_provider_unavailable")
			}
		}
		if reuse {
			// The UI never reads a secret back. Leaving an existing secret field
			// blank preserves it only when it belongs to this exact immutable
			// artifact. A stale generation's secret must not cross a provider update.
			for _, field := range descriptor.ConfigurationSchema.Fields {
				if field.Control == "secret" && config.Secrets[field.Key] == "" && old.Config.Secrets[field.Key] != "" {
					config.Secrets[field.Key] = old.Config.Secrets[field.Key]
				}
			}
		}
		if !applyStorageSecretEdits(id, descriptor.ConfigurationSchema, &config, request) ||
			(reuse && !retainedStoragePasswordAllowed(old, config, request.Secrets)) {
			return httpapi.StorageConfigView{}, httpapi.NewControllerError("storage_provider_not_configured")
		}
	} else if !errors.Is(oldErr, storagecatalog.ErrSetMissing) {
		return httpapi.StorageConfigView{}, httpapi.NewControllerError("storage_provider_unavailable")
	} else if len(request.ClearSecrets) != 0 {
		return httpapi.StorageConfigView{}, httpapi.NewControllerError("storage_provider_not_configured")
	}
	if err := operationCtx.Err(); err != nil {
		return httpapi.StorageConfigView{}, httpapi.NewControllerError("storage_operation_conflict")
	}
	set, err := c.storageCatalog.CreateInstalledSet(id, config)
	if err != nil {
		return httpapi.StorageConfigView{}, httpapi.NewControllerError("storage_provider_not_configured")
	}
	if err := c.storageCatalog.SelectDesiredSet(id, set.ID); err != nil {
		return httpapi.StorageConfigView{}, httpapi.NewControllerError("storage_provider_not_configured")
	}
	return storageConfigView(set.Config, descriptor.ConfigurationSchema), nil
}

func (c *updateController) ProbeStorage(ctx context.Context, id string) (httpapi.StorageProbeResult, error) {
	operationCtx, cancel, err := c.beginStorageOperation(ctx)
	if err != nil {
		return httpapi.StorageProbeResult{}, err
	}
	defer cancel()
	defer c.releaseOperation()
	if c.storageCatalog == nil || !pluginregistryIDValid(id) {
		return httpapi.StorageProbeResult{}, httpapi.NewControllerError("storage_provider_not_installed")
	}
	set, err := c.currentDesiredStorageSet(id)
	if err != nil {
		return httpapi.StorageProbeResult{}, err
	}
	if err := c.probeStorageProvider(operationCtx, set.ID); err != nil {
		return httpapi.StorageProbeResult{}, httpapi.NewControllerError("storage_provider_probe_failed")
	}
	return httpapi.StorageProbeResult{State: "ready"}, nil
}

func (c *updateController) ActivateStorage(ctx context.Context, id string) (httpapi.StorageProviderStatus, error) {
	operationCtx, cancel, err := c.beginStorageActivation(ctx)
	if err != nil {
		return httpapi.StorageProviderStatus{}, err
	}
	defer cancel()
	defer c.releaseOperation()
	if c.registry == nil || !pluginregistryIDValid(id) {
		return httpapi.StorageProviderStatus{}, httpapi.NewControllerError("storage_provider_not_installed")
	}
	snapshot := c.registry.Snapshot()
	active, exists := snapshot.Generations[snapshot.ActiveGenerationID]
	if !exists || active.State != generation.StateActive {
		return httpapi.StorageProviderStatus{}, httpapi.NewControllerError("storage_provider_unavailable")
	}
	if snapshot.StagedGenerationID != "" {
		return httpapi.StorageProviderStatus{}, httpapi.NewControllerError("storage_operation_conflict")
	}
	if c.storageCatalog == nil {
		return httpapi.StorageProviderStatus{}, httpapi.NewControllerError("storage_provider_not_installed")
	}
	set, err := c.currentDesiredStorageSet(id)
	if err != nil {
		return httpapi.StorageProviderStatus{}, err
	}
	if err := c.probeStorageProvider(operationCtx, set.ID); err != nil {
		return httpapi.StorageProviderStatus{}, httpapi.NewControllerError("storage_provider_probe_failed")
	}
	instanceID := storagecatalog.LegacyStorageInstanceID(id)
	if active.StorageProviderSetID == set.ID && active.StorageInstanceID == instanceID {
		return c.StorageStatus(operationCtx)
	}
	samePhysicalBackend := samePhysicalStorageIdentity(c.storageCatalog, active.StorageProviderSetID, set)
	if !samePhysicalBackend {
		if len(snapshot.Leases) > 0 {
			return httpapi.StorageProviderStatus{}, httpapi.NewControllerError("storage_backend_in_use")
		}
		activeEmpty, err := c.archiveEmpty(operationCtx, active.StorageProviderSetID)
		if err != nil {
			return httpapi.StorageProviderStatus{}, httpapi.NewControllerError("storage_provider_unavailable")
		}
		candidateEmpty, err := c.archiveEmpty(operationCtx, set.ID)
		if err != nil {
			return httpapi.StorageProviderStatus{}, httpapi.NewControllerError("storage_provider_unavailable")
		}
		if !activeEmpty || !candidateEmpty {
			return httpapi.StorageProviderStatus{}, httpapi.NewControllerError("storage_backend_switch_requires_empty_archive")
		}
	}
	if err := c.activateStorageGeneration(operationCtx, active, set.ID, instanceID); err != nil {
		return httpapi.StorageProviderStatus{}, httpapi.NewControllerError("storage_activation_failed")
	}
	return c.StorageStatus(operationCtx)
}

func (c *updateController) probeStorageProvider(ctx context.Context, setID string) error {
	return probeStorageProviderSet(ctx, filepath.Join(c.config.DataDir, "runtime", "storage-providers"), setID)
}

func (c *updateController) beginStorageOperation(ctx context.Context) (context.Context, context.CancelFunc, error) {
	return c.beginStorageOperationWithin(ctx, c.operationTimeout)
}

// Only switches start an Engine. Keep edits and probes on their shorter
// budget, and honor an earlier cancellation from the caller for both.
func (c *updateController) beginStorageActivation(ctx context.Context) (context.Context, context.CancelFunc, error) {
	return c.beginStorageOperationWithin(ctx, c.startupOperationTimeout())
}

func (c *updateController) beginStorageOperationWithin(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc, error) {
	if ctx == nil {
		return nil, nil, httpapi.NewControllerError("internal_error")
	}
	operationCtx, cancel := context.WithTimeout(ctx, timeout)
	if c.installation == nil || c.installation.Snapshot().State != installation.StateReady {
		cancel()
		return nil, nil, httpapi.NewControllerError("installation_incomplete")
	}
	if err := c.lockOperation(operationCtx, true); err != nil {
		cancel()
		return nil, nil, httpapi.NewControllerError("storage_operation_conflict")
	}
	if operationCtx.Err() != nil {
		c.releaseOperation()
		cancel()
		return nil, nil, httpapi.NewControllerError("storage_operation_conflict")
	}
	return operationCtx, cancel, nil
}

func (c *updateController) installedStorageArtifact(id string) (storagecatalog.Artifact, error) {
	items, err := c.storageCatalog.Installed()
	if err != nil {
		return storagecatalog.Artifact{}, err
	}
	for _, item := range items {
		if item.ID == id {
			return item, nil
		}
	}
	return storagecatalog.Artifact{}, storagecatalog.ErrArtifactMissing
}

// currentDesiredStorageSet requires configuration to pin the currently
// installed artifact. An older set may remain referenced by a generation,
// but it is not eligible for a new probe or activation after an update.
func (c *updateController) currentDesiredStorageSet(id string) (storagecatalog.Set, error) {
	installed, err := c.installedStorageArtifact(id)
	if errors.Is(err, storagecatalog.ErrArtifactMissing) {
		return storagecatalog.Set{}, httpapi.NewControllerError("storage_provider_not_installed")
	}
	if err != nil {
		return storagecatalog.Set{}, httpapi.NewControllerError("storage_provider_unavailable")
	}
	set, err := c.storageCatalog.DesiredSet(id)
	if errors.Is(err, storagecatalog.ErrSetMissing) {
		return storagecatalog.Set{}, httpapi.NewControllerError("storage_provider_not_configured")
	}
	if err != nil {
		return storagecatalog.Set{}, httpapi.NewControllerError("storage_provider_unavailable")
	}
	if set.Artifact.Digest != installed.Digest {
		return storagecatalog.Set{}, httpapi.NewControllerError("storage_provider_not_configured")
	}
	return set, nil
}

func storageConfigView(config storagecatalog.SetConfig, schema storageproto.Schema) httpapi.StorageConfigView {
	view := httpapi.StorageConfigView{Values: cloneRawValues(config.Values), ConfiguredSecrets: []string{}}
	for _, field := range schema.Fields {
		if field.Control == "secret" && config.Secrets[field.Key] != "" {
			view.ConfiguredSecrets = append(view.ConfiguredSecrets, field.Key)
		}
	}
	sort.Strings(view.ConfiguredSecrets)
	return view
}

func cloneRawValues(source map[string]json.RawMessage) map[string]json.RawMessage {
	clone := make(map[string]json.RawMessage, len(source))
	for key, value := range source {
		clone[key] = append(json.RawMessage(nil), value...)
	}
	return clone
}

func cloneSecretValues(source map[string]string) map[string]string {
	clone := make(map[string]string, len(source))
	for key, value := range source {
		clone[key] = value
	}
	return clone
}

// Reuse across binaries is limited to compatible, newer first-party NFS
// versions. CreateInstalledSet checks the current schema again before save.
func canCarryNFSConfig(old storagecatalog.Set, next storagecatalog.Artifact, authority plugintrust.Attestation) bool {
	return old.OfficialNFS() && authority == old.EffectiveAttestation() &&
		next.ID == old.Artifact.ID && next.ProtocolVersion == old.Artifact.ProtocolVersion &&
		newerStableVersion(next.Version, old.Artifact.Version)
}

// Only explicit deletion can drop a retained secret. Switching to AUTH_SYS
// also drops omitted Kerberos identity fields in an instance's partial edit.
func applyStorageSecretEdits(id string, schema storageproto.Schema, config *storagecatalog.SetConfig, request httpapi.StorageConfigRequest) bool {
	for _, key := range request.ClearSecrets {
		found := false
		for _, field := range schema.Fields {
			if field.Key == key && field.Control == "secret" {
				found = true
				break
			}
		}
		if !found || request.Secrets[key] != "" {
			return false
		}
		delete(config.Secrets, key)
		if id == "nfs" && key == "password" && string(request.Values["security"]) == `"sys"` {
			for _, name := range []string{"username", "kdc"} {
				if _, supplied := request.Values[name]; !supplied {
					delete(config.Values, name)
				}
			}
		}
	}
	return true
}

// A blank password may retain the existing secret for this identity only.
// In particular, editing the KDC must not cause an automatic credential use
// against a new endpoint. Changes to paths do not change the identity.
func retainedStoragePasswordAllowed(old storagecatalog.Set, next storagecatalog.SetConfig, supplied map[string]string) bool {
	if old.Artifact.ID != "nfs" || old.Config.Secrets["password"] == "" || supplied["password"] != "" || next.Secrets["password"] == "" {
		return true
	}
	for _, key := range []string{"server", "kdc", "username", "security"} {
		if !reflect.DeepEqual(old.Config.Values[key], next.Values[key]) {
			return false
		}
	}
	return true
}

func samePhysicalStorageIdentity(catalog *storagecatalog.Catalog, activeSetID string, candidate storagecatalog.Set) bool {
	if activeSetID == "" || catalog == nil {
		return false
	}
	active, err := catalog.LoadSet(activeSetID)
	if err != nil || active.Artifact.ID != candidate.Artifact.ID {
		return false
	}
	return sameStorageConfiguration(active, candidate)
}

func sameStorageConfiguration(active, candidate storagecatalog.Set) bool {
	if active.Artifact.ID != candidate.Artifact.ID || (active.Artifact.ID == "nfs" && active.EffectiveAttestation() != candidate.EffectiveAttestation()) {
		return false
	}
	return reflect.DeepEqual(active.Config.Values, candidate.Config.Values) && reflect.DeepEqual(active.Config.Secrets, candidate.Config.Secrets)
}

func (c *updateController) archiveEmpty(ctx context.Context, storageSetID string) (bool, error) {
	// Core stages bounded payloads on shared local disk before streaming them to
	// any physical backend. Backend emptiness alone therefore cannot authorize
	// a switch while staged canonical data may still be pending.
	stagingEntries, err := readDirIfPresent(filepath.Join(c.config.DataDir, "runtime", "storage-staging"))
	if err != nil {
		return false, err
	}
	if len(stagingEntries) != 0 {
		return false, nil
	}
	if storageSetID == "" {
		return false, errors.New("storage provider generation identity is unavailable")
	}
	provider, err := storageprocess.StartSet(ctx, filepath.Join(c.config.DataDir, "runtime", "storage-providers"), storageSetID)
	if err != nil {
		return false, err
	}
	defer provider.Close()
	for _, prefix := range []string{"recordings/", "recording-deletions/"} {
		page, err := provider.ObjectStore().List(ctx, prefix, "", 1)
		if err != nil {
			return false, err
		}
		if len(page.Items) > 0 {
			return false, nil
		}
	}
	return true, nil
}

func readDirIfPresent(path string) ([]os.DirEntry, error) {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return nil, errors.New("archive state is unavailable")
	}
	return os.ReadDir(path)
}

func (c *updateController) activateStorageGeneration(ctx context.Context, active generation.Generation, storageSetID, storageInstanceID string) error {
	return c.commitStorageGeneration(ctx, active, storageSetID, storageInstanceID, c.registry.Activate)
}

func (c *updateController) commitStorageGeneration(ctx context.Context, active generation.Generation, storageSetID, storageInstanceID string, commit func(string) error) error {
	if ctx == nil || !validStorageProviderSetIdentity(storageSetID) {
		return errors.New("storage generation identity is invalid")
	}
	id, err := newGenerationID()
	if err != nil {
		return err
	}
	candidate := active
	candidate.ID = id
	candidate.StorageProviderSetID = storageSetID
	candidate.StorageInstanceID = storageInstanceID
	candidate.InstalledAt = time.Now().UTC()
	candidate.State = generation.StateStaging
	candidate.EngineDormant = false
	if err := c.registry.Stage(candidate); err != nil {
		return err
	}
	if err := c.registry.MarkVerified(id); err != nil {
		_ = c.registry.Fail(id)
		return err
	}
	directory, manifest, paths, err := c.applicationFiles(active)
	if err != nil {
		c.failCandidate(ctx, id)
		return err
	}
	operationCtx, cancel := context.WithTimeout(ctx, c.startupOperationTimeout())
	defer cancel()
	attachment, err := c.startEngine(operationCtx, id, directory, manifest, paths)
	if err == nil {
		err = c.registerEngine(id, attachment)
	}
	if err == nil {
		err = c.publishControl(operationCtx, id, directory, manifest, paths, id)
	}
	if err == nil {
		err = c.registry.MarkReady(id)
	}
	if err != nil {
		c.failCandidate(operationCtx, id)
		return err
	}
	previousID := active.ID
	activationErr := c.supervisor.ActivateControlWith(operationCtx, id,
		func() error { return commit(id) },
		func() error { return c.registry.AbortActivation(id, previousID) },
	)
	current := c.registry.Snapshot()
	if current.ActiveGenerationID != id || c.supervisor.Snapshot().ActiveControlGeneration != id {
		c.failCandidate(operationCtx, id)
		return activationErrOrCandidate(activationErr)
	}
	if err := c.registry.FinalizeActivation(id); err != nil {
		// Startup reconciles the durable activation journal idempotently.
	}
	c.mu.Lock()
	if manifest.ReleaseVersion != "" {
		c.manifests[id] = manifest
		c.buildIdentities[id] = buildInfoFromManifest(manifest)
	}
	c.mu.Unlock()
	return nil
}

func activationErrOrCandidate(err error) error {
	if err != nil {
		return err
	}
	return errors.New("storage generation activation did not commit")
}

func pluginregistryIDValid(id string) bool {
	if len(id) == 0 || len(id) > 64 {
		return false
	}
	for i, character := range id {
		if !(character >= 'a' && character <= 'z') && !(character >= '0' && character <= '9') && character != '.' && character != '_' && character != '-' || i == 0 && !(character >= 'a' && character <= 'z' || character >= '0' && character <= '9') {
			return false
		}
	}
	return true
}

func compatibleLocalUpgrade(old, next storagecatalog.Set, instance string) bool {
	return instance == storagecatalog.LegacyStorageInstanceID("local") &&
		old.Artifact.ID == "local" && next.Artifact.ID == "local" &&
		old.EffectiveAttestation().Provenance == plugintrust.Bundled && next.EffectiveAttestation().Provenance == plugintrust.Bundled &&
		len(old.Config.Values["root"]) > 0 && reflect.DeepEqual(old.Config, next.Config)
}
