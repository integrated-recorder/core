package bootstrap

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/integrated-recorder/core/internal/adapterproto"
	"github.com/integrated-recorder/core/internal/runtimehost/generation"
	"github.com/integrated-recorder/core/internal/runtimehost/httpapi"
	"github.com/integrated-recorder/core/internal/runtimehost/installation"
	"github.com/integrated-recorder/core/internal/runtimehost/pluginregistry"
)

// This private intent is deliberately separate from generations.json, which
// must remain readable by earlier Hosts. It grants no signature or activation
// authority. Only the exact randomly allocated candidate may be resumed.
type automaticIntent struct {
	PendingID      string                `json:"pending_generation,omitempty"`
	HeldVersion    string                `json:"held_version,omitempty"`
	HeldAdapterSet string                `json:"held_adapter_set,omitempty"`
	HeldSources    map[string]heldSource `json:"held_sources,omitempty"`
	HeldStorageSet string                `json:"held_storage_set,omitempty"`
}

func autoIntentPath(root string) string {
	return filepath.Join(root, "runtime", "state", "automatic-update.json")
}

func readAutomaticIntent(root string) (automaticIntent, error) {
	path := autoIntentPath(root)
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return automaticIntent{}, nil
	}
	var intent automaticIntent
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 || info.Size() > 128<<10 {
		return intent, errors.New("automatic update intent unavailable")
	}
	raw, err := os.ReadFile(path)
	if err != nil || json.Unmarshal(raw, &intent) != nil || len(raw) < 2 || raw[0] != '{' ||
		(intent.PendingID != "" && !generationPattern.MatchString(intent.PendingID)) ||
		(intent.HeldVersion != "" && !numericRelease.MatchString(intent.HeldVersion)) ||
		(intent.HeldAdapterSet != "" && !validAdapterSetIdentity(intent.HeldAdapterSet)) ||
		(intent.HeldStorageSet != "" && !validStorageProviderSetIdentity(intent.HeldStorageSet)) {
		return automaticIntent{}, errors.New("automatic update intent invalid")
	}
	for id, hold := range intent.HeldSources {
		if !adapterproto.IsValidIdentifier(id) || (hold.Digest != "" && !validAdapterSetIdentity(hold.Digest)) || len(hold.Version) > 256 {
			return automaticIntent{}, errors.New("invalid source rollback hold")
		}
	}
	return intent, nil
}

func (c *updateController) writeAutomaticIntent(intent automaticIntent) error {
	data, err := json.Marshal(intent)
	if err != nil {
		return err
	}
	if len(data) > 128<<10 {
		return errors.New("automatic update intent exceeded its bound")
	}
	return writeAtomicPrivate(autoIntentPath(c.config.DataDir), data)
}

func (c *updateController) rememberAutomaticCandidate(id string) error {
	intent, err := readAutomaticIntent(c.config.DataDir)
	if err != nil {
		return err
	}
	intent.PendingID = id
	return c.writeAutomaticIntent(intent)
}

// A manual rollback can leave the Registry's desired version ahead of the
// active generation. Do not immediately undo it on the next background pass.
func (c *updateController) automaticPluginHeld(candidate httpapi.PluginStatusItem) bool {
	intent, err := readAutomaticIntent(c.config.DataDir)
	if err != nil {
		return true
	}
	if candidate.Type == pluginregistry.TypeSource {
		hold, ok := intent.HeldSources[candidate.ID]
		return ok && hold.Version != "" && candidate.AvailableVersion == hold.Version
	}
	return false
}

// Journal an operator's rollback before changing the active pointer. A
// failed switch may leave a conservative hold; a crash cannot turn rollback
// into an immediate reinstallation. Manual verified activation stays possible.
func (c *updateController) holdRolledBackRelease(from, to generation.Generation) error {
	intent, err := readAutomaticIntent(c.config.DataDir)
	if err != nil {
		return err
	}
	changed := false
	if newerStableVersion(from.Version, to.Version) && (intent.HeldVersion == "" || newerStableVersion(from.Version, intent.HeldVersion)) {
		intent.HeldVersion = from.Version
		changed = true
	}
	if from.AdapterSetID != to.AdapterSetID {
		intent.HeldAdapterSet = from.AdapterSetID
		changed = true
		if c.adapterCatalog != nil && from.AdapterSetID != "" && to.AdapterSetID != "" {
			before, err := c.adapterCatalog.Load(from.AdapterSetID)
			if err != nil {
				return err
			}
			after, err := c.adapterCatalog.Load(to.AdapterSetID)
			if err != nil {
				return err
			}
			intent.holdSources(before, after)
		}
	}
	if from.StorageProviderSetID != to.StorageProviderSetID {
		intent.HeldStorageSet = from.StorageProviderSetID
		changed = true
	}
	if !changed {
		return nil
	}
	return c.writeAutomaticIntent(intent)
}

func (c *updateController) startApplicationUpdates(ctx context.Context) <-chan struct{} {
	if !c.applicationAutoUpdateStatus.Enabled {
		done := make(chan struct{})
		close(done)
		return done
	}
	// Share the existing setup, jitter, busy retry and shutdown lifecycle.
	return startPeriodicPluginAutoUpdateWorker(ctx, c.installation, nil, c.config.ApplicationAutoUpdateInterval, nil, c.reconcileApplicationAutomatically)
}

func (c *updateController) setAutomaticState(state, failure string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	status := &c.applicationAutoUpdateStatus
	applied := status.State == "updating" && state == "idle"
	status.State, status.LastFailureCode = state, failure
	now := time.Now().UTC()
	if state == "checking" {
		status.LastCheckedAt = &now
	}
	if applied {
		status.LastSuccessAt = &now
	}
}

func (c *updateController) autoFailure(err error) bool {
	code := "internal_error"
	var safe *httpapi.ControllerError
	if errors.As(err, &safe) {
		code = safe.Code
	}
	c.setAutomaticState("failed", code)
	slog.Warn("application_auto_update_failed", "failure_code", code)
	return false
}

func (c *updateController) reconcileApplicationAutomatically(ctx context.Context) bool {
	if !c.applicationAutoUpdateStatus.Enabled || ctx == nil || ctx.Err() != nil {
		return false
	}
	if c.installation == nil || c.installation.Snapshot().State != installation.StateReady || c.lockOperation(ctx, false) != nil {
		c.setAutomaticState("deferred", "")
		return true
	}
	defer c.releaseOperation()
	snapshot := c.registry.Snapshot()
	active, ok := snapshot.Generations[snapshot.ActiveGenerationID]
	if !ok || active.State != generation.StateActive || snapshot.ActivationPending() {
		c.setAutomaticState("deferred", "")
		return true
	}
	intent, err := readAutomaticIntent(c.config.DataDir)
	if err != nil {
		return c.autoFailure(err)
	}
	pending := snapshot.StagedGenerationID
	if pending != "" && pending != intent.PendingID {
		// An operator or another lifecycle owns the single staging slot.
		c.setAutomaticState("deferred", "")
		return true
	}
	c.setAutomaticState("checking", "")
	manifest, src, err := c.fetchCandidate(ctx)
	if err != nil {
		return c.autoFailure(err)
	}
	if manifest.Channel != "stable" || !numericRelease.MatchString(manifest.ReleaseVersion) || strings.HasPrefix(manifest.KeyID, "dev-") {
		return c.autoFailure(httpapi.NewControllerError("verification_failed"))
	}
	if pending != "" {
		g := snapshot.Generations[pending]
		// An interrupted staging attempt or superseded candidate must never
		// displace manual work, nor launch after its signed feed has moved.
		if g.State != generation.StateVerified || g.Commit != manifest.Commit || g.Version != manifest.ReleaseVersion ||
			!c.applicationPinsMatch(active, g, manifest) {
			if _, running := c.engineAttachment(pending); running || c.registry.Fail(pending) != nil {
				return c.autoFailure(httpapi.NewControllerError("stage_failed"))
			}
			pending = ""
		}
	}
	if !newerStableVersion(manifest.ReleaseVersion, active.Version) {
		c.setAutomaticState("idle", "")
		return false
	}
	if intent.HeldVersion != "" && !newerStableVersion(manifest.ReleaseVersion, intent.HeldVersion) {
		c.setAutomaticState("held", "")
		return false
	}
	c.setAutomaticState("updating", "")
	if pending == "" {
		if _, err := c.stageLocked(ctx, &manifest, src); err != nil {
			return c.autoFailure(err)
		}
	}
	if _, err := c.activateLocked(ctx); err != nil {
		return c.autoFailure(err)
	}
	c.setAutomaticState("idle", "")
	slog.Info("application_auto_update_activated", "from_version", active.Version, "to_version", manifest.ReleaseVersion)
	return false
}
