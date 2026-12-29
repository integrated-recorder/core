package bootstrap

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"sort"

	"github.com/integrated-recorder/core/internal/runtimehost/adaptercatalog"
)

// The Registry's desired state survives a generation rollback. Remember the
// individual reverted binaries, not just the set: an unrelated update creates
// another set, and the reverted set itself may later be garbage-collected.
// An empty digest represents a reverted removal.
type heldSource struct {
	Digest  string `json:"digest"`
	Version string `json:"version"`
}

func entriesByID(set adaptercatalog.Snapshot) map[string]adaptercatalog.Entry {
	out := make(map[string]adaptercatalog.Entry, len(set.Entries))
	for _, entry := range set.Entries {
		out[entry.AdapterID] = entry
	}
	return out
}

func (i *automaticIntent) holdSources(before, after adaptercatalog.Snapshot) {
	if i.HeldSources == nil {
		i.HeldSources = make(map[string]heldSource)
	}
	restored := entriesByID(after)
	for _, e := range before.Entries {
		if restored[e.AdapterID].ArtifactSHA256 != e.ArtifactSHA256 {
			i.HeldSources[e.AdapterID] = heldSource{Digest: e.ArtifactSHA256, Version: e.Version}
		}
		delete(restored, e.AdapterID)
	}
	for id := range restored {
		i.HeldSources[id] = heldSource{}
	}
}

// Keep rolled-back pins across scans, restarts, and updates to other adapters.
// An explicit operation on that exact plugin, or a different artifact, can
// supersede its hold. Only re-import immutable, verified catalog entries.
func (i automaticIntent) applySourceHolds(ctx context.Context, catalog hostAdapterCatalog, activeID string, selected adaptercatalog.Snapshot, explicitID string) (adaptercatalog.Snapshot, error) {
	if activeID == "" || selected.ID == activeID || len(i.HeldSources) == 0 {
		return selected, nil
	}
	active, err := catalog.Load(activeID)
	if err != nil {
		return adaptercatalog.Snapshot{}, err
	}
	want, current := entriesByID(selected), entriesByID(active)
	paths := make(map[string]string)
	for id, held := range i.HeldSources {
		if id == explicitID || want[id].ArtifactSHA256 != held.Digest || current[id].ArtifactSHA256 == held.Digest {
			continue
		}
		if entry, exists := current[id]; exists {
			want[id] = entry
		} else {
			delete(want, id)
		}
		paths[id] = active.Directory
	}
	if len(paths) == 0 {
		return selected, nil
	}
	if reflect.DeepEqual(want, current) {
		return active, nil
	}
	classified, ok := catalog.(classifiedAdapterCatalog)
	if !ok {
		return adaptercatalog.Snapshot{}, errors.New("cannot apply rollback holds to unclassified sources")
	}
	sources := make([]adaptercatalog.Source, 0, len(want))
	for id, entry := range want {
		dir := selected.Directory
		if _, held := paths[id]; held {
			dir = active.Directory
		}
		sources = append(sources, adaptercatalog.Source{
			Path: filepath.Join(dir, entry.BinaryName), Attestation: entry.EffectiveAttestation(), AllowedIDs: []string{id},
		})
	}
	sort.Slice(sources, func(a, b int) bool { return sources[a].Path < sources[b].Path })
	result, err := classified.ReconcileClassified(ctx, activeID, sources)
	if err != nil || result.RejectedCount > 0 || !reflect.DeepEqual(entriesByID(result), want) {
		return adaptercatalog.Snapshot{}, errors.New("rollback pin validation failed")
	}
	result.RejectedCount, result.RejectedCodes = selected.RejectedCount, selected.RejectedCodes
	return result, nil
}
