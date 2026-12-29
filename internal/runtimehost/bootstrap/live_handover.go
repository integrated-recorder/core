package bootstrap

import (
	"github.com/integrated-recorder/core/internal/adapterproto"
	"github.com/integrated-recorder/core/internal/plugintrust"
	"github.com/integrated-recorder/core/internal/runtimehost/adaptercatalog"
)

// A nil plan means the immutable set itself is identical. For a different
// set we authorize each Recording's actual adapter separately. A missing
// entry may not receive private continuation context. The bool selects the
// stronger target probe required when the adapter bytes have changed.
func (c *updateController) liveAdapterPlan(fromID, toID string) (map[string]bool, bool) {
	if fromID == "" || toID == "" {
		return nil, false
	}
	if fromID == toID {
		return nil, true
	}
	if c.adapterCatalog == nil {
		return nil, false
	}
	from, err := c.adapterCatalog.Load(fromID)
	if err != nil || from.ID != fromID {
		return nil, false
	}
	to, err := c.adapterCatalog.Load(toID)
	if err != nil || to.ID != toID {
		return nil, false
	}
	next := make(map[string]adaptercatalog.Entry, len(to.Entries))
	for _, e := range to.Entries {
		next[e.AdapterID] = e
	}
	plan := make(map[string]bool)
	for _, e := range from.Entries {
		t, ok := next[e.AdapterID]
		if !ok || e.ProtocolVersion != adapterproto.Version || t.ProtocolVersion != e.ProtocolVersion ||
			e.EffectiveAttestation() != t.EffectiveAttestation() {
			continue
		}
		if e.ArtifactSHA256 == t.ArtifactSHA256 {
			if e.Version == t.Version && e.DescriptorFingerprint == t.DescriptorFingerprint && e.ArtifactSize == t.ArtifactSize {
				plan[e.AdapterID] = false
			}
			continue
		}
		trust := e.EffectiveAttestation()
		if newerStableVersion(t.Version, e.Version) && (trust == plugintrust.NewOfficialRegistry(plugintrust.FirstParty) ||
			(e.AdapterID == "hls" && trust == plugintrust.NewBundled())) {
			plan[e.AdapterID] = true
		}
	}
	return plan, len(plan) != 0
}
