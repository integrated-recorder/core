package lease

import (
	"errors"
	"math"
	"sort"
	"strconv"
	"time"

	"github.com/integrated-recorder/core/internal/authority"
)

// PlanReplicaOffers selects distinct destinations from already authorized
// candidates. It neither authorizes storage nor reserves capacity. The caller
// must recheck placement inside IssuePlannedOffer before publishing.
func PlanReplicaOffers(policy authority.ReplicationPolicy, ownerSubjectID, archiveID, snapshotID, sourceNodeID string, epoch uint64,
	leases []Lease, tombstones []TombstoneRecord, providers []string, now time.Time, limit int, newOfferBytes uint64) ([]string, error) {
	if !authority.ValidReplicationPolicy(policy) || ownerSubjectID == "" || archiveID == "" || snapshotID == "" || sourceNodeID == "" ||
		epoch == 0 || now.IsZero() || limit <= 0 || newOfferBytes == 0 || ArchiveTombstoned(archiveID, tombstones) {
		return nil, nil
	}
	minimum, _ := strconv.ParseUint(policy.MinimumReplicas, 10, 64)
	capacityLimit, _ := strconv.ParseUint(policy.CapacityLimitBytes, 10, 64)
	graceSeconds, _ := strconv.ParseUint(policy.GracePeriodSeconds, 10, 64)
	if minimum == 0 {
		return nil, nil
	}
	if graceSeconds > uint64((1<<63-1)/int64(time.Second)) {
		return nil, errors.New("replica policy grace period is invalid")
	}
	grace := time.Duration(graceSeconds) * time.Second
	activeProviders := make(map[string]struct{})
	pendingProviders := make(map[string]struct{})
	occupiedProviders := make(map[string]struct{})
	damagedProviders := make(map[string]struct{})
	lastTerminal := make(map[string]time.Time)
	var capacityUsed uint64
	var latestTerminal time.Time
	hasTerminal := false
	for _, item := range leases {
		offer := item.Offer.Offer
		if offer.OwnerSubjectID != ownerSubjectID {
			continue
		}
		if replicaLeaseReservesCapacity(item) {
			reserved, err := strconv.ParseUint(offer.ReservedBytes, 10, 64)
			if err != nil || reserved > math.MaxUint64-capacityUsed {
				return nil, errors.New("replica lease capacity is invalid")
			}
			capacityUsed += reserved
		}
		if offer.ArchiveID != archiveID {
			continue
		}
		// Replication targets and relocation grace are evaluated for the exact
		// immutable snapshot and key epoch being planned. A terminal lease for an older (or
		// otherwise different) snapshot must not delay a newly sealed snapshot;
		// capacity accounting above intentionally remains OwnerSubject-wide.
		if offer.SnapshotID != snapshotID || offer.KeyEpoch != strconv.FormatUint(epoch, 10) {
			continue
		}
		if terminal(item.Status) {
			if item.Status == StatusFailed && item.FailureCode == "ciphertext_readback_mismatch" {
				// Do not immediately place another copy on a provider whose exact
				// ciphertext failed a complete source-side digest readback. A later
				// explicit owner/provider action can restore trust; until then choose
				// another authorized provider or leave the target unmet.
				damagedProviders[offer.ProviderNodeID] = struct{}{}
			}
			terminalAt := replicaLeaseTerminalTime(item)
			if terminalAt.After(lastTerminal[offer.ProviderNodeID]) {
				lastTerminal[offer.ProviderNodeID] = terminalAt
			}
			if terminalAt.After(latestTerminal) {
				latestTerminal = terminalAt
				hasTerminal = true
			}
			continue
		}
		provider := offer.ProviderNodeID
		if item.Status == StatusTerminating {
			occupiedProviders[provider] = struct{}{}
			continue
		}
		// A signed renewal request reserves capacity while awaiting the
		// provider's receipt. Only the last committed deadline proves coverage.
		// Also honor relocation policy before the expiry worker catches up.
		if !replicaLeaseReservesCapacity(item) {
			continue
		}
		occupiedProviders[provider] = struct{}{}
		deadline := item.CommittedExpiry()
		if deadline.IsZero() {
			return nil, errors.New("replica lease deadline is invalid")
		}
		if !deadline.After(now) {
			if deadline.After(latestTerminal) {
				latestTerminal = deadline
			}
			hasTerminal = true
			continue
		}
		switch item.Status {
		case StatusActive, StatusRenewing:
			activeProviders[provider] = struct{}{}
		case StatusOffered, StatusAccepted, StatusTransferring, StatusVerifying:
			pendingProviders[provider] = struct{}{}
		}
	}
	coveredOrPending := make(map[string]struct{}, len(activeProviders)+len(pendingProviders))
	for provider := range activeProviders {
		coveredOrPending[provider] = struct{}{}
	}
	for provider := range pendingProviders {
		coveredOrPending[provider] = struct{}{}
	}
	for provider := range damagedProviders {
		occupiedProviders[provider] = struct{}{}
	}
	if uint64(len(coveredOrPending)) >= minimum {
		return nil, nil
	}
	if hasTerminal {
		if !policy.RelocateAfterGrace {
			return nil, nil
		}
		if now.Before(latestTerminal.Add(grace)) {
			return nil, nil
		}
	}
	if capacityLimit > 0 {
		if capacityUsed >= capacityLimit {
			return nil, nil
		}
		remainingCopies := (capacityLimit - capacityUsed) / newOfferBytes
		if remainingCopies == 0 {
			return nil, nil
		}
		if uint64(limit) > remainingCopies {
			limit = int(remainingCopies)
		}
	}

	needed := int(minimum - uint64(len(coveredOrPending)))
	if needed > limit {
		needed = limit
	}
	// Connected peers arrive in stable Node ID order. Always taking the
	// first one after an unanswered offer expires can starve every other
	// destination indefinitely. Prefer untried peers, then the least recently
	// ended placement. Keep the original order for ties and for other plans.
	if len(lastTerminal) > 0 {
		providers = append([]string(nil), providers...)
		sort.SliceStable(providers, func(i, j int) bool {
			return lastTerminal[providers[i]].Before(lastTerminal[providers[j]])
		})
	}
	result := make([]string, 0, needed)
	for _, provider := range providers {
		if provider == "" || provider == sourceNodeID {
			continue
		}
		if _, exists := occupiedProviders[provider]; exists {
			continue
		}
		occupiedProviders[provider] = struct{}{}
		result = append(result, provider)
		if len(result) == needed {
			break
		}
	}
	return result, nil
}

func replicaLeaseReservesCapacity(item Lease) bool {
	switch item.Status {
	case StatusOffered, StatusAccepted, StatusTransferring, StatusVerifying,
		StatusActive, StatusRenewing, StatusTerminating, StatusUnconfirmed:
		return true
	default:
		return false
	}
}

func replicaLeaseTerminalTime(item Lease) time.Time {
	if item.Status == StatusFailed && item.FailureCode == "ciphertext_readback_mismatch" {
		if failedAt := parseTime(item.FailureAt); !failedAt.IsZero() {
			return failedAt
		}
	}
	latest := item.ReservationExpiry()
	if item.DeletionReport != nil {
		if reported := parseTime(item.DeletionReport.Report.ReportedAt); reported.After(latest) {
			latest = reported
		}
	}
	if requested := parseTime(item.TerminationRequestedAt); requested.After(latest) {
		latest = requested
	}
	return latest
}

// ArchiveTombstoned also handles unsorted planning snapshots.
func ArchiveTombstoned(archiveID string, tombstones []TombstoneRecord) bool {
	for _, record := range tombstones {
		if record.Signed.Tombstone.ArchiveID == archiveID {
			return true
		}
	}
	return false
}

// CommittedExpiry counts only confirmed renewals toward replica coverage.
// Invalid timestamps yield zero and never revive an older deadline.
func (l Lease) CommittedExpiry() time.Time { return leaseCommittedExpiry(l) }

// ReservationExpiry includes pending extensions for quota and renewal planning.
// It must not be used as proof of continued access.
func (l Lease) ReservationExpiry() time.Time { return leaseExpiry(l) }
