package peerapi

import (
	"context"
	"time"

	"github.com/integrated-recorder/core/internal/lease"
)

type TombstoneDeliveryStore interface {
	Snapshot(context.Context) ([]lease.Lease, []lease.TombstoneRecord, error)
	ReportDeletion(context.Context, lease.SignedDeletionReport) (lease.Lease, error)
	MarkTombstoneDelivered(context.Context, string, string, string, time.Time) error
}

// NeedsDeletionReport distinguishes delivery of the decision from the
// authenticated provider observation. Neither proves physical erasure.
func NeedsDeletionReport(item lease.Lease) bool {
	return item.Status != lease.StatusDeleted && !item.EndedBeforeAcceptance()
}

// RecordTombstoneReceipt is shared by immediate UI delivery and recovery.
// Persist verified reports first. Partial progress is safe to replay after
// a crash, but incomplete responses must never suppress a later retry.
func RecordTombstoneReceipt(ctx context.Context, store TombstoneDeliveryStore, record lease.TombstoneRecord, target string, receipt TombstoneReceipt, at time.Time) error {
	decision := record.Signed.Tombstone
	if record.Frozen || record.Hash == "" || target == "" || receipt.Version != "ir.archive-tombstone-receipt/1" ||
		receipt.ArchiveID != decision.ArchiveID || receipt.OwnerSubjectID != decision.OwnerSubjectID || receipt.DeletionEpoch != decision.DeletionEpoch ||
		receipt.TombstoneHash != record.Hash || receipt.Erasure == nil || receipt.Erasure.ArchiveID != decision.ArchiveID || receipt.Erasure.TombstoneHash != record.Hash {
		return ErrResponseInvalid
	}
	for _, report := range receipt.DeletionReports {
		if report.Report.ProviderNodeID != target || report.Report.TombstoneHash != record.Hash || report.Report.Status != string(lease.StatusDeleted) {
			return ErrResponseInvalid
		}
		// A provider may have persisted acceptance but lost its reply. Its
		// verified receipt can acknowledge delivery without changing the
		// local offer. All other leases still require independent evidence.
		if _, err := store.ReportDeletion(ctx, report); err != nil && err != lease.ErrUnmatchedAcceptance {
			return err
		}
	}
	items, _, err := store.Snapshot(ctx)
	if err != nil {
		return err
	}
	for _, item := range items {
		if item.Offer.Offer.ArchiveID == decision.ArchiveID && item.Offer.Offer.ProviderNodeID == target && NeedsDeletionReport(item) {
			return ErrResponseInvalid
		}
	}
	return store.MarkTombstoneDelivered(ctx, decision.ArchiveID, target, record.Hash, at)
}
