package peerapi

import (
	"context"
	"time"

	"github.com/integrated-recorder/core/internal/archivesnapshot"
	"github.com/integrated-recorder/core/internal/authority"
	"github.com/integrated-recorder/core/internal/peerprotocol"
	"github.com/integrated-recorder/core/internal/replication"
)

// TransferredArchiveBinding requires verified replay of the handoff and an independent current supplier grant.
func TransferredArchiveBinding(state authority.AuthoritySnapshot, controller authority.IdentityState, peerIdentity, nodeID, archiveID string, now time.Time) (*authority.ArchiveRekeyEvidence, time.Time) {
	evidence, ok := state.CompletedRekeys[archiveID]
	if !ok || peerIdentity == controller.IdentityID || state.Subject.Controller.Kind != authority.PrincipalIdentity || evidence.ArchiveID != archiveID || state.Frozen || len(state.RekeyRequiredArchives) != 0 ||
		state.PreviousController != (authority.Principal{Kind: authority.PrincipalIdentity, ID: peerIdentity}) ||
		!IdentityHeadFresh(controller, state.Subject.Controller.ID, now) {
		return nil, time.Time{}
	}
	check := authority.VerificationContext{
		Subject: state.Subject, SubjectPolicyEpoch: state.Subject.PolicyEpoch,
		RevokedGrantHashes: state.RevokedHashes, Identity: controller, Now: now,
	}
	supplier := authority.Principal{Kind: authority.PrincipalNode, ID: nodeID}
	// Overlapping grants are alternatives. Only a currently verified chain
	// can extend the deadline. Delegation cannot outlive its parent.
	var until time.Time
	for _, chain := range state.Grants {
		if len(chain) != 0 && chain[len(chain)-1].Grant.Audience == supplier &&
			authority.VerifyGrantChain(check, chain, supplier, archiveID, "", "archive.replicate") == nil {
			end, err := time.Parse(time.RFC3339, chain[len(chain)-1].Grant.ExpiresAt)
			if err == nil && end.After(until) {
				until = end
			}
		}
	}
	if !until.After(now) {
		return nil, time.Time{}
	}
	if controller.FreshUntil.Before(until) {
		until = controller.FreshUntil
	}
	return &evidence, until
}

func (s *Service) sessionKeyEpochConstraint(ctx context.Context, command peerprotocol.Command, now time.Time) (string, error) {
	if s == nil || s.Resolve == nil || len(command.GrantChain) == 0 || now.IsZero() {
		return "", peerprotocol.ErrCommandDenied
	}
	issuer := command.GrantChain[0].Grant.Issuer
	if issuer.Kind != authority.PrincipalIdentity || issuer.ID == "" {
		return "", peerprotocol.ErrCommandDenied
	}
	state, err := s.Resolve(issuer.ID, "", now)
	if err != nil || state.IdentityID != issuer.ID || state.Frozen || state.VerifiedAt.IsZero() ||
		state.FreshUntil.IsZero() || now.Before(state.VerifiedAt) || !state.FreshUntil.After(now) {
		return "", peerprotocol.ErrCommandDenied
	}
	if issuer.ID == s.IdentityID {
		return "", nil
	}
	// A former controller may serve only the new controller, only for
	// snapshots and the key epoch covered by the signed transfer receipt.
	subjects, ok := s.Authorizer.(interface {
		CurrentOwnerSubject(string, time.Time) (authority.AuthoritySnapshot, error)
	})
	if !ok || issuer.ID != command.SourceIdentityID {
		return "", peerprotocol.ErrCommandDenied
	}
	subject, err := subjects.CurrentOwnerSubject(command.OwnerSubjectID, now)
	if err != nil || subject.Subject.ID != command.OwnerSubjectID || subject.Subject.Controller != issuer {
		return "", peerprotocol.ErrCommandDenied
	}
	// Read both grants from the same replay projection: a supplier grant
	// issued after the viewer was revoked cannot combine with an older view check.
	hash, err := authority.GrantHash(command.GrantChain[len(command.GrantChain)-1].Grant)
	viewer := authority.Principal{Kind: authority.PrincipalNode, ID: command.SourceNodeID}
	check := authority.VerificationContext{Subject: subject.Subject, SubjectPolicyEpoch: subject.Subject.PolicyEpoch, Identity: state, Now: now, RevokedGrantHashes: subject.RevokedHashes}
	if err != nil || authority.VerifyGrantChain(check, subject.Grants[hash], viewer, command.ArchiveID, command.SnapshotID, "archive.view") != nil {
		return "", peerprotocol.ErrCommandDenied
	}
	binding, _ := TransferredArchiveBinding(subject, state, s.IdentityID, s.NodeID, command.ArchiveID, now)
	if binding == nil || binding.NewKeyEpoch == "" || !replication.MatchesTransferredSnapshot(ctx, *binding, command.SnapshotID, func(id string) (archivesnapshot.Snapshot, error) { return s.snapshot(ctx, command.ArchiveID, id) }, func(item archivesnapshot.Snapshot, epoch uint64) (replication.ReplicaManifest, error) {
		if s.Ciphertexts == nil {
			return replication.ReplicaManifest{}, ErrInvalidRequest
		}
		bundle, err := s.Ciphertexts.LoadBundle(item, epoch)
		if err != nil {
			return replication.ReplicaManifest{}, err
		}
		return replication.PublicReplicaManifest(item, bundle)
	}) {
		return "", peerprotocol.ErrCommandDenied
	}
	return binding.NewKeyEpoch, nil
}
