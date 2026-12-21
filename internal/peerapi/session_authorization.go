package peerapi

import (
	"crypto/ed25519"
	"time"

	"github.com/integrated-recorder/core/internal/authority"
	"github.com/integrated-recorder/core/internal/identityprotocol"
	"github.com/integrated-recorder/core/internal/peerprotocol"
)

const maxPeerIdentityAge = 5 * time.Minute

// IdentityHeadFresh bounds the lifetime of a resolver-verified head. It
// cannot substitute for signature, delegation or witness verification.
func IdentityHeadFresh(state authority.IdentityState, identityID string, now time.Time) bool {
	if state.IdentityID != identityID || state.Frozen || state.HeadHash == "" || state.VerifiedAt.IsZero() ||
		state.FreshUntil.IsZero() || now.Before(state.VerifiedAt) || now.Sub(state.VerifiedAt) > maxPeerIdentityAge ||
		!state.FreshUntil.After(now) || state.FreshUntil.After(state.VerifiedAt.Add(maxPeerIdentityAge)) {
		return false
	}
	return true
}

// AuthorizeSession preserves automatic same-identity node links and also
// permits an explicitly delegated cross-identity transport when a current,
// unforked OwnerSubject capability grants archive access to the other Node.
// The connection itself conveys no authority: every peer command still
// revalidates its exact current capability against the durable authority log.
func AuthorizeSession(localIdentityID, localNodeID, targetIdentityID, targetNodeID string, resolve authority.AuthorityIdentityResolver, authorities *authority.Store, now time.Time) error {
	if resolve == nil || now.IsZero() || localIdentityID == "" || localNodeID == "" ||
		targetIdentityID == "" || targetNodeID == "" || targetNodeID == localNodeID {
		return peerprotocol.ErrCommandDenied
	}
	local, err := resolve(localIdentityID, "", now)
	if err != nil || !DelegatesNode(local, localIdentityID, localNodeID, now) {
		return peerprotocol.ErrCommandDenied
	}
	// Both keys must be delegated simultaneously. Separate lookups could
	// splice our previous delegation with a later grant to the peer.
	if targetIdentityID == localIdentityID {
		if !peerIdentityHasNode(local, targetNodeID) {
			return peerprotocol.ErrCommandDenied
		}
		return nil
	}
	target, err := resolve(targetIdentityID, "", now)
	if err != nil || !DelegatesNode(target, targetIdentityID, targetNodeID, now) {
		return peerprotocol.ErrCommandDenied
	}

	if authorities == nil {
		return peerprotocol.ErrCommandDenied
	}
	// The caller must either control a subject that grants the target Node
	// access, or have imported a subject controlled by that target identity
	// that grants this local Node access. This symmetric rule lets both peers
	// independently authorize the same connection without trusting Discovery
	// or TURN as an authority source.
	subjects, err := authorities.List(resolve, now)
	if err != nil {
		return peerprotocol.ErrCommandDenied
	}
	localNode := authority.Principal{Kind: authority.PrincipalNode, ID: localNodeID}
	targetNode := authority.Principal{Kind: authority.PrincipalNode, ID: targetNodeID}
	for _, subject := range subjects {
		if subject.Frozen {
			continue
		}
		var audience authority.Principal
		switch subject.Subject.Controller {
		case authority.Principal{Kind: authority.PrincipalIdentity, ID: localIdentityID}:
			audience = targetNode
		case authority.Principal{Kind: authority.PrincipalIdentity, ID: targetIdentityID}:
			audience = localNode
		default:
			continue
		}
		for _, chain := range subject.Grants {
			if len(chain) == 0 || chain[len(chain)-1].Grant.Audience != audience {
				continue
			}
			grant := chain[len(chain)-1].Grant
			for _, action := range []string{"archive.view", "archive.replicate", "archive.delete"} {
				if err := authorities.AuthorizeChain(subject.Subject.ID, chain, resolve, now, audience, grant.ArchiveID, grant.SnapshotID, action); err == nil {
					return nil
				}
			}
		}
	}
	return peerprotocol.ErrCommandDenied
}

// DelegatesNode verifies the node key against one current, unfrozen identity
// projection. A still-connected transport alone does not establish delegation.
func DelegatesNode(state authority.IdentityState, identityID, nodeID string, now time.Time) bool {
	return IdentityHeadFresh(state, identityID, now) && peerIdentityHasNode(state, nodeID)
}

func peerIdentityHasNode(state authority.IdentityState, nodeID string) bool {
	key := ed25519.PublicKey(state.CurrentKeys[authority.PrincipalNode+":"+nodeID])
	derived, err := identityprotocol.NodeID(key)
	return err == nil && derived == nodeID
}
