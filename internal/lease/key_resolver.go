package lease

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"errors"
	"time"

	"github.com/integrated-recorder/core/internal/authority"
	"github.com/integrated-recorder/core/internal/globalidentity"
	"github.com/integrated-recorder/core/internal/identityprotocol"
)

var ErrIdentityKeyUnavailable = errors.New("replica lease identity key is unavailable")

type IdentityHistory interface {
	Snapshot() (globalidentity.Snapshot, bool, error)
	ExportHistory() (globalidentity.HistoryBundle, error)
	AuthorityProjectionAt(string) (globalidentity.AuthorityProjection, error)
}

type PublicHistoryRegistry interface {
	List() ([]globalidentity.RegisteredIdentity, error)
	Get(string) (globalidentity.HistoryBundle, bool, error)
	AuthorityProjectionAt(string, string) (globalidentity.AuthorityProjection, error)
}

// HistoryKeyResolver verifies lease signatures using the identity history at
// the signature's event time. Current witness freshness and revocation remain
// separate authorization checks; historical signatures must not depend on a
// fresh witness response for an old event timestamp.
type HistoryKeyResolver struct {
	Identity IdentityHistory
	Registry PublicHistoryRegistry
}

func (r HistoryKeyResolver) VerifiedKey(ctx context.Context, principal authority.Principal, at time.Time) (ed25519.PublicKey, error) {
	if ctx == nil || ctx.Err() != nil || r.Identity == nil || at.IsZero() || at.Location() != time.UTC || principal.ID == "" {
		return nil, ErrIdentityKeyUnavailable
	}
	snapshot, initialized, err := r.Identity.Snapshot()
	if err != nil || !initialized || snapshot.IdentityID == "" {
		return nil, ErrIdentityKeyUnavailable
	}
	localBundle, err := r.Identity.ExportHistory()
	if err != nil || localBundle.IdentityID != snapshot.IdentityID || len(localBundle.Events) == 0 {
		return nil, ErrIdentityKeyUnavailable
	}

	identityIDs := []string{snapshot.IdentityID}
	if principal.Kind == authority.PrincipalIdentity {
		identityIDs = []string{principal.ID}
	} else if r.Registry != nil {
		registered, listErr := r.Registry.List()
		if listErr != nil {
			return nil, ErrIdentityKeyUnavailable
		}
		for _, item := range registered {
			if item.IdentityID != "" && item.IdentityID != snapshot.IdentityID {
				identityIDs = append(identityIDs, item.IdentityID)
			}
		}
	}

	var selected ed25519.PublicKey
	for _, identityID := range identityIDs {
		if err := ctx.Err(); err != nil {
			return nil, ErrIdentityKeyUnavailable
		}
		bundle := localBundle
		local := identityID == snapshot.IdentityID
		if !local {
			if principal.Kind == authority.PrincipalIdentity && identityID != principal.ID {
				continue
			}
			if r.Registry == nil {
				continue
			}
			var found bool
			bundle, found, err = r.Registry.Get(identityID)
			if err != nil || !found || bundle.IdentityID != identityID {
				return nil, ErrIdentityKeyUnavailable
			}
		}
		projection, projectionErr := historyProjectionAt(ctx, bundle, at, func(head string) (globalidentity.AuthorityProjection, error) {
			if local {
				return r.Identity.AuthorityProjectionAt(head)
			}
			return r.Registry.AuthorityProjectionAt(identityID, head)
		})
		if projectionErr != nil {
			continue
		}
		var candidate ed25519.PublicKey
		switch principal.Kind {
		case authority.PrincipalIdentity:
			if identityID == principal.ID && projection.IdentityID == principal.ID && len(projection.RootPublicKey) == ed25519.PublicKeySize {
				candidate = projection.RootPublicKey
			}
		case authority.PrincipalNode:
			for _, node := range projection.ActiveNodes {
				if node.NodeID == principal.ID && len(node.PublicKey) == ed25519.PublicKeySize {
					derived, deriveErr := identityprotocol.NodeID(node.PublicKey)
					if deriveErr == nil && derived == principal.ID {
						candidate = node.PublicKey
					}
					break
				}
			}
		}
		if len(candidate) == 0 {
			continue
		}
		if len(selected) > 0 && !selected.Equal(candidate) {
			return nil, ErrIdentityKeyUnavailable
		}
		selected = append(ed25519.PublicKey(nil), candidate...)
	}
	if len(selected) != ed25519.PublicKeySize {
		return nil, ErrIdentityKeyUnavailable
	}
	return selected, nil
}

func historyProjectionAt(ctx context.Context, bundle globalidentity.HistoryBundle, at time.Time, projectionAt func(string) (globalidentity.AuthorityProjection, error)) (globalidentity.AuthorityProjection, error) {
	if ctx == nil || at.IsZero() || at.Location() != time.UTC || bundle.IdentityID == "" || len(bundle.Events) == 0 || projectionAt == nil {
		return globalidentity.AuthorityProjection{}, ErrIdentityKeyUnavailable
	}
	var selectedHash string
	var previous time.Time
	for _, item := range bundle.Events {
		if err := ctx.Err(); err != nil {
			return globalidentity.AuthorityProjection{}, ErrIdentityKeyUnavailable
		}
		canonical, decodeErr := base64.RawURLEncoding.DecodeString(item.CanonicalEvent)
		signature, signatureErr := base64.RawURLEncoding.DecodeString(item.Signature)
		event, verifyErr := identityprotocol.VerifyEvent(canonical, signature)
		if decodeErr != nil || signatureErr != nil || base64.RawURLEncoding.EncodeToString(canonical) != item.CanonicalEvent ||
			base64.RawURLEncoding.EncodeToString(signature) != item.Signature || verifyErr != nil || event.IdentityID != bundle.IdentityID ||
			(!previous.IsZero() && event.IssuedAt.Before(previous)) {
			return globalidentity.AuthorityProjection{}, ErrIdentityKeyUnavailable
		}
		if event.IssuedAt.Equal(at) {
			// Ordering cannot prove which key was authoritative when an identity
			// event and lease signature share the same second.
			return globalidentity.AuthorityProjection{}, ErrIdentityKeyUnavailable
		}
		if event.IssuedAt.Before(at) {
			selectedHash = event.EventHash
		}
		previous = event.IssuedAt
	}
	if selectedHash == "" {
		return globalidentity.AuthorityProjection{}, ErrIdentityKeyUnavailable
	}
	projection, err := projectionAt(selectedHash)
	if err != nil || projection.IdentityID != bundle.IdentityID {
		return globalidentity.AuthorityProjection{}, ErrIdentityKeyUnavailable
	}
	return projection, nil
}
