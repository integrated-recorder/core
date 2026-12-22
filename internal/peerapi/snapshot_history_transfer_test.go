package peerapi

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/archivecatalog"
	"github.com/integrated-recorder/core/internal/archiveindex"
	"github.com/integrated-recorder/core/internal/archivesnapshot"
	"github.com/integrated-recorder/core/internal/authority"
	"github.com/integrated-recorder/core/internal/identityprotocol"
	"github.com/integrated-recorder/core/internal/nodeidentity"
	"github.com/integrated-recorder/core/internal/peerprotocol"
	"github.com/integrated-recorder/core/internal/peertransport"
)

// The in-process transport supplies the known signaling identity. The
// actual Node signature, session transcript and WebRTC channels come from Pion.
type historySession struct {
	*peertransport.AuthenticatedDataChannel
	identityID string
}

func (s historySession) RemoteIdentityID() string { return s.identityID }

func TestAuthenticatedPeerTransfersCompleteSnapshotHistory(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	source, err := archivecatalog.Open(filepath.Join(t.TempDir(), "source"))
	if err != nil {
		t.Fatal(err)
	}
	target, err := archivecatalog.Open(filepath.Join(t.TempDir(), "target"))
	if err != nil {
		t.Fatal(err)
	}
	session, err := archiveindex.NewSessionIdentity("source-recording", "fixture", nil, "broadcast")
	if err != nil {
		t.Fatal(err)
	}
	inventory, err := archiveindex.NewInventory("source-recording", session)
	if err != nil {
		t.Fatal(err)
	}
	inventory.ArchiveID = "arc_AAAAAAAAAAAAAAAAAAAAAA"
	var previous string
	var original []archivesnapshot.Snapshot
	for i := 1; i <= 3; i++ {
		payload := []byte(fmt.Sprintf("original media %d", i))
		digest := sha256.Sum256(payload)
		_, err := archiveindex.ApplyClaim(&inventory, archiveindex.ClaimInput{
			Coordinate: archiveindex.Coordinate{SessionID: session.ID, TrackID: "main", SourceEpoch: 1, DiscontinuitySequence: 1, Sequence: uint64(i), Kind: archiveindex.ObjectMedia},
			ClaimID:    fmt.Sprintf("claim-%d", i), Source: archiveindex.ClaimLiveOrigin,
			AcquiredAt: time.Date(2026, 11, 2, 4, 0, i, 0, time.UTC), PayloadPath: fmt.Sprintf("private/segment-%d", i),
			Size: int64(len(payload)), SHA256: hex.EncodeToString(digest[:]), Verification: archiveindex.VerificationVerified, Duration: 2.5,
		})
		if err != nil {
			t.Fatal(err)
		}
		snapshot, err := archivesnapshot.Build(inventory, uint64(i), previous)
		if err != nil {
			t.Fatal(err)
		}
		if err := source.Append(ctx, snapshot); err != nil {
			t.Fatal(err)
		}
		original = append(original, snapshot)
		previous = snapshot.SnapshotID
	}
	ownerPublic, ownerPrivate, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ownerID, err := identityprotocol.IdentityID(ownerPublic)
	if err != nil {
		t.Fatal(err)
	}
	requesterPublic, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	requesterID, err := identityprotocol.IdentityID(requesterPublic)
	if err != nil {
		t.Fatal(err)
	}
	ownerNode, ownerInfo := newPeerAPINode(t)
	requesterNode, requesterInfo := newPeerAPINode(t)
	now := time.Now().UTC().Truncate(time.Second)
	ownerHead := "sha256:" + strings.Repeat("c", 64)
	requesterHead := "sha256:" + strings.Repeat("b", 64)
	states := map[string]authority.IdentityState{
		ownerID: {IdentityID: ownerID, HeadHash: ownerHead, VerifiedAt: now.Add(-time.Second), FreshUntil: now.Add(4 * time.Minute),
			CurrentKeys: map[string]ed25519.PublicKey{"identity:" + ownerID: ownerPublic, "node:" + ownerInfo.NodeID: nodePublicFromInfo(t, ownerInfo)}},
		requesterID: {IdentityID: requesterID, HeadHash: requesterHead, VerifiedAt: now.Add(-time.Second), FreshUntil: now.Add(4 * time.Minute),
			CurrentKeys: map[string]ed25519.PublicKey{"identity:" + requesterID: requesterPublic, "node:" + requesterInfo.NodeID: nodePublicFromInfo(t, requesterInfo)}},
	}
	resolve := func(id, head string, _ time.Time) (authority.IdentityState, error) {
		state, ok := states[id]
		if !ok || head != "" && head != state.HeadHash {
			return authority.IdentityState{}, peerprotocol.ErrStale
		}
		return state, nil
	}
	requesterSession, ownerSession := authenticatedPionPair(t, ctx, requesterNode, ownerNode, requesterID, requesterHead, ownerID, ownerHead, resolve)
	defer requesterSession.Close()
	defer ownerSession.Close()
	keyID, err := identityprotocol.KeyID(ownerPublic)
	if err != nil {
		t.Fatal(err)
	}
	subjectID := "os_bbbbbbbbbbbbbbbbbbbbbb"
	grant, err := authority.SignGrant(authority.Grant{
		Version: authority.ProfileVersion, SubjectID: subjectID,
		Issuer:    authority.Principal{Kind: authority.PrincipalIdentity, ID: ownerID},
		Audience:  authority.Principal{Kind: authority.PrincipalNode, ID: requesterInfo.NodeID},
		ArchiveID: inventory.ArchiveID, Actions: []string{"archive.view"},
		NotBefore: now.Add(-time.Minute).Format(time.RFC3339), ExpiresAt: now.Add(time.Minute).Format(time.RFC3339),
		DelegationDepth: "0", Nonce: base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{0x6d}, 32)),
		PolicyEpoch: "1", IssuerKeyID: keyID,
	}, ownerPrivate)
	if err != nil {
		t.Fatal(err)
	}
	authorizer := &peerAPIScopeProbe{verification: authority.VerificationContext{
		Subject:            authority.OwnerSubject{ID: subjectID, Type: authority.SubjectPerson, Controller: authority.Principal{Kind: authority.PrincipalIdentity, ID: ownerID}, ControllerPolicy: authority.ControllerRecoveryRoot, PolicyEpoch: "1", CreatedAt: now},
		SubjectPolicyEpoch: "1", Identity: states[ownerID], Now: now,
	}}
	if err := authorizer.Authorize(ctx, subjectID, inventory.ArchiveID, "", "archive.view", authority.Principal{Kind: authority.PrincipalNode, ID: requesterInfo.NodeID}, []authority.SignedGrant{grant}, now); err != nil {
		t.Fatalf("fixture grant denied: %v", err)
	}
	service := Service{Catalog: source, Authorizer: authorizer, IdentityID: ownerID, NodeID: ownerInfo.NodeID, Resolve: resolve,
		Replay: nodeidentity.PeerCommandReplayConsumer{NodeStore: ownerNode}, Signer: ownerNode, Now: func() time.Time { return time.Now().UTC() }}
	slot, err := NewSessionManagerSlot(func(context.Context) (*SessionManager, error) {
		return NewSessionManager(&managerTestTransport{dialed: historySession{ownerSession, requesterID}}, &service)
	})
	if err != nil {
		t.Fatal(err)
	}
	defer slot.Close()
	connect := func() {
		t.Helper()
		if err := slot.Start(ctx); err != nil {
			t.Fatal(err)
		}
		if len(slot.List()) != 0 {
			t.Fatal("session retained across generation boundary")
		}
		if err := slot.Connect(ctx, requesterID, requesterInfo.NodeID); err != nil {
			t.Fatal(err)
		}
		sessions := slot.List()
		if len(sessions) != 1 || sessions[0].SessionID != requesterSession.SessionID() {
			t.Fatal("unexpected session after handshake")
		}
	}
	connect()
	scope := RequestScope{
		IdentityID: requesterID, IdentityHead: requesterHead, NodeID: requesterInfo.NodeID,
		TargetIdentityID: ownerID, TargetNodeID: ownerInfo.NodeID, OwnerSubjectID: subjectID,
		ArchiveID: inventory.ArchiveID, Action: "archive.view", GrantChain: []authority.SignedGrant{grant}, Resolve: resolve, Signer: requesterNode,
	}
	client, err := NewScopedClient(requesterSession, MaxPeerResponseBytes, scope)
	if err != nil {
		t.Fatal(err)
	}
	head, err := client.HeadSnapshot(ctx)
	if err != nil || head.SnapshotID != previous {
		t.Fatalf("head=%q err=%v", head.SnapshotID, err)
	}
	// The generation releases its manager after reading the head. Only a
	// fresh signed handshake for the same two nodes may read predecessors.
	previousSession := requesterSession.SessionID()
	if err := slot.Stop(); err != nil {
		t.Fatal(err)
	}
	if slot.Available() {
		t.Fatal("stopped generation available")
	}
	if _, err := client.HeadSnapshot(ctx); err == nil || ctx.Err() != nil {
		t.Fatalf("retired connection not closed promptly: %v", err)
	}
	requesterSession, ownerSession = authenticatedPionPair(t, ctx, requesterNode, ownerNode, requesterID, requesterHead, ownerID, ownerHead, resolve)
	defer requesterSession.Close()
	defer ownerSession.Close()
	if requesterSession.SessionID() == previousSession {
		t.Fatal("handshake reused previous session")
	}
	connect()
	client, err = NewScopedClient(requesterSession, MaxPeerResponseBytes, scope)
	if err != nil {
		t.Fatal(err)
	}
	var reverse []archivesnapshot.Snapshot
	for snapshot := head; ; {
		reverse = append(reverse, snapshot)
		if snapshot.PreviousSnapshotID == "" {
			break
		}
		snapshot, err = client.GetSnapshot(ctx, snapshot.PreviousSnapshotID)
		if err != nil {
			t.Fatal(err)
		}
		if len(reverse) >= len(original) && snapshot.PreviousSnapshotID != "" {
			t.Fatal("unexpected additional predecessor")
		}
	}
	if len(reverse) != len(original) {
		t.Fatalf("history length=%d", len(reverse))
	}
	var received []archivesnapshot.Snapshot
	for i := len(reverse) - 1; i >= 0; i-- {
		snapshot := reverse[i]
		if snapshot.SnapshotID != original[len(reverse)-1-i].SnapshotID {
			t.Fatal("history identity changed")
		}
		if err := target.Append(ctx, snapshot); err != nil {
			t.Fatal(err)
		}
		received = append(received, snapshot)
	}
	if err := archivesnapshot.VerifyChain(received); err != nil {
		t.Fatal(err)
	}
	_, err = target.WalkHistory(ctx, inventory.ArchiveID, func(snapshot archivesnapshot.Snapshot) error {
		if snapshot.SnapshotID != original[snapshot.Sequence-1].SnapshotID {
			t.Fatal("persisted history differs")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
