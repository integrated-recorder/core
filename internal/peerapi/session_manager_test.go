package peerapi

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/archivesnapshot"
	"github.com/integrated-recorder/core/internal/authority"
	"github.com/integrated-recorder/core/internal/peerprotocol"
	"github.com/integrated-recorder/core/internal/peertransport"
)

type managerTestSession struct {
	nodeID      string
	identityID  string
	sessionID   string
	closed      chan struct{}
	requestGate chan struct{}
	one         sync.Once
}

type managerLifecycleEvent struct {
	err      error
	observed chan struct{}
}

type managerLifecycleSession struct {
	*managerTestSession
	events        chan managerLifecycleEvent
	monitorExited chan struct{}
}

type managerInitiatorSession struct {
	*managerTestSession
	initiator string
}

func (s *managerInitiatorSession) InitiatorNodeID() string { return s.initiator }

func newManagerLifecycleSession(nodeID, identityID, sessionID string) *managerLifecycleSession {
	return &managerLifecycleSession{
		managerTestSession: newManagerTestSession(nodeID, identityID, sessionID),
		events:             make(chan managerLifecycleEvent), monitorExited: make(chan struct{}),
	}
}

func (s *managerLifecycleSession) MonitorConnection(ctx context.Context, _ time.Duration) error {
	defer close(s.monitorExited)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case event := <-s.events:
			if event.observed != nil {
				close(event.observed)
			}
			if event.err != nil {
				return event.err
			}
		}
	}
}

func newManagerTestSession(nodeID, identityID, sessionID string) *managerTestSession {
	return &managerTestSession{nodeID: nodeID, identityID: identityID, sessionID: sessionID, closed: make(chan struct{}), requestGate: make(chan struct{}, 1)}
}

func (s *managerTestSession) PeerRequestGate() chan struct{} { return s.requestGate }

func (s *managerTestSession) Remote() authority.Principal {
	return authority.Principal{Kind: authority.PrincipalNode, ID: s.nodeID}
}
func (s *managerTestSession) SessionID() string                                       { return s.sessionID }
func (s *managerTestSession) RemoteIdentityID() string                                { return s.identityID }
func (s *managerTestSession) Send(context.Context, []byte) error                      { return nil }
func (s *managerTestSession) SendCommand(context.Context, peerprotocol.Command) error { return nil }
func (s *managerTestSession) Receive(ctx context.Context) ([]byte, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-s.closed:
		return nil, peertransport.ErrChannelClosed
	}
}
func (s *managerTestSession) ReceiveAuthorizedCommand(ctx context.Context, _ peerprotocol.IdentityResolver, _ peerprotocol.CommandAuthorizer, _ peertransport.PeerCommandReplayConsumer, _, _ string) (peerprotocol.Command, error) {
	<-ctx.Done()
	return peerprotocol.Command{}, ctx.Err()
}
func (s *managerTestSession) Close() error {
	s.one.Do(func() { close(s.closed) })
	return nil
}

type managerTestTransport struct {
	accepted chan PeerSession
	dialed   PeerSession
}

func (t *managerTestTransport) Dial(ctx context.Context, _, _ string) (PeerSession, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return t.dialed, nil
}
func (t *managerTestTransport) Accept(ctx context.Context) (PeerSession, error) {
	select {
	case session := <-t.accepted:
		return session, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

type managerTestCatalog struct{}

func (managerTestCatalog) Head(context.Context, string) (archivesnapshot.Snapshot, error) {
	return archivesnapshot.Snapshot{}, errors.New("unused")
}
func (managerTestCatalog) Snapshot(context.Context, string, string) (archivesnapshot.Snapshot, error) {
	return archivesnapshot.Snapshot{}, errors.New("unused")
}

type managerTestAuthorizer struct{}

func (managerTestAuthorizer) Authorize(context.Context, string, string, string, string, authority.Principal, []authority.SignedGrant, time.Time) error {
	return nil
}

type managerTestReplay struct{}

func (managerTestReplay) ConsumeCommand(peerprotocol.Command, peerprotocol.IdentityResolver, time.Time, string, authority.Principal, string, string) error {
	return nil
}

type managerClientTestSigner struct{}

func (managerClientTestSigner) SignPeerCommand(command peerprotocol.Command, _ peerprotocol.IdentityResolver, _ time.Time) (peerprotocol.Command, error) {
	return command, nil
}

func TestSessionManagerClientsShareOrderedResponseGate(t *testing.T) {
	session := newManagerTestSession("node-b", "identity-b", "session-a-b")
	manager := &SessionManager{peers: map[string]*managedPeer{
		"node-b": {
			session: session, identity: "identity-b", node: "node-b",
			requestGate: session.requestGate,
		},
	}}
	scope := RequestScope{
		IdentityID: "identity-a", IdentityHead: "head-a", NodeID: "node-a",
		TargetIdentityID: "identity-b", TargetNodeID: "node-b",
		OwnerSubjectID: "subject-a", ArchiveID: "archive-a", Action: "archive.view",
		GrantChain: []authority.SignedGrant{{}},
		Resolve: func(string, string, time.Time) (authority.IdentityState, error) {
			return authority.IdentityState{}, nil
		},
		Signer: managerClientTestSigner{},
	}
	first, err := manager.Client("node-b", MaxPeerResponseBytes, scope)
	if err != nil {
		t.Fatal(err)
	}
	second, err := manager.Client("node-b", MaxPeerResponseBytes, scope)
	if err != nil {
		t.Fatal(err)
	}
	if first.gate != second.gate {
		t.Fatal("clients for one ordered peer response stream must share a serialization gate")
	}
	direct, err := NewClient(session, MaxPeerResponseBytes)
	if err != nil {
		t.Fatal(err)
	}
	if direct.gate != first.gate {
		t.Fatal("clients constructed inside peer service must share the managed session gate")
	}
	first.gate <- struct{}{}
	select {
	case second.gate <- struct{}{}:
		<-second.gate
		t.Fatal("a concurrent client entered the shared response stream")
	default:
	}
	<-first.gate
	select {
	case second.gate <- struct{}{}:
		<-second.gate
	case <-time.After(time.Second):
		t.Fatal("shared response gate did not release after the in-flight request")
	}
}

func testPeerService(nodeID string) *Service {
	return &Service{
		Catalog: managerTestCatalog{}, Authorizer: managerTestAuthorizer{}, IdentityID: "gi_test", NodeID: nodeID,
		Resolve: func(string, string, time.Time) (authority.IdentityState, error) {
			return authority.IdentityState{}, errors.New("unused")
		},
		Replay: managerTestReplay{},
	}
}

func TestSessionManagerConnectsListsAndClosesPeerLifecycle(t *testing.T) {
	session := newManagerTestSession("nd_AAAAAAAAAAAAAAAAAAAAAA", "gi_remote", "session_A")
	transport := &managerTestTransport{accepted: make(chan PeerSession, 1), dialed: session}
	manager, err := NewSessionManager(transport, testPeerService("nd_local"))
	if err != nil {
		t.Fatal(err)
	}
	if err := manager.Connect(t.Context(), "gi_remote", session.nodeID); !errors.Is(err, ErrSessionManagerClosed) {
		t.Fatalf("connect before Start=%v", err)
	}
	if err := manager.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := manager.Connect(t.Context(), "gi_remote", session.nodeID); err != nil {
		t.Fatalf("connect authenticated peer: %v", err)
	}
	listed := manager.List()
	if len(listed) != 1 || listed[0].IdentityID != "gi_remote" || listed[0].NodeID != session.nodeID || listed[0].SessionID != session.sessionID {
		t.Fatalf("session projection=%+v", listed)
	}
	if err := manager.Connect(t.Context(), "gi_remote", session.nodeID); !errors.Is(err, ErrPeerAlreadyConnected) {
		t.Fatalf("duplicate connect=%v", err)
	}
	if err := manager.Disconnect(session.nodeID); err != nil {
		t.Fatalf("disconnect: %v", err)
	}
	if got := manager.List(); len(got) != 0 {
		t.Fatalf("sessions remain after disconnect: %+v", got)
	}
	if err := manager.Close(); err != nil {
		t.Fatal(err)
	}
	if err := manager.Start(t.Context()); !errors.Is(err, ErrSessionManagerClosed) {
		t.Fatalf("Start after Close=%v", err)
	}
}

func TestSessionManagerTransientDisconnectKeepsPeerSession(t *testing.T) {
	session := newManagerLifecycleSession("nd_EEEEEEEEEEEEEEEEEEEEEE", "gi_remote", "session_transient")
	transport := &managerTestTransport{accepted: make(chan PeerSession, 1), dialed: session}
	manager, err := NewSessionManager(transport, testPeerService("nd_local"))
	if err != nil {
		t.Fatal(err)
	}
	if err := manager.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := manager.Connect(t.Context(), session.identityID, session.nodeID); err != nil {
		t.Fatal(err)
	}
	observed := make(chan struct{})
	session.events <- managerLifecycleEvent{observed: observed} // transient disconnect, still within recovery grace
	<-observed
	if got := manager.List(); len(got) != 1 || got[0].SessionID != session.sessionID {
		t.Fatalf("transient disconnect removed session: %+v", got)
	}
	select {
	case <-session.closed:
		t.Fatal("transient disconnect closed session")
	default:
	}
	if err := manager.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-session.monitorExited:
	default:
		t.Fatal("manager Close returned before lifecycle monitor exited")
	}
}

func TestSessionManagerPersistentDisconnectRemovesAndAllowsReconnect(t *testing.T) {
	first := newManagerLifecycleSession("nd_FFFFFFFFFFFFFFFFFFFFFF", "gi_remote", "session_old")
	transport := &managerTestTransport{accepted: make(chan PeerSession, 1), dialed: first}
	manager, err := NewSessionManager(transport, testPeerService("nd_local"))
	if err != nil {
		t.Fatal(err)
	}
	if err := manager.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := manager.Connect(t.Context(), first.identityID, first.nodeID); err != nil {
		t.Fatal(err)
	}
	observed := make(chan struct{})
	first.events <- managerLifecycleEvent{err: peertransport.ErrChannelClosed, observed: observed}
	<-observed
	if !waitForPeerSessionAbsent(t, manager, first.nodeID) {
		t.Fatal("persistent disconnect left stale session registered")
	}
	select {
	case <-first.closed:
	case <-time.After(time.Second):
		t.Fatal("persistent disconnect did not close session")
	}
	second := newManagerTestSession(first.nodeID, first.identityID, "session_fresh")
	transport.dialed = second
	if err := manager.Connect(t.Context(), second.identityID, second.nodeID); err != nil {
		t.Fatalf("fresh authenticated reconnect: %v", err)
	}
	if got := manager.List(); len(got) != 1 || got[0].SessionID != second.sessionID {
		t.Fatalf("reconnected session=%+v", got)
	}
	if err := manager.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestSessionManagerTerminalFailureRemovesPeer(t *testing.T) {
	session := newManagerLifecycleSession("nd_GGGGGGGGGGGGGGGGGGGGGG", "gi_remote", "session_failed")
	transport := &managerTestTransport{accepted: make(chan PeerSession, 1), dialed: session}
	manager, err := NewSessionManager(transport, testPeerService("nd_local"))
	if err != nil {
		t.Fatal(err)
	}
	if err := manager.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := manager.Connect(t.Context(), session.identityID, session.nodeID); err != nil {
		t.Fatal(err)
	}
	observed := make(chan struct{})
	session.events <- managerLifecycleEvent{err: peertransport.ErrChannelClosed, observed: observed}
	<-observed
	if !waitForPeerSessionAbsent(t, manager, session.nodeID) {
		t.Fatal("terminal failure left session registered")
	}
	if err := manager.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-session.monitorExited:
	default:
		t.Fatal("manager Close returned before lifecycle monitor exited")
	}
}

func waitForPeerSessionAbsent(t *testing.T, manager *SessionManager, nodeID string) bool {
	t.Helper()
	deadline := time.NewTimer(time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		for _, session := range manager.List() {
			if session.NodeID == nodeID {
				goto wait
			}
		}
		return true
	wait:
		select {
		case <-ticker.C:
		case <-deadline.C:
			return false
		}
	}
}

func TestSessionManagerAcceptsIncomingAndRejectsDuplicateNode(t *testing.T) {
	transport := &managerTestTransport{accepted: make(chan PeerSession, 2)}
	manager, err := NewSessionManager(transport, testPeerService("nd_local"))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	if err := manager.Start(ctx); err != nil {
		t.Fatal(err)
	}
	first := newManagerTestSession("nd_BBBBBBBBBBBBBBBBBBBBBB", "gi_remote", "session_B")
	transport.accepted <- first
	if !waitForPeerSession(t, manager, first.nodeID) {
		t.Fatal("incoming authenticated peer was not registered")
	}
	duplicate := newManagerTestSession(first.nodeID, "gi_remote", "session_C")
	transport.accepted <- duplicate
	select {
	case <-duplicate.closed:
	case <-time.After(2 * time.Second):
		t.Fatal("duplicate peer session was not closed")
	}
	if got := manager.List(); len(got) != 1 || got[0].SessionID != first.sessionID {
		t.Fatalf("duplicate replaced active peer session: %+v", got)
	}
	cancel()
	if err := manager.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-first.closed:
	case <-time.After(2 * time.Second):
		t.Fatal("manager close did not close active peer")
	}
}

func TestSessionManagerConvergesCrossedDialsOnLowestInitiator(t *testing.T) {
	for _, test := range []struct {
		name            string
		firstInitiator  string
		firstSession    string
		secondInitiator string
		secondSession   string
		wantSession     string
	}{
		{name: "preferred arrives second", firstInitiator: "nd_peer", firstSession: "session_high", secondInitiator: "nd_local", secondSession: "session_low", wantSession: "session_low"},
		{name: "preferred arrives first", firstInitiator: "nd_local", firstSession: "session_low", secondInitiator: "nd_peer", secondSession: "session_high", wantSession: "session_low"},
	} {
		t.Run(test.name, func(t *testing.T) {
			transport := &managerTestTransport{accepted: make(chan PeerSession, 2)}
			manager, err := NewSessionManager(transport, testPeerService("nd_local"))
			if err != nil {
				t.Fatal(err)
			}
			if err := manager.Start(context.Background()); err != nil {
				t.Fatal(err)
			}
			first := &managerInitiatorSession{managerTestSession: newManagerTestSession("nd_peer", "gi_remote", test.firstSession), initiator: test.firstInitiator}
			second := &managerInitiatorSession{managerTestSession: newManagerTestSession("nd_peer", "gi_remote", test.secondSession), initiator: test.secondInitiator}
			transport.accepted <- first
			if !waitForPeerSessionID(t, manager, "nd_peer", first.sessionID) {
				t.Fatal("first authenticated session was not attached")
			}
			transport.accepted <- second
			loser := first
			if test.firstInitiator == "nd_local" {
				loser = second
			}
			select {
			case <-loser.closed:
			case <-time.After(2 * time.Second):
				t.Fatal("non-preferred session did not close after crossed dial")
			}
			if got := manager.List(); len(got) != 1 || got[0].SessionID != test.wantSession {
				t.Fatalf("crossed-dial winner=%+v, want session %q", got, test.wantSession)
			}
			if err := manager.Close(); err != nil {
				t.Fatal(err)
			}
			for _, session := range []*managerInitiatorSession{first, second} {
				select {
				case <-session.closed:
				default:
					t.Fatalf("session %q remained open after manager close", session.sessionID)
				}
			}
		})
	}
}

func TestSessionManagerRejectsUnboundInitiatorMetadata(t *testing.T) {
	transport := &managerTestTransport{accepted: make(chan PeerSession, 2)}
	manager, err := NewSessionManager(transport, testPeerService("nd_local"))
	if err != nil {
		t.Fatal(err)
	}
	if err := manager.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	valid := &managerInitiatorSession{managerTestSession: newManagerTestSession("nd_peer", "gi_remote", "session_valid"), initiator: "nd_peer"}
	transport.accepted <- valid
	if !waitForPeerSessionID(t, manager, "nd_peer", valid.sessionID) {
		t.Fatal("valid authenticated session was not attached")
	}
	invalid := &managerInitiatorSession{managerTestSession: newManagerTestSession("nd_peer", "gi_remote", "session_invalid"), initiator: "nd_aaaa"}
	transport.accepted <- invalid
	select {
	case <-invalid.closed:
	case <-time.After(2 * time.Second):
		t.Fatal("session with unbound initiator metadata was not closed")
	}
	if got := manager.List(); len(got) != 1 || got[0].SessionID != valid.sessionID {
		t.Fatalf("unbound initiator displaced the authenticated session: %+v", got)
	}
	crossIdentity := &managerInitiatorSession{managerTestSession: newManagerTestSession("nd_peer", "gi_other", "session_other_identity"), initiator: "nd_local"}
	transport.accepted <- crossIdentity
	select {
	case <-crossIdentity.closed:
	case <-time.After(2 * time.Second):
		t.Fatal("same Node ID under a different identity was not rejected")
	}
	if got := manager.List(); len(got) != 1 || got[0].SessionID != valid.sessionID {
		t.Fatalf("cross-identity session displaced the authenticated session: %+v", got)
	}
	if err := manager.Close(); err != nil {
		t.Fatal(err)
	}
}

func waitForPeerSessionID(t *testing.T, manager *SessionManager, nodeID, sessionID string) bool {
	t.Helper()
	deadline := time.NewTimer(2 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		for _, session := range manager.List() {
			if session.NodeID == nodeID && session.SessionID == sessionID {
				return true
			}
		}
		select {
		case <-ticker.C:
		case <-deadline.C:
			return false
		}
	}
}

func TestSessionManagerStopsAndRestartsAcrossGenerationHandoff(t *testing.T) {
	transport := &managerTestTransport{accepted: make(chan PeerSession, 1)}
	manager, err := NewSessionManager(transport, testPeerService("nd_local"))
	if err != nil {
		t.Fatal(err)
	}
	firstCtx, cancelFirst := context.WithCancel(context.Background())
	if err := manager.Start(firstCtx); err != nil {
		t.Fatal(err)
	}
	first := newManagerTestSession("nd_CCCCCCCCCCCCCCCCCCCCCC", "gi_test", "session_first")
	transport.accepted <- first
	if !waitForPeerSession(t, manager, first.nodeID) {
		t.Fatal("first generation did not accept the authenticated session")
	}
	cancelFirst()
	if err := manager.Stop(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-first.closed:
	case <-time.After(2 * time.Second):
		t.Fatal("handoff Stop did not close the peer session")
	}
	if len(manager.List()) != 0 {
		t.Fatalf("session survived handoff Stop: %+v", manager.List())
	}
	if err := manager.Start(context.Background()); err != nil {
		t.Fatalf("restart manager after handoff: %v", err)
	}
	second := newManagerTestSession("nd_DDDDDDDDDDDDDDDDDDDDDD", "gi_test", "session_second")
	transport.accepted <- second
	if !waitForPeerSession(t, manager, second.nodeID) {
		t.Fatal("resumed generation did not accept a new authenticated session")
	}
	if err := manager.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestSessionManagerSlotLazilyRebuildsAndRetriesUnavailableSetup(t *testing.T) {
	var mu sync.Mutex
	available := false
	factories := 0
	slot, err := NewSessionManagerSlot(func(context.Context) (*SessionManager, error) {
		mu.Lock()
		defer mu.Unlock()
		factories++
		if !available {
			return nil, ErrSessionNetworkingUnavailable
		}
		transport := &managerTestTransport{accepted: make(chan PeerSession)}
		return NewSessionManager(transport, testPeerService("nd_local"))
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := slot.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if slot.Available() {
		t.Fatal("peer slot became available before identity prerequisites")
	}
	mu.Lock()
	available = true
	mu.Unlock()
	if !slot.Available() {
		t.Fatal("peer slot did not retry after identity setup became ready")
	}
	if err := slot.Stop(); err != nil {
		t.Fatal(err)
	}
	if err := slot.Start(context.Background()); err != nil {
		t.Fatalf("slot did not restart after handoff: %v", err)
	}
	if !slot.Available() {
		t.Fatal("peer slot did not reconstruct manager after handoff")
	}
	mu.Lock()
	gotFactories := factories
	mu.Unlock()
	if gotFactories != 4 {
		t.Fatalf("manager factory calls=%d, want 4", gotFactories)
	}
	if err := slot.Close(); err != nil {
		t.Fatal(err)
	}
}

func waitForPeerSession(t *testing.T, manager *SessionManager, nodeID string) bool {
	t.Helper()
	deadline := time.After(2 * time.Second)
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		for _, info := range manager.List() {
			if info.NodeID == nodeID {
				return true
			}
		}
		select {
		case <-deadline:
			return false
		case <-ticker.C:
		}
	}
}
