package peertransport

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/authority"
	"github.com/integrated-recorder/core/internal/discovery"
	"github.com/integrated-recorder/core/internal/identityprotocol"
	"github.com/integrated-recorder/core/internal/nodeidentity"
	"github.com/integrated-recorder/core/internal/peerprotocol"
	"github.com/integrated-recorder/core/internal/signalingprotocol"
	"github.com/pion/webrtc/v4"
)

// TestPeerTransportSeparateProcessAcceptance exercises the real encrypted
// signaling and authenticated Pion data-channel APIs across two OS processes.
// The Discovery endpoints are separate HTTPS servers with separate durable
// directories. This is same-host process-boundary coverage: it is not a
// Control Plane, independent-operator, cross-network, TURN, or revocation test.
func TestPeerTransportSeparateProcessAcceptance(t *testing.T) {
	if os.Getenv("IR_PEER_PROCESS_HELPER") == "1" {
		runPeerTransportProcessHelper(t)
		return
	}

	runProcessPair(t, processNetwork{}, processNetwork{})
}

type processNetwork struct {
	gateway   string
	networkID string
	turn      *TURNAuthConfig
}

func runProcessPair(t *testing.T, a, b processNetwork) {
	t.Helper()
	rootPublic, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	identityID, err := identityprotocol.IdentityID(rootPublic)
	if err != nil {
		t.Fatal(err)
	}
	head := "sha256:" + strings.Repeat("e", 64)
	firstDir, err := discovery.OpenDirectory(filepath.Join(t.TempDir(), "discovery-one"))
	if err != nil {
		t.Fatal(err)
	}
	secondDir, err := discovery.OpenDirectory(filepath.Join(t.TempDir(), "discovery-two"))
	if err != nil {
		t.Fatal(err)
	}
	_, ca, caPrivate := newTestDiscoveryCA(t)
	targets := func(gateway string) map[string]string {
		_, first := startDiscoveryOn(t, gateway, "one.example", firstDir, ca, caPrivate)
		_, second := startDiscoveryOn(t, gateway, "two.example", secondDir, ca, caPrivate)
		return map[string]string{"one.example": first, "two.example": second}
	}
	leftTargets := targets(a.gateway)
	rightTargets := leftTargets
	if a.gateway != b.gateway {
		rightTargets = targets(b.gateway)
	}
	caPEM := encodeTestCertificate(ca.Raw)

	leftDir := filepath.Join(t.TempDir(), "node-left")
	rightDir := filepath.Join(t.TempDir(), "node-right")
	left := a.start(t, leftDir)
	right := b.start(t, rightDir)
	leftInfo := left.ready
	rightInfo := right.ready
	if leftInfo.NodeID == rightInfo.NodeID || leftInfo.PublicKey == rightInfo.PublicKey {
		t.Fatalf("separate durable node directories reused identity: left=%+v right=%+v", leftInfo, rightInfo)
	}

	keys := map[string]string{"identity:" + identityID: base64.RawURLEncoding.EncodeToString(rootPublic)}
	keys["node:"+leftInfo.NodeID] = leftInfo.PublicKey
	keys["node:"+rightInfo.NodeID] = rightInfo.PublicKey
	leftConfig := peerProcessConfig{
		IdentityID: identityID, IdentityHead: head, LocalNodeID: leftInfo.NodeID, RemoteNodeID: rightInfo.NodeID,
		CurrentKeys: keys, DiscoveryCA: caPEM, DiscoveryTargets: leftTargets,
	}
	rightConfig := peerProcessConfig{
		IdentityID: identityID, IdentityHead: head, LocalNodeID: rightInfo.NodeID, RemoteNodeID: leftInfo.NodeID,
		CurrentKeys: keys, DiscoveryCA: caPEM, DiscoveryTargets: rightTargets,
	}

	seen := map[string]bool{}
	for attempt := 1; attempt <= 2; attempt++ {
		if attempt == 2 {
			left = a.start(t, leftDir)
			right = b.start(t, rightDir)
			if left.ready != leftInfo || right.ready != rightInfo {
				t.Fatalf("node identity changed after process restart: left=%+v right=%+v", left.ready, right.ready)
			}
		}
		if a.turn != nil && b.turn != nil {
			leftConfig.ICE, err = a.turn.ICE(leftInfo.NodeID, time.Now())
			if err != nil {
				t.Fatal(err)
			}
			rightConfig.ICE, err = b.turn.ICE(rightInfo.NodeID, time.Now())
			if err != nil {
				t.Fatal(err)
			}
		}
		left.configure(t, leftConfig)
		right.configure(t, rightConfig)
		for dial := 1; ; dial++ {
			left.send(t, peerProcessCommand{Operation: "connect"})
			right.send(t, peerProcessCommand{Operation: "accept"})
			leftConnected := left.next(t, "connected", 30*time.Second)
			rightConnected := right.next(t, "connected", 30*time.Second)
			if leftConnected.RemoteNodeID != rightInfo.NodeID || rightConnected.RemoteNodeID != leftInfo.NodeID {
				t.Fatalf("handshake remote identity mismatch: left=%+v right=%+v", leftConnected, rightConnected)
			}

			session := leftConnected.SessionID
			if session == "" || session != rightConnected.SessionID || seen[session] {
				t.Fatal("expected a fresh mutually authenticated session")
			}
			seen[session] = true
			payload := fmt.Sprintf("authenticated process data frame attempt=%d dial=%d", attempt, dial)
			left.send(t, peerProcessCommand{Operation: "send", Payload: payload})
			frame := right.next(t, "frame", 10*time.Second)
			if frame.Payload != payload {
				t.Fatalf("authenticated bounded channel payload=%q, want %q", frame.Payload, payload)
			}
			left.send(t, peerProcessCommand{Operation: "oversize"})
			if event := left.next(t, "oversize-result", 5*time.Second); !event.Bounded {
				t.Fatalf("oversized data frame was not rejected by channel bound: %+v", event)
			}

			right.send(t, peerProcessCommand{Operation: "send", Payload: "ack " + payload})
			if left.next(t, "frame", 10*time.Second).Payload != "ack "+payload {
				t.Fatal("reverse frame mismatch")
			}
			if attempt != 1 || dial != 1 || (a.networkID != "" && a.turn != nil) {
				break
			}
			if a.networkID != "" {
				a.partition(t, left, right)
			} else {
				// Local process coverage for the redial protocol; no network fault here.
				for _, p := range []*peerTransportProcess{left, right} {
					p.send(t, peerProcessCommand{Operation: "close"})
				}
				for _, p := range []*peerTransportProcess{left, right} {
					p.next(t, "closed", 5*time.Second)
				}
			}
		}
		stopPeerTransportProcess(t, left)
		stopPeerTransportProcess(t, right)
	}
}

type peerProcessNodeInfo struct {
	NodeID    string `json:"node_id"`
	PublicKey string `json:"public_key"`
}

type peerProcessConfig struct {
	ICE              ICEConfig         `json:"ice"`
	IdentityID       string            `json:"identity_id"`
	IdentityHead     string            `json:"identity_head"`
	LocalNodeID      string            `json:"local_node_id"`
	RemoteNodeID     string            `json:"remote_node_id"`
	CurrentKeys      map[string]string `json:"current_keys"`
	DiscoveryCA      string            `json:"discovery_ca"`
	DiscoveryTargets map[string]string `json:"discovery_targets"`
}

type peerProcessCommand struct {
	Operation string `json:"operation"`
	Payload   string `json:"payload,omitempty"`
}

type peerProcessEvent struct {
	SessionID    string `json:"session_id,omitempty"`
	Kind         string `json:"kind"`
	NodeID       string `json:"node_id,omitempty"`
	PublicKey    string `json:"public_key,omitempty"`
	RemoteNodeID string `json:"remote_node_id,omitempty"`
	Payload      string `json:"payload,omitempty"`
	Bounded      bool   `json:"bounded,omitempty"`
}

type peerTransportProcess struct {
	cidFile string
	cmd     *exec.Cmd
	stdin   *bufio.Writer
	events  chan peerProcessEvent
	ready   peerProcessNodeInfo
	stderr  *synchronizedBuffer
	wait    chan error
	write   sync.Mutex
}

type synchronizedBuffer struct {
	mu sync.Mutex
	b  []byte
}

func TestSynchronizedBufferBoundsDiagnosticOutput(t *testing.T) {
	buffer := &synchronizedBuffer{}
	input := bytes.Repeat([]byte("x"), 9<<10)
	if n, err := buffer.Write(input); err != nil || n != len(input) {
		t.Fatalf("write diagnostic output n=%d err=%v", n, err)
	}
	if got := buffer.String(); len(got) != 8<<10 || got != strings.Repeat("x", 8<<10) {
		t.Fatalf("diagnostic output length=%d, want bounded 8192-byte suffix", len(got))
	}
}

func (b *synchronizedBuffer) Write(data []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	const maxBytes = 8 << 10
	if len(data) >= maxBytes {
		b.b = append(b.b[:0], data[len(data)-maxBytes:]...)
		return len(data), nil
	}
	if overflow := len(b.b) + len(data) - maxBytes; overflow > 0 {
		copy(b.b, b.b[overflow:])
		b.b = b.b[:len(b.b)-overflow]
	}
	b.b = append(b.b, data...)
	return len(data), nil
}

func (b *synchronizedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return string(append([]byte(nil), b.b...))
}

func (n processNetwork) start(t *testing.T, nodeDir string) *peerTransportProcess {
	t.Helper()
	const run = "-test.run=^TestPeerTransportSeparateProcessAcceptance$"
	var cmd *exec.Cmd
	var cidFile string
	if n.networkID != "" {
		cidFile = filepath.Join(t.TempDir(), "cid")
		cmd = n.containerCommand(t, nodeDir, run, cidFile)
	} else {
		cmd = exec.Command(os.Args[0], run)
		cmd.Env = append(os.Environ(), "IR_PEER_PROCESS_HELPER=1", "IR_PEER_NODE_DIR="+nodeDir)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	process := &peerTransportProcess{cidFile: cidFile, cmd: cmd, stdin: bufio.NewWriter(stdin), events: make(chan peerProcessEvent, 16), stderr: &synchronizedBuffer{}, wait: make(chan error, 1)}
	cmd.Stderr = process.stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start peer transport subprocess: %v", err)
	}
	go func() {
		scanner := bufio.NewScanner(stdout)
		scanner.Buffer(make([]byte, 4096), MaxRemoteSDPBytes*2)
		for scanner.Scan() {
			var event peerProcessEvent
			if json.Unmarshal(scanner.Bytes(), &event) != nil {
				continue // Ignore the Go test runner's final PASS/FAIL banner.
			}
			process.events <- event
		}
		// Drain stdout before Wait closes the pipe. A child may exit
		// immediately after sending its final acknowledgement.
		process.wait <- cmd.Wait()
		close(process.events)
	}()
	t.Cleanup(func() {
		select {
		case <-process.wait:
			return
		default:
		}
		_ = process.cmd.Process.Kill()
		select {
		case <-process.wait:
		case <-time.After(time.Second):
		}
	})
	ready := process.next(t, "ready", 10*time.Second)
	process.ready = peerProcessNodeInfo{NodeID: ready.NodeID, PublicKey: ready.PublicKey}
	return process
}

func (p *peerTransportProcess) configure(t *testing.T, config peerProcessConfig) {
	t.Helper()
	p.send(t, config)
}

func (p *peerTransportProcess) send(t *testing.T, value any) {
	t.Helper()
	p.write.Lock()
	defer p.write.Unlock()
	if err := json.NewEncoder(p.stdin).Encode(value); err != nil {
		t.Fatalf("write peer subprocess command: %v; stderr=%s", err, p.stderr.String())
	}
	if err := p.stdin.Flush(); err != nil {
		t.Fatalf("flush peer subprocess command: %v; stderr=%s", err, p.stderr.String())
	}
}

func (p *peerTransportProcess) next(t *testing.T, kind string, timeout time.Duration) peerProcessEvent {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		select {
		case event, ok := <-p.events:
			if !ok {
				err := <-p.wait
				p.wait <- err
				t.Fatalf("peer subprocess exited before %q (err=%v stderr=%s)", kind, err, p.stderr.String())
			}
			if event.Kind == kind {
				return event
			}
		case <-timer.C:
			t.Fatalf("timed out waiting for peer subprocess event %q (stderr=%s)", kind, p.stderr.String())
		}
	}
}

func stopPeerTransportProcess(t *testing.T, process *peerTransportProcess) {
	t.Helper()
	process.send(t, peerProcessCommand{Operation: "stop"})
	process.next(t, "stopped", 5*time.Second)
	select {
	case err := <-process.wait:
		process.wait <- err
		if err != nil {
			t.Fatalf("peer subprocess exit failed: %v stderr=%s", err, process.stderr.String())
		}
	case <-time.After(5 * time.Second):
		_ = process.cmd.Process.Kill()
		t.Fatal("peer subprocess did not exit after graceful stop")
	}
}

// Test helper runs only in an exec'd copy of this test binary. The resolver
// receives an explicit, test-created current-key projection; this isolates the
// transport process boundary and does not pretend to exercise Control Plane
// federation freshness, delegation policy, or RBAC.
func runPeerTransportProcessHelper(t *testing.T) {
	t.Helper()
	store, err := nodeidentity.Open(os.Getenv("IR_PEER_NODE_DIR"))
	if err != nil {
		t.Fatalf("open durable Node Key: %v", err)
	}
	info, err := store.Info()
	if errors.Is(err, nodeidentity.ErrNotCreated) {
		info, err = store.Create()
	}
	if err != nil {
		t.Fatalf("load durable Node Key: %v", err)
	}
	writePeerProcessEvent(peerProcessEvent{Kind: "ready", NodeID: info.NodeID, PublicKey: info.PublicKey})

	input := bufio.NewScanner(os.Stdin)
	input.Buffer(make([]byte, 4096), 1<<20)
	if !input.Scan() {
		t.Fatalf("peer subprocess config was not provided: %v", input.Err())
	}
	var config peerProcessConfig
	if err := json.Unmarshal(input.Bytes(), &config); err != nil {
		t.Fatalf("decode peer subprocess config: %v", err)
	}
	if config.IdentityID == "" || config.IdentityHead == "" || config.LocalNodeID != info.NodeID || config.RemoteNodeID == "" || len(config.CurrentKeys) < 3 {
		t.Fatal("peer subprocess config is invalid")
	}
	currentKeys := make(map[string]ed25519.PublicKey, len(config.CurrentKeys))
	for id, encoded := range config.CurrentKeys {
		key, err := base64.RawURLEncoding.DecodeString(encoded)
		if err != nil || len(key) != ed25519.PublicKeySize {
			t.Fatalf("decode current public key for %s", id)
		}
		currentKeys[id] = ed25519.PublicKey(key)
	}
	rootPEM := []byte(config.DiscoveryCA)
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(rootPEM) {
		t.Fatal("test Discovery CA could not be loaded")
	}
	dialer := &net.Dialer{Timeout: 2 * time.Second}
	transport := &http.Transport{
		TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12},
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			host, _, err := net.SplitHostPort(address)
			if err != nil {
				return nil, err
			}
			target := config.DiscoveryTargets[host]
			if target == "" {
				return nil, errors.New("test Discovery target is unavailable")
			}
			return dialer.DialContext(ctx, network, target)
		},
	}
	defer transport.CloseIdleConnections()
	broker, err := discovery.NewFederationClient([]string{"https://one.example", "https://two.example"}, &http.Client{Transport: transport, Timeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("create process FederationClient: %v", err)
	}
	now := time.Now().UTC().Add(-time.Second)
	resolveSignal := func(id, head string, _ time.Time) (signalingprotocol.IdentityState, error) {
		if id != config.IdentityID || head != "" && head != config.IdentityHead {
			return signalingprotocol.IdentityState{}, signalingprotocol.ErrStale
		}
		return signalingprotocol.IdentityState{IdentityID: config.IdentityID, HeadHash: config.IdentityHead, VerifiedAt: now, FreshUntil: now.Add(10 * time.Minute), CurrentKeys: currentKeys}, nil
	}
	resolvePeer := func(id, head string, _ time.Time) (authority.IdentityState, error) {
		if id != config.IdentityID || head != "" && head != config.IdentityHead {
			return authority.IdentityState{}, peerprotocol.ErrStale
		}
		return authority.IdentityState{IdentityID: config.IdentityID, HeadHash: config.IdentityHead, VerifiedAt: now, FreshUntil: now.Add(10 * time.Minute), CurrentKeys: currentKeys}, nil
	}
	options := SignalingOptions{
		Broker: broker, SignalSigner: store, SignalReplay: nodeidentity.PeerSignalReplayConsumer{NodeStore: store},
		SignalIdentityResolver: resolveSignal, HelloSigner: store, PeerIdentityResolver: resolvePeer,
		PeerReplay: nodeidentity.PeerReplayConsumer{NodeStore: store}, IdentityID: config.IdentityID,
		IdentityHead: config.IdentityHead, NodeID: info.NodeID, PollInterval: 20 * time.Millisecond,
		AuthorizePeer: func(identityID, nodeID string, _ time.Time) error {
			if identityID != config.IdentityID || nodeID != config.RemoteNodeID || len(currentKeys["node:"+nodeID]) != ed25519.PublicKeySize {
				return authority.ErrDenied
			}
			return nil
		},
		ICE: config.ICE,
	}

	for runPeerSession(t, input, options, config) {
	}
}

func runPeerSession(t *testing.T, input *bufio.Scanner, options SignalingOptions, config peerProcessConfig) bool {
	var err error
	if !input.Scan() {
		t.Fatalf("peer subprocess operation was not provided: %v", input.Err())
	}
	var operation peerProcessCommand
	if err := json.Unmarshal(input.Bytes(), &operation); err != nil || operation.Operation != "connect" && operation.Operation != "accept" {
		t.Fatal("peer subprocess operation is invalid")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var peer *EstablishedPeer
	if operation.Operation == "connect" {
		peer, err = EstablishOutgoing(ctx, options, config.IdentityID, config.RemoteNodeID)
	} else {
		peer, err = AcceptIncoming(ctx, options)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "peer_stage=establish result=failed")
		t.Fatalf("establish peer transport: %v", err)
	}
	defer func() {
		if peer != nil {
			_ = peer.Close()
		}
	}()
	if peer.Data.Remote().ID != config.RemoteNodeID {
		t.Fatal("authenticated peer Node ID does not match configured remote")
	}
	// Every TURN-equipped scenario has either disjoint internal bridges
	// or a relay-only policy. In automatic mode, prove that host candidates
	// were also gathered; success must not come from silently forcing relay.
	wantRelay := len(config.ICE.Servers) > 0
	if wantRelay && !config.ICE.RelayOnly {
		local := peer.PeerConnection.LocalDescription()
		if local == nil || !strings.Contains(local.SDP, " typ host") || !strings.Contains(local.SDP, " typ relay") {
			t.Fatal("expected both direct and TURN candidates in automatic mode")
		}
	}
	if relay, known := peer.SelectedRelay(); !known || relay != wantRelay {
		t.Fatal("unexpected selected transport")
	}
	pair, err := peer.PeerConnection.SCTP().Transport().ICETransport().GetSelectedCandidatePair()
	if err != nil || pair == nil || pair.Local.Protocol != webrtc.ICEProtocolUDP || pair.Remote.Protocol != webrtc.ICEProtocolUDP {
		t.Fatal("expected a selected UDP candidate pair")
	}
	localRelay, remoteRelay := pair.Local.Typ == webrtc.ICECandidateTypeRelay, pair.Remote.Typ == webrtc.ICECandidateTypeRelay
	if (localRelay || remoteRelay) != wantRelay || (config.ICE.RelayOnly && !(localRelay && remoteRelay)) {
		t.Fatalf("unexpected candidate pair types: local=%v remote=%v", pair.Local.Typ, pair.Remote.Typ)
	}
	writePeerProcessEvent(peerProcessEvent{Kind: "connected", SessionID: peer.Data.SessionID(), RemoteNodeID: peer.Data.Remote().ID})
	go func(peer *EstablishedPeer) {
		for {
			frame, err := peer.Data.Receive(context.Background())
			if err != nil {
				return
			}
			writePeerProcessEvent(peerProcessEvent{Kind: "frame", Payload: string(frame)})
		}
	}(peer)

	for input.Scan() {
		var command peerProcessCommand
		if err := json.Unmarshal(input.Bytes(), &command); err != nil {
			t.Fatalf("decode peer subprocess command: %v", err)
		}
		switch command.Operation {
		case "send":
			if err := peer.Data.Send(context.Background(), []byte(command.Payload)); err != nil {
				fmt.Fprintln(os.Stderr, "peer_stage=send result=failed")
				t.Fatalf("send authenticated data frame: %v", err)
			}
		case "oversize":
			err := peer.Data.Send(context.Background(), bytes.Repeat([]byte("x"), MaxDataFrame+1))
			writePeerProcessEvent(peerProcessEvent{Kind: "oversize-result", Bounded: errors.Is(err, ErrFrameTooLarge)})
		case "stop", "close", "monitor":
			if command.Operation == "monitor" {
				watch, stop := context.WithTimeout(context.Background(), 45*time.Second)
				defer stop()
				writePeerProcessEvent(peerProcessEvent{Kind: "watching"})
				if err := peer.MonitorConnection(watch, 30*time.Second); !errors.Is(err, ErrChannelClosed) {
					t.Fatalf("persistent partition not detected: %v", err)
				}
			}

			if err := peer.Close(); err != nil {
				fmt.Fprintln(os.Stderr, "peer_stage=close result=failed")
				t.Fatalf("close peer: %v", err)
			}
			if !errors.Is(peer.Data.Send(context.Background(), []byte("stale")), ErrChannelClosed) {
				t.Fatal("closed session accepted data")
			}
			peer = nil
			if command.Operation != "stop" {
				writePeerProcessEvent(peerProcessEvent{Kind: "closed"})
				return true
			}
			writePeerProcessEvent(peerProcessEvent{Kind: "stopped"})
			return false
		default:
			t.Fatalf("unsupported peer subprocess operation %q", command.Operation)
		}
	}
	if err := input.Err(); err != nil {
		t.Fatalf("read peer subprocess commands: %v", err)
	}
	return false
}

var peerProcessOutputMu sync.Mutex

func writePeerProcessEvent(event peerProcessEvent) {
	peerProcessOutputMu.Lock()
	defer peerProcessOutputMu.Unlock()
	_ = json.NewEncoder(os.Stdout).Encode(event)
}

func encodeTestCertificate(raw []byte) string {
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: raw}))
}
