package main

// This file contains isolated test infrastructure for the cross-identity
// browser acceptance. It deliberately uses the production Discovery,
// FederationClient, peer signaling, Node-Key handshake, and peer API code.

import (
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
	"github.com/integrated-recorder/core/internal/archivecatalog"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/integrated-recorder/core/internal/archivesnapshot"
	"github.com/integrated-recorder/core/internal/authority"
	"github.com/integrated-recorder/core/internal/cryptoarchive"
	"github.com/integrated-recorder/core/internal/discovery"
	"github.com/integrated-recorder/core/internal/globalidentity"
	"github.com/integrated-recorder/core/internal/identityprotocol"
	"github.com/integrated-recorder/core/internal/identitywitness"
	"github.com/integrated-recorder/core/internal/lease"
	"github.com/integrated-recorder/core/internal/nodeidentity"
	"github.com/integrated-recorder/core/internal/peerapi"
	"github.com/integrated-recorder/core/internal/peerprotocol"
	"github.com/integrated-recorder/core/internal/peertransport"
	"github.com/integrated-recorder/core/internal/replication"
	"github.com/integrated-recorder/core/internal/signalingprotocol"
	"github.com/integrated-recorder/core/internal/witnessservice"
)

const e2eCrossArchiveID = "arc_AAAAAAAAAAAAAAAAAAAAAA"

type e2eCrossDiscovery struct {
	urlsA          []string
	targetsA       map[string]string
	urlsB          []string
	targetsB       map[string]string
	caPath         string
	configA        string
	configB        string
	witnessConfigA string
	witnessConfigB string
	servers        []*http.Server
	listeners      []net.Listener
}

func startE2ECrossDiscovery(dataRoot string) (*e2eCrossDiscovery, error) {
	root := filepath.Join(dataRoot, "cross-identity-discovery")
	if err := os.MkdirAll(root, 0700); err != nil {
		return nil, err
	}
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, err
	}
	certificateTemplate := &x509.Certificate{
		SerialNumber: new(big.Int).SetInt64(time.Now().UnixNano()),
		NotBefore:    time.Now().Add(-time.Minute), NotAfter: time.Now().Add(24 * time.Hour),
		DNSNames:              []string{"discovery-a.test", "discovery-b.test", "witness-a.test", "witness-b.test", "witness-c.test"},
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true, IsCA: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, certificateTemplate, certificateTemplate, public, private)
	if err != nil {
		return nil, err
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(private)
	if err != nil {
		return nil, err
	}
	cert := tls.Certificate{Certificate: [][]byte{der}, PrivateKey: private}
	caPath := filepath.Join(root, "test-ca.pem")
	if err := os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0600); err != nil {
		return nil, err
	}
	if err := os.WriteFile(filepath.Join(root, "test-server-key.pem"), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), 0600); err != nil {
		return nil, err
	}
	fixture := &e2eCrossDiscovery{targetsA: map[string]string{}, targetsB: map[string]string{}, caPath: caPath}
	for _, item := range []struct{ host, name string }{{"discovery-a.test", "a"}, {"discovery-b.test", "b"}} {
		directory, openErr := discovery.OpenDirectory(filepath.Join(root, "directory-"+item.name))
		if openErr != nil {
			fixture.Close()
			return nil, openErr
		}
		for _, family := range []struct {
			network, bind string
			urls          *[]string
			targets       map[string]string
		}{{"tcp4", "127.0.0.1:0", &fixture.urlsA, fixture.targetsA}, {"tcp6", "[::1]:0", &fixture.urlsB, fixture.targetsB}} {
			listener, listenErr := net.Listen(family.network, family.bind)
			if listenErr != nil {
				fixture.Close()
				return nil, listenErr
			}
			server := &http.Server{Handler: e2eObservedDiscoveryHandler(discovery.HTTPHandler(directory), item.name), ReadHeaderTimeout: 3 * time.Second}
			fixture.listeners = append(fixture.listeners, listener)
			fixture.servers = append(fixture.servers, server)
			go func() {
				_ = server.Serve(tls.NewListener(listener, &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{cert}}))
			}()
			port := listener.Addr().(*net.TCPAddr).Port
			hostPort := net.JoinHostPort(item.host, strconv.Itoa(port))
			*family.urls = append(*family.urls, "https://"+hostPort)
			family.targets[hostPort] = listener.Addr().String()
		}
	}
	witnessURLsA, witnessURLsB, witnessPublicKeys, err := startE2ECrossWitnesses(root, cert, fixture)
	if err != nil {
		fixture.Close()
		return nil, err
	}
	fixture.witnessConfigA = filepath.Join(root, "witness-client-a.json")
	fixture.witnessConfigB = filepath.Join(root, "witness-client-b.json")
	if err := writeE2ECrossWitnessConfig(fixture.witnessConfigA, witnessURLsA, witnessPublicKeys); err != nil {
		fixture.Close()
		return nil, err
	}
	if err := writeE2ECrossWitnessConfig(fixture.witnessConfigB, witnessURLsB, witnessPublicKeys); err != nil {
		fixture.Close()
		return nil, err
	}
	fixture.configA = filepath.Join(root, "client-a.json")
	fixture.configB = filepath.Join(root, "client-b.json")
	if err := fixture.writeConfig(fixture.configA, fixture.urlsA, fixture.targetsA, "127.0.0.1", fixture.witnessConfigA); err != nil {
		fixture.Close()
		return nil, err
	}
	if err := fixture.writeConfig(fixture.configB, fixture.urlsB, fixture.targetsB, "::1", fixture.witnessConfigB); err != nil {
		fixture.Close()
		return nil, err
	}
	return fixture, nil
}

type e2eWitnessConfig struct {
	Threshold int `json:"threshold"`
	Witnesses []struct {
		URL       string `json:"url"`
		PublicKey string `json:"public_key"`
	} `json:"witnesses"`
}

func startE2ECrossWitnesses(root string, cert tls.Certificate, fixture *e2eCrossDiscovery) ([]string, []string, []string, error) {
	urlsA := make([]string, 0, 3)
	urlsB := make([]string, 0, 3)
	publicKeys := make([]string, 0, 3)
	for _, suffix := range []string{"a", "b", "c"} {
		public, private, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			return nil, nil, nil, err
		}
		dataDir := filepath.Join(root, "witness-"+suffix)
		if err := os.MkdirAll(dataDir, 0700); err != nil {
			return nil, nil, nil, err
		}
		service, err := witnessservice.Open(filepath.Join(dataDir, "data"), private)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("open isolated witness %s: %w", suffix, err)
		}
		keyID, err := identitywitness.KeyID(public)
		if err != nil || keyID == "" {
			return nil, nil, nil, errors.New("derive isolated witness key ID")
		}
		host := "witness-" + suffix + ".test"
		for _, endpoint := range []struct {
			network string
			bind    string
			urls    *[]string
			targets map[string]string
		}{{"tcp4", "127.0.0.1:0", &urlsA, fixture.targetsA}, {"tcp6", "[::1]:0", &urlsB, fixture.targetsB}} {
			listener, err := net.Listen(endpoint.network, endpoint.bind)
			if err != nil {
				return nil, nil, nil, err
			}
			server := &http.Server{Handler: service.Handler(), ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 20 * time.Second}
			fixture.listeners = append(fixture.listeners, listener)
			fixture.servers = append(fixture.servers, server)
			go func() {
				_ = server.Serve(tls.NewListener(listener, &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{cert}}))
			}()
			port := listener.Addr().(*net.TCPAddr).Port
			hostPort := net.JoinHostPort(host, strconv.Itoa(port))
			*endpoint.urls = append(*endpoint.urls, "https://"+hostPort)
			endpoint.targets[hostPort] = listener.Addr().String()
		}
		publicKeys = append(publicKeys, base64.RawURLEncoding.EncodeToString(public))
	}
	return urlsA, urlsB, publicKeys, nil
}

func writeE2ECrossWitnessConfig(path string, urls, publicKeys []string) error {
	if len(urls) != 3 || len(publicKeys) != len(urls) {
		return errors.New("isolated witness quorum must have three endpoints")
	}
	config := e2eWitnessConfig{Threshold: 2, Witnesses: make([]struct {
		URL       string `json:"url"`
		PublicKey string `json:"public_key"`
	}, 0, len(urls))}
	for index, endpoint := range urls {
		config.Witnesses = append(config.Witnesses, struct {
			URL       string `json:"url"`
			PublicKey string `json:"public_key"`
		}{URL: endpoint, PublicKey: publicKeys[index]})
	}
	encoded, err := json.Marshal(config)
	if err != nil {
		return err
	}
	return os.WriteFile(path, encoded, 0600)
}

// e2eObservedDiscoveryHandler logs only rate-limit and server failures, with
// request content and exact client addresses excluded.
func e2eObservedDiscoveryHandler(next http.Handler, provider string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		observed := &e2eDiscoveryStatusWriter{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(observed, r)
		if observed.status < http.StatusTooManyRequests {
			return
		}
		remote, _, _ := net.SplitHostPort(r.RemoteAddr)
		family := "unknown"
		if ip := net.ParseIP(remote); ip != nil {
			if ip.To4() != nil {
				family = "ipv4"
			} else {
				family = "ipv6"
			}
		}
		log.Printf("[cross-e2e:discovery] provider=%s method=%s path_class=%s status=%d client_family=%s", provider, r.Method, e2eDiscoveryPathClass(r.URL.Path), observed.status, family)
	})
}

type e2eDiscoveryStatusWriter struct {
	http.ResponseWriter
	status int
}

func (w *e2eDiscoveryStatusWriter) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func e2eDiscoveryPathClass(path string) string {
	switch {
	case strings.HasPrefix(path, "/v1/identity-histories/"):
		return "identity_history"
	case strings.HasPrefix(path, "/v1/owner-authority-histories/"):
		return "owner_authority_history"
	case path == "/v1/signals":
		return "signal_exchange"
	default:
		return "other"
	}
}

func (d *e2eCrossDiscovery) writeConfig(path string, urls []string, targets map[string]string, sourceIP, witnessConfigPath string) error {
	encoded, err := json.Marshal(struct {
		URLs              []string          `json:"urls"`
		Targets           map[string]string `json:"targets"`
		CAPath            string            `json:"ca_path"`
		SourceIP          string            `json:"source_ip"`
		WitnessConfigPath string            `json:"witness_config_path"`
	}{urls, targets, d.caPath, sourceIP, witnessConfigPath})
	if err != nil {
		return err
	}
	return os.WriteFile(path, encoded, 0600)
}

func e2eCrossWitnessFromConfig(configPath string) (*identitywitness.Client, error) {
	data, err := os.ReadFile(configPath)
	if err != nil {
		return nil, err
	}
	var config struct {
		Targets           map[string]string `json:"targets"`
		CAPath            string            `json:"ca_path"`
		SourceIP          string            `json:"source_ip"`
		WitnessConfigPath string            `json:"witness_config_path"`
	}
	if err := json.Unmarshal(data, &config); err != nil || config.CAPath == "" || config.WitnessConfigPath == "" {
		return nil, errors.New("invalid isolated witness client configuration")
	}
	caPEM, err := os.ReadFile(config.CAPath)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		return nil, errors.New("isolated witness CA is invalid")
	}
	localIP := net.ParseIP(config.SourceIP)
	if localIP == nil || !localIP.IsLoopback() {
		return nil, errors.New("isolated witness source must be a loopback address")
	}
	transport := &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots}, DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
		if target := config.Targets[address]; target != "" {
			address = target
		}
		return (&net.Dialer{Timeout: 3 * time.Second, KeepAlive: 20 * time.Second, LocalAddr: &net.TCPAddr{IP: localIP}}).DialContext(ctx, network, address)
	}}
	client := &http.Client{Transport: transport, Timeout: 5 * time.Second}
	witnessJSON, err := os.ReadFile(config.WitnessConfigPath)
	if err != nil {
		return nil, err
	}
	return identitywitness.NewClientFromJSON(string(witnessJSON), client)
}

func (d *e2eCrossDiscovery) Close() {
	if d == nil {
		return
	}
	for _, server := range d.servers {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = server.Shutdown(ctx)
		cancel()
	}
	for _, listener := range d.listeners {
		_ = listener.Close()
	}
}

func e2eCrossFederationFromConfig(configPath string) (*discovery.FederationClient, error) {
	data, err := os.ReadFile(configPath)
	if err != nil {
		return nil, err
	}
	var config struct {
		URLs     []string          `json:"urls"`
		Targets  map[string]string `json:"targets"`
		CAPath   string            `json:"ca_path"`
		SourceIP string            `json:"source_ip"`
	}
	if err := json.Unmarshal(data, &config); err != nil || len(config.URLs) != 2 || config.CAPath == "" {
		return nil, errors.New("invalid isolated Discovery configuration")
	}
	caPEM, err := os.ReadFile(config.CAPath)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		return nil, errors.New("isolated Discovery CA is invalid")
	}
	localIP := net.ParseIP(config.SourceIP)
	if localIP == nil || !localIP.IsLoopback() {
		return nil, errors.New("isolated Discovery source must be a loopback address")
	}
	transport := &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots}, DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
		if target := config.Targets[address]; target != "" {
			address = target
		}
		return (&net.Dialer{Timeout: 3 * time.Second, KeepAlive: 20 * time.Second, LocalAddr: &net.TCPAddr{IP: localIP}}).DialContext(ctx, network, address)
	}}
	client := &http.Client{Transport: transport, Timeout: 5 * time.Second}
	return discovery.NewFederationClient(config.URLs, client)
}

// e2eDiagnosticSignalBroker adds bounded, identifier-free diagnostics around
// the real federated signaling broker. It never logs envelope contents,
// identity/node IDs, session IDs, signatures, SDP, or provider URLs.
type e2eDiagnosticSignalBroker struct {
	side            string
	inner           peertransport.SignalingBroker
	localIdentityID string
	localNodeID     string

	mu                 sync.Mutex
	lastLookupSummary  string
	lastLookupReported time.Time
	initExpectation    *signalingprotocol.Message
	lastRouteSummary   string
	lastRouteReported  time.Time
}

func (b *e2eDiagnosticSignalBroker) PublishPeerSignal(ctx context.Context, message signalingprotocol.Message, now time.Time) error {
	err := b.inner.PublishPeerSignal(ctx, message, now)
	if message.Kind == signalingprotocol.KindInit {
		b.mu.Lock()
		copy := message
		b.initExpectation = &copy
		b.mu.Unlock()
	}
	log.Printf("[cross-e2e:%s] signal publish kind=%s result=%s", b.side, safeSignalKind(message.Kind), diagnosticErrorCode(err))
	return err
}

func (b *e2eDiagnosticSignalBroker) LookupPeerSignals(ctx context.Context, targetNodeID string) ([]signalingprotocol.Message, error) {
	messages, err := b.inner.LookupPeerSignals(ctx, targetNodeID)
	if err == nil {
		b.reportLookup(messages, "ok")
	} else {
		b.reportLookup(messages, diagnosticErrorCode(err))
	}
	return messages, err
}

func (b *e2eDiagnosticSignalBroker) reportLookup(messages []signalingprotocol.Message, result string) {
	kinds := make(map[string]int)
	for _, message := range messages {
		kinds[safeSignalKind(message.Kind)]++
		if message.Kind == signalingprotocol.KindAccept {
			b.logAcceptMatch(message)
		} else if message.Kind == signalingprotocol.KindInit && b.localIdentityID != "" && b.localNodeID != "" {
			b.logRouteSummary("init", "targets-local-node="+strconv.FormatBool(message.TargetIdentityID == b.localIdentityID && message.TargetNodeID == b.localNodeID))
		}
	}
	keys := make([]string, 0, len(kinds))
	for kind := range kinds {
		keys = append(keys, kind)
	}
	sort.Strings(keys)
	var summary strings.Builder
	for i, kind := range keys {
		if i > 0 {
			summary.WriteByte(',')
		}
		summary.WriteString(kind)
		summary.WriteByte('=')
		summary.WriteString(strconv.Itoa(kinds[kind]))
	}
	kindSummary := summary.String()
	if kindSummary == "" {
		kindSummary = "none"
	}
	line := result + "/" + strconv.Itoa(len(messages)) + "/" + kindSummary
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now()
	if line == b.lastLookupSummary && now.Sub(b.lastLookupReported) < 10*time.Second {
		return
	}
	b.lastLookupSummary = line
	b.lastLookupReported = now
	log.Printf("[cross-e2e:%s] signal lookup node-target=local messages=%d kinds=%s result=%s", b.side, len(messages), kindSummary, result)
}

func (b *e2eDiagnosticSignalBroker) logAcceptMatch(message signalingprotocol.Message) {
	b.mu.Lock()
	expected := b.initExpectation
	b.mu.Unlock()
	if expected == nil {
		b.logRouteSummary("accept", "matches-published-init=false")
		return
	}
	sessionMatches := message.SessionID == expected.SessionID
	routingMatches := message.SourceIdentityID == expected.TargetIdentityID && message.SourceNodeID == expected.TargetNodeID &&
		message.TargetIdentityID == expected.SourceIdentityID && message.TargetNodeID == expected.SourceNodeID
	b.logRouteSummary("accept", "matches-published-init-session="+strconv.FormatBool(sessionMatches)+" matches-published-init-route="+strconv.FormatBool(routingMatches))
}

func (b *e2eDiagnosticSignalBroker) logRouteSummary(kind, details string) {
	line := kind + "/" + details
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now()
	if line == b.lastRouteSummary && now.Sub(b.lastRouteReported) < 10*time.Second {
		return
	}
	b.lastRouteSummary = line
	b.lastRouteReported = now
	log.Printf("[cross-e2e:%s] signal observed kind=%s %s", b.side, kind, details)
}

func safeSignalKind(kind signalingprotocol.Kind) string {
	switch kind {
	case signalingprotocol.KindInit, signalingprotocol.KindAccept, signalingprotocol.KindOffer, signalingprotocol.KindAnswer, signalingprotocol.KindCancel:
		return string(kind)
	default:
		return "other"
	}
}

func diagnosticErrorCode(err error) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, discovery.ErrSignalPublishIncomplete):
		return "provider_quorum_missing"
	case errors.Is(err, discovery.ErrSignalLookupUnavailable):
		return "providers_unavailable"
	case errors.Is(err, discovery.ErrSignalProvidersDisagree):
		return "providers_disagree"
	default:
		return "failed"
	}
}

type e2eDiagnosticSignalReplay struct {
	side  string
	inner nodeidentity.PeerSignalReplayConsumer
}

type e2eDiagnosticPeerReplay struct {
	side  string
	inner nodeidentity.PeerReplayConsumer
}

func (r e2eDiagnosticPeerReplay) Consume(hello peerprotocol.Hello, resolve peerprotocol.IdentityResolver, now time.Time) error {
	traced := func(identityID, headHash string, at time.Time) (authority.IdentityState, error) {
		state, err := resolve(identityID, headHash, at)
		stage := "fresh"
		switch {
		case err != nil:
			stage = diagnosticPeerErrorCode(err)
		case state.IdentityID != identityID:
			stage = "identity_mismatch"
		case headHash != "" && state.HeadHash != headHash:
			stage = "historical_head_mismatch"
		case state.Frozen:
			stage = "frozen"
		case state.VerifiedAt.IsZero() || at.Before(state.VerifiedAt):
			stage = "verification_time_invalid"
		case state.FreshUntil.IsZero() || !at.Before(state.FreshUntil):
			stage = "freshness_expired"
		}
		log.Printf("[cross-e2e:%s] peer hello identity check result=%s head_pinned=%t", r.side, stage, headHash != "")
		return state, err
	}
	err := r.inner.Consume(hello, traced, now)
	log.Printf("[cross-e2e:%s] peer replay consume result=%s", r.side, diagnosticPeerErrorCode(err))
	return err
}

func (r e2eDiagnosticSignalReplay) Consume(message signalingprotocol.Message, resolve signalingprotocol.IdentityResolver, now time.Time) error {
	checked := 0
	traced := func(identityID, headHash string, at time.Time) (signalingprotocol.IdentityState, error) {
		checked++
		stage := "other"
		switch {
		case identityID == message.SourceIdentityID && headHash != "":
			stage = "source_historical"
		case identityID == message.SourceIdentityID:
			stage = "source_current"
		case identityID == message.TargetIdentityID:
			stage = "target_current"
		}
		state, err := resolve(identityID, headHash, at)
		log.Printf("[cross-e2e:%s] signal freshness stage=%s result=%s", r.side, stage, diagnosticIdentityResolution(state, identityID, headHash, at, err))
		return state, err
	}
	err := r.inner.Consume(message, traced, now)
	code := "accepted"
	switch {
	case err == nil:
	case errors.Is(err, signalingprotocol.ErrReplay):
		code = "replay"
	case errors.Is(err, signalingprotocol.ErrStale):
		code = "stale"
	case errors.Is(err, signalingprotocol.ErrDenied):
		code = "denied"
	case errors.Is(err, signalingprotocol.ErrInvalid):
		code = "invalid"
	case errors.Is(err, signalingprotocol.ErrReplayCapacity):
		code = "replay_capacity"
	default:
		code = diagnosticErrorCode(err)
	}
	issued, _ := time.Parse(time.RFC3339, message.IssuedAt)
	expires, _ := time.Parse(time.RFC3339, message.ExpiresAt)
	remaining := int64(expires.Sub(now).Seconds())
	if expires.IsZero() {
		remaining = -1
	}
	log.Printf("[cross-e2e:%s] signal consume kind=%s result=%s resolutions=%d age_seconds=%d ttl_remaining_seconds=%d", r.side, safeSignalKind(message.Kind), code, checked, int64(now.Sub(issued).Seconds()), remaining)
	return err
}

func diagnosticIdentityResolution(state signalingprotocol.IdentityState, expectedIdentity, expectedHead string, now time.Time, err error) string {
	switch {
	case err != nil:
		if errors.Is(err, authority.ErrFrozenIdentity) {
			return "frozen"
		}
		if errors.Is(err, authority.ErrStaleIdentity) {
			return "identity_unavailable_or_stale"
		}
		return "resolve_failed"
	case state.IdentityID != expectedIdentity:
		return "identity_mismatch"
	case state.Frozen:
		return "frozen"
	case state.VerifiedAt.IsZero():
		return "missing_verified_at"
	case now.Before(state.VerifiedAt):
		return "verified_in_future"
	case state.FreshUntil.IsZero() || !now.Before(state.FreshUntil):
		return "freshness_expired"
	case expectedHead != "" && state.HeadHash != expectedHead:
		return "head_mismatch"
	default:
		return "fresh"
	}
}

type e2eDiagnosticPeerSessions struct {
	*peerapi.SessionManagerSlot
	side string
}

type e2eDiagnosticSignalingTransport struct {
	side  string
	inner peerapi.SignalingTransport
}

type e2eDiagnosticPeerSession struct {
	peerapi.PeerSession
	side string
}

func (s e2eDiagnosticPeerSession) ReceiveAuthorizedCommand(ctx context.Context, resolve peerprotocol.IdentityResolver, authorizer peerprotocol.CommandAuthorizer, replay peertransport.PeerCommandReplayConsumer, identityID, nodeID string) (peerprotocol.Command, error) {
	command, err := s.PeerSession.ReceiveAuthorizedCommand(ctx, resolve, authorizer, replay, identityID, nodeID)
	if err != nil {
		log.Printf("[cross-e2e:%s] peer command receive result=failed code=%s", s.side, diagnosticPeerErrorCode(err))
	} else {
		operation := "other"
		var payload struct {
			Operation string `json:"operation"`
		}
		if json.Unmarshal(command.Payload, &payload) == nil {
			switch payload.Operation {
			case "replica.session-key-epochs", "replica.session-key-envelope", "replica.head", "replica.snapshot", "replica.manifest", "replica.ciphertext-range":
				operation = strings.TrimPrefix(payload.Operation, "replica.")
			}
		}
		log.Printf("[cross-e2e:%s] peer command receive result=accepted operation=%s", s.side, operation)
	}
	return command, err
}

func (s e2eDiagnosticPeerSession) Send(ctx context.Context, data []byte) error {
	err := s.PeerSession.Send(ctx, data)
	if err != nil {
		log.Printf("[cross-e2e:%s] peer frame send result=failed code=%s", s.side, diagnosticPeerErrorCode(err))
	} else {
		log.Printf("[cross-e2e:%s] peer frame send result=ok bytes=%d", s.side, len(data))
	}
	return err
}

func (s e2eDiagnosticPeerSession) MonitorConnection(ctx context.Context, grace time.Duration) error {
	lifecycle, ok := s.PeerSession.(interface {
		MonitorConnection(context.Context, time.Duration) error
	})
	if !ok {
		return nil
	}
	err := lifecycle.MonitorConnection(ctx, grace)
	if err != nil {
		log.Printf("[cross-e2e:%s] peer connection monitor result=closed code=%s", s.side, diagnosticPeerErrorCode(err))
	}
	return err
}

func (t e2eDiagnosticSignalingTransport) Dial(ctx context.Context, identityID, nodeID string) (peerapi.PeerSession, error) {
	started := time.Now()
	peer, err := t.inner.Dial(ctx, identityID, nodeID)
	result := "ok"
	if err != nil {
		result = "failed"
	}
	log.Printf("[cross-e2e:%s] transport dial elapsed=%s result=%s stage=%s code=%s", t.side, time.Since(started).Round(time.Millisecond), result, diagnosticConnectStage(err), diagnosticPeerErrorCode(err))
	if err == nil && peer != nil {
		peer = e2eDiagnosticPeerSession{PeerSession: peer, side: t.side}
	}
	return peer, err
}

func (t e2eDiagnosticSignalingTransport) Accept(ctx context.Context) (peerapi.PeerSession, error) {
	started := time.Now()
	peer, err := t.inner.Accept(ctx)
	result := "ok"
	if err != nil {
		result = "failed"
	}
	log.Printf("[cross-e2e:%s] transport accept elapsed=%s result=%s stage=%s code=%s", t.side, time.Since(started).Round(time.Millisecond), result, diagnosticConnectStage(err), diagnosticPeerErrorCode(err))
	if err == nil && peer != nil {
		peer = e2eDiagnosticPeerSession{PeerSession: peer, side: t.side}
	}
	return peer, err
}

func (s *e2eDiagnosticPeerSessions) Connect(ctx context.Context, identityID, nodeID string) error {
	started := time.Now()
	err := s.SessionManagerSlot.Connect(ctx, identityID, nodeID)
	stage := diagnosticConnectStage(err)
	result := "ok"
	if err != nil {
		result = "failed"
	}
	log.Printf("[cross-e2e:%s] connect elapsed=%s result=%s stage=%s code=%s", s.side, time.Since(started).Round(time.Millisecond), result, stage, diagnosticPeerErrorCode(err))
	return err
}

func (s *e2eDiagnosticPeerSessions) ImportReplicaFromPeer(
	ctx context.Context,
	nodeID string,
	scope peerapi.RequestScope,
	leases *lease.Store,
	store *replication.Store,
	acceptanceSigner peerapi.ReplicaAcceptanceSigner,
	checkpointSigner replication.ReplicaCheckpointSigner,
	archiveID, snapshotID, leaseID string,
) (peerapi.ReplicaImportResult, error) {
	result, err := s.SessionManagerSlot.ImportReplicaFromPeer(ctx, nodeID, scope, leases, store, acceptanceSigner, checkpointSigner, archiveID, snapshotID, leaseID)
	log.Printf("[cross-e2e:%s] replica import result=%s stage=%s code=%s", s.side, map[bool]string{true: "failed", false: "ok"}[err != nil], diagnosticReplicaImportStage(err), diagnosticPeerErrorCode(err))
	return result, err
}

func diagnosticReplicaImportStage(err error) string {
	if err == nil {
		return "complete"
	}
	message := err.Error()
	for _, stage := range []struct{ marker, name string }{
		{"accepting replica offer", "accept_offer"},
		{"reading replica snapshot", "read_snapshot"},
		{"validating replica key epoch", "validate_key_epoch"},
		{"reading replica manifest", "read_manifest"},
		{"checking replica object readback", "object_readback"},
		{"reading replica transfer offset", "transfer_offset"},
		{"validating replica transfer offset", "validate_offset"},
		{"requesting replica ciphertext range", "request_ciphertext_range"},
		{"reading replica ciphertext range", "read_ciphertext_range"},
		{"closing replica ciphertext range", "close_ciphertext_range"},
		{"persisting replica ciphertext chunk", "persist_chunk"},
		{"validating replica checkpoint offset", "validate_checkpoint"},
		{"importing replica ciphertext: importing replica object", "import_object"},
		{"forwarding replica checkpoint", "forward_checkpoint"},
		{"finalizing replica import", "finalize"},
		{"verifying replica readback", "readback"},
		{"reading final replica lease", "final_lease"},
		{"importing replica ciphertext", "import_ciphertext"},
	} {
		if strings.Contains(message, stage.marker) {
			return stage.name
		}
	}
	return "unspecified"
}

func (s *e2eDiagnosticPeerSessions) SessionDEKEnvelope(ctx context.Context, nodeID string, scope peerapi.RequestScope, snapshot archivesnapshot.Snapshot, keyEpoch uint64, recipientPublicKey []byte) (cryptoarchive.SessionDEKEnvelope, error) {
	envelope, err := s.SessionManagerSlot.SessionDEKEnvelope(ctx, nodeID, scope, snapshot, keyEpoch, recipientPublicKey)
	code := "ok"
	if err != nil {
		var remote peerapi.RemoteError
		if errors.As(err, &remote) {
			switch remote.Code {
			case "permission_denied", "request_invalid", "not_found", "unavailable":
				code = remote.Code
			default:
				code = "invalid_remote_code"
			}
		} else {
			code = diagnosticPeerErrorCode(err)
		}
	}
	log.Printf("[cross-e2e:%s] peer command operation=session_key_envelope result=%s code=%s", s.side, map[bool]string{true: "failed", false: "ok"}[err != nil], code)
	return envelope, err
}

func diagnosticPeerErrorCode(err error) string {
	switch {
	case err == nil:
		return "ok"
	case remotePeerErrorCode(err) != "":
		// Remote errors intentionally carry only the protocol's bounded public
		// code. Recording that code in this isolated fixture distinguishes a
		// capability rejection from transport/session failures without logging
		// request payloads, credentials, or filesystem details.
		return "remote_" + remotePeerErrorCode(err)
	case errors.Is(err, signalingprotocol.ErrStale):
		return "signal_stale"
	case errors.Is(err, signalingprotocol.ErrDenied):
		return "signal_denied"
	case errors.Is(err, signalingprotocol.ErrInvalid):
		return "signal_invalid"
	case errors.Is(err, peerprotocol.ErrStale), errors.Is(err, authority.ErrStaleIdentity):
		return "identity_stale"
	case errors.Is(err, peerprotocol.ErrDenied), errors.Is(err, authority.ErrFrozenIdentity):
		return "identity_denied_or_frozen"
	case errors.Is(err, peertransport.ErrMessageRejected):
		return "handshake_frame_rejected"
	case errors.Is(err, peertransport.ErrChannelClosed):
		return "channel_closed"
	case errors.Is(err, peertransport.ErrSignalTimeout), errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	default:
		return "other_failure"
	}
}

func remotePeerErrorCode(err error) string {
	var remote peerapi.RemoteError
	if !errors.As(err, &remote) {
		return ""
	}
	switch remote.Code {
	case "permission_denied", "request_invalid", "not_found", "unavailable":
		return remote.Code
	default:
		return "invalid_remote_code"
	}
}

func diagnosticConnectStage(err error) string {
	if err == nil {
		return "complete"
	}
	if errors.Is(err, peerapi.ErrPeerAlreadyConnected) {
		return "peer_already_connected"
	}
	message := err.Error()
	for _, stage := range []struct{ marker, name string }{
		{"refreshing responder identity head", "refresh_responder_head"},
		{"signing time", "sign_peer_time"},
		{"signing source historical state", "sign_peer_source_history"},
		{"signing source current state", "sign_peer_source_current"},
		{"signing target current state", "sign_peer_target_current"},
		{"creating responder signaling key", "create_responder_signal_key"},
		{"constructing peer accept", "construct_accept"},
		{"signing peer accept", "sign_accept"},
		{"validating peer accept", "validate_accept"},
		{"publishing peer accept", "publish_accept"},
		{"deriving peer session key", "derive_session_key"},
		{"validating peer offer", "validate_offer"},
		{"opening peer offer payload", "open_offer"},
		{"creating responder peer connection", "create_responder_peer"},
		{"constructing peer answer", "construct_answer"},
		{"sealing peer answer", "seal_answer"},
		{"signing peer answer", "sign_answer"},
		{"peer authorization configuration", "peer_authorization_configuration"},
		{"peer authorization local identity resolution", "peer_authorization_local_identity"},
		{"peer authorization local node delegation", "peer_authorization_local_node"},
		{"peer authorization target identity resolution", "peer_authorization_target_identity"},
		{"peer authorization target node delegation", "peer_authorization_target_node"},
		{"peer authorization owner authority resolution", "peer_authorization_owner_authority"},
		{"peer authorization capability absent", "peer_authorization_capability"},
		{"waiting for peer accept", "await_accept"},
		{"waiting for peer answer", "await_answer"},
		{"waiting for peer init", "await_init"},
		{"waiting for peer offer", "await_offer"},
		{"authorizing peer init", "authorize_peer_init"},
		{"authorizing peer offer", "authorize_peer_offer"},
		{"building SDP answer", "build_sdp_answer"},
		{"publishing encrypted answer", "publish_answer"},
		{"waiting for ICE/DTLS connection", "ice_dtls"},
		{"receiving negotiated data channels", "receive_data_channels"},
		{"authenticating responder data channel", "authenticate_responder"},
	} {
		if strings.Contains(message, stage.marker) {
			return stage.name
		}
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "deadline"
	}
	if errors.Is(err, context.Canceled) {
		return "canceled"
	}
	return "signaling_or_handshake"
}

type e2eCrossArchiveService struct {
	catalog    *archivecatalog.Store
	archive    e2ePlaybackArchive
	dek        []byte
	replicas   *replication.Store
	authorizer lease.Authorizer
	leases     *lease.Store
}

func newE2ECrossArchiveService() (*e2eCrossArchiveService, error) {
	archive, err := buildE2EPlaybackArchive(e2eCrossArchiveID, bytes.Repeat([]byte{0x39}, 32))
	if err != nil {
		return nil, err
	}
	return &e2eCrossArchiveService{archive: archive, dek: bytes.Repeat([]byte{0x39}, 32)}, nil
}
func (s *e2eCrossArchiveService) Head(_ context.Context, archiveID string) (archivesnapshot.Snapshot, error) {
	if archiveID != e2eCrossArchiveID {
		return archivesnapshot.Snapshot{}, errors.New("fixture archive not found")
	}
	return s.archive.snapshot, nil
}
func (s *e2eCrossArchiveService) Snapshot(_ context.Context, archiveID, snapshotID string) (archivesnapshot.Snapshot, error) {
	if archiveID != e2eCrossArchiveID || snapshotID != s.archive.snapshot.SnapshotID {
		return archivesnapshot.Snapshot{}, errors.New("fixture snapshot not found")
	}
	return s.archive.snapshot, nil
}
func (s *e2eCrossArchiveService) LoadBundle(snapshot archivesnapshot.Snapshot, epoch uint64) (replication.Bundle, error) {
	if snapshot.SnapshotID != s.archive.snapshot.SnapshotID || epoch == 0 {
		return replication.Bundle{}, errors.New("fixture bundle not found")
	}
	if s.replicas != nil {
		if bundle, err := s.replicas.LoadBundle(snapshot, epoch); err == nil {
			return bundle, nil
		} else if epoch != 1 {
			return replication.Bundle{}, err
		}
	}
	if epoch != 1 {
		return replication.Bundle{}, errors.New("fixture bundle not found")
	}
	return replication.BundleFromPublicReplicaManifest(snapshot, s.archive.manifest)
}
func (s *e2eCrossArchiveService) OpenCiphertextRangeForPeer(ctx context.Context, snapshot archivesnapshot.Snapshot, bundle replication.Bundle, auth replication.Authorization, action, objectID string, offset, length int64) (io.ReadCloser, error) {
	if ctx == nil || ctx.Err() != nil || (action != "archive.view" && action != "archive.replicate") || auth.Verifier == nil || snapshot.SnapshotID != s.archive.snapshot.SnapshotID || bundle.SnapshotID != snapshot.SnapshotID || offset < 0 || length < 0 {
		return nil, peerapi.ErrInvalidRequest
	}
	if err := auth.Verifier.Authorize(ctx, auth.SubjectID, snapshot.Content.ArchiveID, snapshot.SnapshotID, action, auth.Actor, auth.Chain, time.Now().UTC()); err != nil {
		return nil, peerapi.ErrRemoteFailure
	}
	if bundle.KeyEpoch != "1" && s.replicas != nil {
		return s.replicas.OpenCiphertextRangeForPeer(ctx, snapshot, bundle, auth, action, objectID, offset, length)
	}
	data, ok := s.archive.ciphertext[objectID]
	if !ok || offset > int64(len(data)) || length > int64(len(data))-offset {
		return nil, peerapi.ErrInvalidRequest
	}
	return io.NopCloser(bytes.NewReader(data[offset : offset+length])), nil
}
func (s *e2eCrossArchiveService) KeyEpochs(snapshot archivesnapshot.Snapshot) ([]uint64, error) {
	if snapshot.SnapshotID != s.archive.snapshot.SnapshotID {
		return nil, errors.New("fixture snapshot not found")
	}
	if s.replicas == nil {
		return []uint64{1}, nil
	}
	epochs, err := s.replicas.KeyEpochs(snapshot)
	if err != nil {
		return nil, err
	}
	for _, epoch := range epochs {
		if epoch == 1 {
			return epochs, nil
		}
	}
	return append(epochs, 1), nil
}

// LoadKeyEnvelope exposes only the immutable, signed recovery envelope stored
// with the imported ciphertext fixture. The peer API still validates the
// current identity history and envelope signature before advertising an epoch;
// this wrapper never unwraps or returns a plaintext DEK.
func (s *e2eCrossArchiveService) LoadKeyEnvelope(snapshot archivesnapshot.Snapshot, keyEpoch uint64, recipientKeyID string) (cryptoarchive.KeyEnvelope, error) {
	if s == nil || s.replicas == nil {
		return cryptoarchive.KeyEnvelope{}, replication.ErrObjectUnavailable
	}
	return s.replicas.LoadKeyEnvelope(snapshot, keyEpoch, recipientKeyID)
}
func (s *e2eCrossArchiveService) HasSessionDEK(snapshot archivesnapshot.Snapshot, epoch uint64) bool {
	return snapshot.SnapshotID == s.archive.snapshot.SnapshotID && epoch == 1
}
func (s *e2eCrossArchiveService) SealSessionDEK(snapshot archivesnapshot.Snapshot, epoch uint64, recipient []byte, binding cryptoarchive.SessionDEKBinding) (cryptoarchive.SessionDEKEnvelope, error) {
	if !s.HasSessionDEK(snapshot, epoch) {
		log.Printf("[cross-e2e] session DEK seal result=failed code=key_unavailable")
		return cryptoarchive.SessionDEKEnvelope{}, errors.New("fixture key unavailable")
	}
	envelope, err := cryptoarchive.SealSessionDEK(s.dek, recipient, binding)
	if err != nil {
		log.Printf("[cross-e2e] session DEK seal result=failed code=crypto_invalid")
	} else {
		log.Printf("[cross-e2e] session DEK seal result=ok")
	}
	return envelope, err
}

func newE2ECrossPeerSlot(side string, identity *globalidentity.Store, registry *globalidentity.HistoryRegistry, authorities *authority.Store, node *nodeidentity.Store, federation *discovery.FederationClient, witness identitywitness.FreshnessVerifier, archive *e2eCrossArchiveService) (*e2eDiagnosticPeerSessions, error) {
	if identity == nil || registry == nil || authorities == nil || node == nil || federation == nil || witness == nil || archive == nil {
		return nil, peerapi.ErrSessionNetworkingUnavailable
	}
	resolveAuthority := authority.IdentityStateResolverFromFederated(identity, authority.NewFederatedIdentityResolver(registry, federation, witness))
	resolvePeer := peerprotocol.IdentityResolver(resolveAuthority)
	resolveSignal := func(id, head string, at time.Time) (signalingprotocol.IdentityState, error) {
		state, err := resolveAuthority(id, head, at)
		if err != nil {
			return signalingprotocol.IdentityState{}, err
		}
		return signalingprotocol.IdentityState{IdentityID: state.IdentityID, HeadHash: state.HeadHash, Frozen: state.Frozen, VerifiedAt: state.VerifiedAt, FreshUntil: state.FreshUntil, CurrentKeys: state.CurrentKeys}, nil
	}
	slot, err := peerapi.NewSessionManagerSlot(func(ctx context.Context) (*peerapi.SessionManager, error) {
		if ctx == nil {
			return nil, peerapi.ErrSessionNetworkingUnavailable
		}
		local, initialized, err := identity.Snapshot()
		if err != nil || !initialized || local.Frozen {
			return nil, peerapi.ErrSessionNetworkingUnavailable
		}
		info, err := node.Info()
		if err != nil {
			return nil, peerapi.ErrSessionNetworkingUnavailable
		}
		state, err := resolveAuthority(local.IdentityID, "", time.Now().UTC())
		if err != nil || state.Frozen || state.HeadHash == "" || !crossIdentityHasNode(state, info.NodeID) {
			return nil, peerapi.ErrSessionNetworkingUnavailable
		}
		service := &peerapi.Service{Catalog: archive, Ciphertexts: archive, SessionKeys: archive, Leases: archive.leases, Authorizer: lease.FederatedAuthority{Store: authorities, Federation: federation, Witness: witness, Resolve: resolveAuthority}, IdentityID: local.IdentityID, NodeID: info.NodeID, Resolve: resolvePeer, Signer: node, Replay: nodeidentity.PeerCommandReplayConsumer{NodeStore: node}}
		if archive.catalog != nil {
			service.Catalog = archive.catalog
			service.ReplicaSnapshots = archive.replicas
			service.Ciphertexts = archive.replicas
			service.SessionKeys = peerapi.NewStoredSessionKeys(archive.replicas, node, info.NodeID)
		}
		service.Diagnostic = func(operation, stage, code string) {
			log.Printf("[cross-e2e:%s] peer command failure operation=%s stage=%s code=%s", side, operation, stage, code)
		}
		transport := peerapi.SignalingTransport{ResolveOptions: func() (peertransport.SignalingOptions, error) {
			at := time.Now().UTC()
			current, err := resolveAuthority(local.IdentityID, "", at)
			if err != nil || current.Frozen || !crossIdentityHasNode(current, info.NodeID) {
				return peertransport.SignalingOptions{}, peerapi.ErrSessionNetworkingUnavailable
			}
			ice, err := browserICE(info.NodeID, at)
			if err != nil {
				return peertransport.SignalingOptions{}, peerapi.ErrSessionNetworkingUnavailable
			}
			return peertransport.SignalingOptions{
				Broker: &e2eDiagnosticSignalBroker{side: side, inner: federation, localIdentityID: local.IdentityID, localNodeID: info.NodeID}, SignalSigner: node, SignalReplay: e2eDiagnosticSignalReplay{side: side, inner: nodeidentity.PeerSignalReplayConsumer{NodeStore: node}}, SignalIdentityResolver: resolveSignal,
				HelloSigner: node, PeerIdentityResolver: e2eDiagnosticPeerResolver(side, resolvePeer), PeerReplay: e2eDiagnosticPeerReplay{side: side, inner: nodeidentity.PeerReplayConsumer{NodeStore: node}},
				IdentityID: local.IdentityID, IdentityHead: current.HeadHash, NodeID: info.NodeID, ICE: ice,
				AuthorizePeer: func(targetIdentityID, targetNodeID string, checkAt time.Time) error {
					return e2eAuthorizePeer(local.IdentityID, info.NodeID, targetIdentityID, targetNodeID, resolveAuthority, authorities, checkAt)
				},
			}, nil
		}}
		return peerapi.NewSessionManager(e2eDiagnosticSignalingTransport{side: side, inner: transport}, service)
	})
	if err != nil {
		return nil, err
	}
	// The browser backend hosts Control Plane directly rather than through
	// Runtime Host, so arm the slot here exactly as the production Host does.
	// It remains unavailable until a valid identity and delegated Node exist.
	if err := slot.Start(context.Background()); err != nil {
		_ = slot.Close()
		return nil, err
	}
	return &e2eDiagnosticPeerSessions{SessionManagerSlot: slot, side: side}, nil
}

func e2eDiagnosticPeerResolver(side string, inner peerprotocol.IdentityResolver) peerprotocol.IdentityResolver {
	return func(identityID, headHash string, now time.Time) (authority.IdentityState, error) {
		state, err := inner(identityID, headHash, now)
		code := "fresh"
		switch {
		case err == nil && state.Frozen:
			code = "frozen"
		case errors.Is(err, authority.ErrStaleIdentity):
			code = "stale_or_unavailable"
		case errors.Is(err, authority.ErrFrozenIdentity):
			code = "frozen"
		case err != nil:
			code = "resolve_failed"
		case state.IdentityID == "" || state.HeadHash == "":
			code = "identity_state_missing"
		case !state.VerifiedAt.IsZero() && now.Before(state.VerifiedAt):
			code = "verification_time_future"
		case state.FreshUntil.IsZero() || !now.Before(state.FreshUntil):
			code = "freshness_expired"
		}
		log.Printf("[cross-e2e:%s] peer identity resolve result=%s", side, code)
		return state, err
	}
}

func crossIdentityHasNode(state authority.IdentityState, nodeID string) bool {
	key := ed25519.PublicKey(state.CurrentKeys[authority.PrincipalNode+":"+nodeID])
	derived, err := identityprotocol.NodeID(key)
	return err == nil && derived == nodeID
}

func e2eAuthorizePeer(localIdentityID, localNodeID, targetIdentityID, targetNodeID string, resolve authority.AuthorityIdentityResolver, store *authority.Store, now time.Time) error {
	if resolve == nil || store == nil || now.IsZero() {
		return fmt.Errorf("peer authorization configuration: %w", peerprotocol.ErrCommandDenied)
	}
	local, err := resolve(localIdentityID, "", now)
	if err != nil {
		return fmt.Errorf("peer authorization local identity resolution: %w", peerprotocol.ErrCommandDenied)
	}
	if !crossIdentityHasNode(local, localNodeID) {
		return fmt.Errorf("peer authorization local node delegation: %w", peerprotocol.ErrCommandDenied)
	}
	target, err := resolve(targetIdentityID, "", now)
	if err != nil {
		return fmt.Errorf("peer authorization target identity resolution: %w", peerprotocol.ErrCommandDenied)
	}
	if !crossIdentityHasNode(target, targetNodeID) {
		return fmt.Errorf("peer authorization target node delegation: %w", peerprotocol.ErrCommandDenied)
	}
	if targetIdentityID == localIdentityID {
		return nil
	}
	subjects, err := store.List(resolve, now)
	if err != nil {
		return fmt.Errorf("peer authorization owner authority resolution: %w", peerprotocol.ErrCommandDenied)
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
				if store.AuthorizeChain(subject.Subject.ID, chain, resolve, now, audience, grant.ArchiveID, grant.SnapshotID, action) == nil {
					return nil
				}
			}
		}
	}
	return fmt.Errorf("peer authorization capability absent: %w", peerprotocol.ErrCommandDenied)
}

func e2eCrossIdentityConfigPath(root string) string {
	return filepath.Join(root, "cross-identity-discovery", "client.json")
}
