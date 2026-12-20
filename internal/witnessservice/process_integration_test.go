package witnessservice

import (
	"context"
	"crypto/ed25519"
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
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/discovery"
	"github.com/integrated-recorder/core/internal/globalidentity"
	"github.com/integrated-recorder/core/internal/identitywitness"
)

// The client sees five pinned TLS origins. Only the dialer maps those
// origins to loopback. This tests process boundaries, not independent WANs.
func TestDirectoryAndWitnessProcessRecovery(t *testing.T) {
	if testing.Short() {
		t.Skip("builds and restarts five HTTPS services")
	}
	bin := t.TempDir()
	build := exec.CommandContext(t.Context(), "go", "build", "-o", bin+string(os.PathSeparator), "../../cmd/discovery-directory", "../../cmd/identity-witness")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build: %v %s", err, out)
	}

	roots := x509.NewCertPool()
	addrs := map[string]string{}
	transport := &http.Transport{
		TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12},
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			host, _, err := net.SplitHostPort(addr)
			if err != nil || addrs[host] == "" {
				return nil, errors.New("unknown test origin")
			}
			return (&net.Dialer{}).DialContext(ctx, network, addrs[host])
		},
	}
	t.Cleanup(transport.CloseIdleConnections)
	httpClient := &http.Client{Transport: transport, Timeout: 3 * time.Second}
	const directoryCount = 2
	var processes [directoryCount + 3]*testDirectoryProcess
	witnesses := processes[directoryCount:]
	var reservations [len(processes)]net.Listener
	var urls []string
	var keys []identitywitness.WitnessKey
	var endpoints []identitywitness.Endpoint
	for i := range processes {
		root := t.TempDir()
		state := filepath.Join(root, "data")
		if err := os.Mkdir(state, 0700); err != nil {
			t.Fatal(err)
		}
		host := fmt.Sprintf("service-%d.example.test", i)
		// The Linux CLI can use distinct loopback IP SANs without overriding
		// DNS or installing anything in the runner's system trust store.
		ip := "127.0.0.1"
		if runtime.GOOS == "linux" && i >= directoryCount {
			ip = fmt.Sprintf("127.0.0.%d", i+1)
		}
		cert, err := testWitnessTLSCertificate(host, net.ParseIP(ip))
		if err != nil {
			t.Fatal(err)
		}
		roots.AddCert(cert.Leaf)
		private, err := x509.MarshalPKCS8PrivateKey(cert.PrivateKey)
		if err != nil {
			t.Fatal(err)
		}
		for name, block := range map[string]pem.Block{"tls.crt": {Type: "CERTIFICATE", Bytes: cert.Certificate[0]}, "tls.key": {Type: "PRIVATE KEY", Bytes: private}} {
			if err := os.WriteFile(filepath.Join(root, name), pem.EncodeToMemory(&block), 0600); err != nil {
				t.Fatal(err)
			}
		}
		listener, err := net.Listen("tcp4", ip+":0")
		if err != nil {
			t.Fatal(err)
		}
		addr := listener.Addr().String()
		reservations[i] = listener
		t.Cleanup(func() { _ = listener.Close() })
		addrs[host] = addr
		p := &testDirectoryProcess{url: "https://" + host, root: root}
		processes[i] = p
		if i < directoryCount {
			p.exe = filepath.Join(bin, "discovery-directory")
			p.env = []string{
				"IR_DISCOVERY_LISTEN_ADDR=" + addr, "IR_DISCOVERY_DATA_DIR=" + state,
				"IR_DISCOVERY_TLS_CERT=" + root + "/tls.crt", "IR_DISCOVERY_TLS_KEY=" + root + "/tls.key",
			}
			urls = append(urls, p.url)
		} else {
			p.exe = filepath.Join(bin, "identity-witness")
			key := filepath.Join(root, "sign.pem")
			generate := exec.CommandContext(t.Context(), p.exe, "--generate-key", "--signing-key", key)
			generate.Env = []string{}
			out, err := generate.Output()
			if err != nil {
				t.Fatal(err)
			}
			line, _, _ := strings.Cut(string(out), "\n")
			public, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(line, "public_key="))
			if err != nil {
				t.Fatal(err)
			}
			id, err := identitywitness.KeyID(ed25519.PublicKey(public))
			if err != nil {
				t.Fatal(err)
			}
			keys = append(keys, identitywitness.WitnessKey{ID: id, PublicKey: public})
			endpoints = append(endpoints, identitywitness.Endpoint{URL: p.url, WitnessID: id})
			p.env = []string{
				"IR_WITNESS_LISTEN=" + addr, "IR_WITNESS_DATA_DIR=" + state, "IR_WITNESS_SIGNING_KEY=" + key,
				"IR_WITNESS_TLS_CERT=" + root + "/tls.crt", "IR_WITNESS_TLS_KEY=" + root + "/tls.key",
			}
		}
		t.Cleanup(func() { p.stop(t) })
	}
	for i, p := range processes {
		if err := reservations[i].Close(); err != nil {
			t.Fatal(err)
		}
		p.start(t, httpClient)
	}
	mirrors, err := discovery.NewFederationClient(urls, httpClient)
	if err != nil {
		t.Fatal(err)
	}
	trust, err := identitywitness.NewTrustSet(keys, 2)
	if err != nil {
		t.Fatal(err)
	}
	client, err := identitywitness.NewClient(trust, endpoints, httpClient)
	if err != nil {
		t.Fatal(err)
	}
	genesis, next, _, subject := testIdentityHistory(t, 0x61, 0x71, time.Now().UTC().Truncate(time.Second))
	publish := func(bundle globalidentity.HistoryBundle, expectedWrites int) error {
		summary, err := globalidentity.SummarizeHistoryBundle(bundle)
		if err != nil {
			t.Fatal(err)
		}
		body, err := json.Marshal(bundle)
		if err != nil {
			t.Fatal(err)
		}
		statuses, err := client.PublishHistory(t.Context(), identitywitness.GlobalIdentity, subject, summary.Sequence, summary.HeadHash, body, time.Now().UTC())
		writes := 0
		for _, status := range statuses {
			if status.Success {
				writes++
			}
		}
		if writes != expectedWrites {
			t.Fatalf("successful witness writes=%d, want %d: %v", writes, expectedWrites, err)
		}
		return err
	}
	lookup := func(bundle globalidentity.HistoryBundle) error {
		summary, err := globalidentity.SummarizeHistoryBundle(bundle)
		if err != nil {
			t.Fatal(err)
		}
		return client.VerifyFreshness(t.Context(), identitywitness.GlobalIdentity, subject, summary.Sequence, summary.HeadHash, time.Now().UTC())
	}
	for _, bundle := range []globalidentity.HistoryBundle{genesis, next} {
		if _, err := mirrors.PublishIdentityHistory(t.Context(), bundle, time.Now().UTC()); err != nil {
			t.Fatal(err)
		}
	}
	if err := publish(genesis, 3); err != nil {
		t.Fatal(err)
	}
	witnesses[1].stop(t)
	witnesses[2].stop(t)
	inventory := func() string {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), witnesses[2].exe, "backup-inventory")
		cmd.Env = witnesses[2].env
		out, err := cmd.Output()
		if err != nil || len(strings.TrimSpace(string(out))) != 64 {
			t.Fatal("backup inventory failed")
		}
		return strings.TrimSpace(string(out))
	}
	genesisInventory := inventory()
	// Save a stopped, genesis-only store. Do not copy either private key.
	data := filepath.Join(witnesses[2].root, "data")
	old := filepath.Join(witnesses[2].root, "genesis-only")
	if err := os.Mkdir(old, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.CopyFS(old, os.DirFS(data)); err != nil {
		t.Fatal(err)
	}
	if err := filepath.WalkDir(old, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return os.Chmod(path, 0700)
		}
		return os.Chmod(path, 0600)
	}); err != nil {
		t.Fatal(err)
	}
	if err := publish(next, 1); !errors.Is(err, identitywitness.ErrQuorum) {
		t.Fatalf("minority publish: %v", err)
	}
	if err := lookup(next); !errors.Is(err, identitywitness.ErrQuorum) {
		t.Fatalf("minority lookup: %v", err)
	}
	witnesses[0].stop(t)
	for _, p := range witnesses {
		p.start(t, httpClient)
	}
	if err := lookup(genesis); !errors.Is(err, identitywitness.ErrConflict) {
		t.Fatalf("old majority after restart: %v", err)
	}
	if err := publish(next, 3); err != nil {
		t.Fatal(err)
	}
	for _, p := range processes {
		p.stop(t)
		p.start(t, httpClient)
	}
	got, err := mirrors.LookupIdentityHistory(t.Context(), subject, time.Now().UTC())
	if err != nil || !got.Agreed || !got.Complete || len(got.Bundles) != 2 || got.Summary.HeadHash != historyHead(t, next) {
		t.Fatalf("reopened mirrors disagree: %v", err)
	}
	if err := lookup(next); err != nil {
		t.Fatal(err)
	}
	witnesses[2].stop(t)
	if err := lookup(next); err != nil {
		t.Fatalf("one unavailable: %v", err)
	}
	currentInventory := inventory()
	if currentInventory == genesisInventory {
		t.Fatal("advanced witness retained genesis inventory")
	}
	// Go's Linux verifier accepts a per-process SSL_CERT_FILE. Do not modify
	// the macOS keychain or disable certificate verification on other systems.
	verify := func(name, digest, want string) {
		t.Run(name, func(t *testing.T) {
			t.Helper()
			if runtime.GOOS != "linux" {
				t.Skip("per-process test CA and multiple loopback IPs require Linux")
			}
			var roots []byte
			var pins []map[string]string
			for i, w := range witnesses {
				cert, err := os.ReadFile(filepath.Join(w.root, "tls.crt"))
				if err != nil {
					t.Fatal(err)
				}
				roots = append(roots, cert...)
				host := strings.TrimPrefix(w.url, "https://")
				pins = append(pins, map[string]string{"url": "https://" + addrs[host], "public_key": base64.RawURLEncoding.EncodeToString(keys[i].PublicKey)})
			}
			bundle := filepath.Join(t.TempDir(), "roots.pem")
			if err := os.WriteFile(bundle, roots, 0600); err != nil {
				t.Fatal(err)
			}
			config, err := json.Marshal(map[string]any{"witnesses": pins, "threshold": 2})
			if err != nil {
				t.Fatal(err)
			}
			cmd := exec.CommandContext(t.Context(), witnesses[2].exe, "verify-restore", "--expected-inventory", digest)
			cmd.Env = append(append([]string{}, witnesses[2].env...), "SSL_CERT_FILE="+bundle, "IR_IDENTITY_WITNESS_CONFIG="+string(config))
			out, err := cmd.CombinedOutput()
			if (err == nil) != (want == "") || !strings.Contains(string(out), want) || (err == nil && !strings.Contains(string(out), "Inventory and external quorum matched")) {
				t.Fatalf("restore check: expected diagnostic %q, exit=%v", want, err)
			}
		})
	}
	verify("current", currentInventory, "")
	if err := os.Rename(data, data+"-current"); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(old, data); err != nil {
		t.Fatal(err)
	}
	verify("wrong-inventory", currentInventory, "inventory or recovery verification failed")
	verify("stale-head", genesisInventory, "history frozen or conflicting")
	witnesses[2].start(t, httpClient)
	if err := lookup(next); !errors.Is(err, identitywitness.ErrConflict) {
		t.Fatalf("restored stale witness did not veto current majority: %v", err)
	}
	if err := publish(next, 3); err != nil {
		t.Fatal(err)
	}
	witnesses[2].stop(t)
	verify("caught-up", currentInventory, "")
	witnesses[2].start(t, httpClient)
	witnesses[0].stop(t)
	if err := lookup(next); err != nil {
		t.Fatalf("catch-up not durable: %v", err)
	}
}

type testDirectoryProcess struct {
	url, root, exe string
	env            []string
	cmd            *exec.Cmd
	done           chan error
}

func (p *testDirectoryProcess) start(t *testing.T, c *http.Client) {
	t.Helper()
	cmd := exec.Command(p.exe)
	cmd.Env = p.env
	cmd.Dir = p.root
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	p.cmd = cmd
	done := make(chan error, 1)
	p.done = done
	go func() { done <- cmd.Wait() }()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.url+"/healthz", nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := c.Do(req)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == 200 {
				return
			}
		}
		select {
		case err := <-done:
			p.cmd = nil
			t.Fatalf("%s exited at startup: %v", p.url, err)
		case <-ctx.Done():
			t.Fatalf("%s not ready: %v", p.url, err)
		case <-time.After(25 * time.Millisecond):
		}
	}
}
func (p *testDirectoryProcess) stop(t *testing.T) {
	t.Helper()
	if p.cmd == nil {
		return
	}
	defer func() { p.cmd = nil }()
	_ = p.cmd.Process.Signal(os.Interrupt)
	select {
	case err := <-p.done:
		if err != nil {
			t.Errorf("%s shutdown: %v", p.url, err)
		}
	case <-time.After(10 * time.Second):
		_ = p.cmd.Process.Kill()
		<-p.done
		t.Errorf("%s did not stop", p.url)
	}
}
