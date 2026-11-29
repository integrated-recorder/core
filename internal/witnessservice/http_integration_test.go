package witnessservice

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"errors"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/globalidentity"
	"github.com/integrated-recorder/core/internal/identitywitness"
)

// TestProductionHTTPClientAgainstIndependentWitnessServices exercises the
// production HTTP client and real durable witness handlers together. Each
// witness has a distinct key, hostname, HTTPS endpoint, and state directory.
func TestProductionHTTPClientAgainstIndependentWitnessServices(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	genesis, _, _, identityID := testIdentityHistory(t, 0x61, 0x71, now)
	genesisSummary, err := globalidentity.SummarizeHistoryBundle(genesis)
	if err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(genesis)
	if err != nil {
		t.Fatal(err)
	}

	roots := x509.NewCertPool()
	keys := make([]identitywitness.WitnessKey, 0, 3)
	servers := make([]*httptest.Server, 0, 3)
	addresses := make(map[string]string, 3)
	endpoints := make([]identitywitness.Endpoint, 0, 3)
	t.Cleanup(func() {
		for _, server := range servers {
			server.Close()
		}
	})

	for i := 0; i < 3; i++ {
		_, witnessPrivate, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		witnessID, err := identitywitness.KeyID(witnessPrivate.Public().(ed25519.PublicKey))
		if err != nil {
			t.Fatal(err)
		}
		stateRoot := t.TempDir()
		if err := os.Chmod(stateRoot, 0700); err != nil {
			t.Fatal(err)
		}
		witness, err := Open(stateRoot, witnessPrivate)
		if err != nil {
			t.Fatal(err)
		}
		server := httptest.NewUnstartedServer(witness.Handler())
		server.Listener, err = net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		hostname := "witness-" + strconv.Itoa(i) + ".example.test"
		certificate, err := testWitnessTLSCertificate(hostname)
		if err != nil {
			t.Fatal(err)
		}
		server.TLS = &tls.Config{Certificates: []tls.Certificate{certificate}, MinVersion: tls.VersionTLS12}
		server.StartTLS()
		servers = append(servers, server)
		roots.AddCert(certificate.Leaf)
		port := server.Listener.Addr().(*net.TCPAddr).Port
		addresses[hostname] = net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
		keys = append(keys, identitywitness.WitnessKey{ID: witnessID, PublicKey: witnessPrivate.Public().(ed25519.PublicKey)})
		endpoints = append(endpoints, identitywitness.Endpoint{URL: "https://" + net.JoinHostPort(hostname, strconv.Itoa(port)), WitnessID: witnessID})
	}

	trust, err := identitywitness.NewTrustSet(keys, 2)
	if err != nil {
		t.Fatal(err)
	}
	transport := &http.Transport{
		TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12},
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			host, _, err := net.SplitHostPort(address)
			if err != nil {
				return nil, err
			}
			backend, ok := addresses[host]
			if !ok {
				return nil, errors.New("unrecognized test witness endpoint")
			}
			return (&net.Dialer{Timeout: 3 * time.Second}).DialContext(ctx, network, backend)
		},
	}
	t.Cleanup(transport.CloseIdleConnections)
	client, err := identitywitness.NewClient(trust, endpoints, &http.Client{Transport: transport, Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}

	statuses, err := client.PublishHistory(context.Background(), identitywitness.GlobalIdentity, identityID, genesisSummary.Sequence, genesisSummary.HeadHash, body, now)
	if err != nil || len(statuses) != 3 {
		t.Fatalf("publish verified genesis to witness quorum: statuses=%+v err=%v", statuses, err)
	}
	if err := client.VerifyFreshness(context.Background(), identitywitness.GlobalIdentity, identityID, genesisSummary.Sequence, genesisSummary.HeadHash, time.Now().UTC().Truncate(time.Second)); err != nil {
		t.Fatalf("real witness services did not establish freshness quorum: %v", err)
	}

	wrongHead := "sha256:" + "0" + genesisSummary.HeadHash[len("sha256:")+1:]
	if wrongHead == genesisSummary.HeadHash {
		wrongHead = "sha256:" + "1" + genesisSummary.HeadHash[len("sha256:")+1:]
	}
	if err := client.VerifyFreshness(context.Background(), identitywitness.GlobalIdentity, identityID, genesisSummary.Sequence, wrongHead, time.Now().UTC().Truncate(time.Second)); !errors.Is(err, identitywitness.ErrQuorum) && !errors.Is(err, identitywitness.ErrConflict) {
		t.Fatalf("witness client accepted a non-witnessed head: %v", err)
	}

	// One healthy witness cannot satisfy the configured 2-of-3 threshold.
	servers[1].Close()
	servers[2].Close()
	if err := client.VerifyFreshness(context.Background(), identitywitness.GlobalIdentity, identityID, genesisSummary.Sequence, genesisSummary.HeadHash, time.Now().UTC().Truncate(time.Second)); !errors.Is(err, identitywitness.ErrQuorum) {
		t.Fatalf("freshness passed below the configured witness threshold: %v", err)
	}
}

func testWitnessTLSCertificate(hostname string) (tls.Certificate, error) {
	publicKey, privateKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return tls.Certificate{}, err
	}
	now := time.Now()
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(now.UnixNano()),
		Subject:               pkix.Name{CommonName: hostname},
		DNSNames:              []string{hostname},
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, publicKey, privateKey)
	if err != nil {
		return tls.Certificate{}, err
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		return tls.Certificate{}, err
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: privateKey, Leaf: leaf}, nil
}
