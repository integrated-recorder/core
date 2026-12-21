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
	"sync/atomic"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/authority"
	"github.com/integrated-recorder/core/internal/discovery"
	"github.com/integrated-recorder/core/internal/globalidentity"
	"github.com/integrated-recorder/core/internal/identitywitness"
)

// TestProductionHTTPClientAgainstIndependentWitnessServices exercises the
// production HTTP client and real durable witness handlers together. Each
// witness has a distinct key, hostname, HTTPS endpoint, and state directory.
func TestProductionHTTPClientAgainstIndependentWitnessServices(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	genesis, successor, recovery, identityID := testIdentityHistory(t, 0x61, 0x71, now)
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

	var nodes [3]atomic.Pointer[Service]
	var rejectWrites, rejectReads [3]atomic.Bool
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
		nodes[i].Store(witness)
		server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if rejectReads[i].Load() && r.Method == http.MethodGet {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			if rejectWrites[i].Load() && r.Method == http.MethodPut {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			nodes[i].Load().Handler().ServeHTTP(w, r)
		}))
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
		addresses[hostname] = server.Listener.Addr().String()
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

	if _, err := client.ExcludingWitness("unconfigured"); !errors.Is(err, identitywitness.ErrTrustSet) {
		t.Fatalf("unconfigured recovery key: %v", err)
	}
	pair, err := identitywitness.NewClient(trust, endpoints[:2], nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pair.ExcludingWitness(keys[0].ID); !errors.Is(err, identitywitness.ErrTrustSet) {
		t.Fatalf("recovery lowered quorum: %v", err)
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

	// Preserve an old durable state under the same signing key to simulate
	// one operator restoring a backup after the quorum has advanced.
	oldRoot := t.TempDir()
	if err := os.Chmod(oldRoot, 0700); err != nil {
		t.Fatal(err)
	}
	old, err := Open(oldRoot, nodes[2].Load().private)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := old.PublishIdentityHistory(genesis); err != nil {
		t.Fatal(err)
	}
	inventory, err := old.InventoryDigest()
	if err != nil {
		t.Fatal(err)
	}
	checkRestore := func(service *Service, expected string, want error) {
		t.Helper()
		err := service.VerifyRestore(context.Background(), client, expected)
		if !errors.Is(err, want) {
			t.Fatalf("restore check got %v, want %v", err, want)
		}
	}
	checkRestore(old, inventory, nil)
	checkRestore(old, "untrusted", ErrInventory)
	// The local endpoint would make this a healthy two-of-three read.
	// The stopped copy must never be allowed to count its own signing key.
	rejectReads[0].Store(true)
	checkRestore(old, inventory, identitywitness.ErrQuorum)
	rejectReads[0].Store(false)
	nextBody, err := json.Marshal(successor)
	if err != nil {
		t.Fatal(err)
	}
	nextHead := historyHead(t, successor)
	advance := func() error {
		_, err := client.PublishHistory(context.Background(), identitywitness.GlobalIdentity, identityID, "1", nextHead, nextBody, time.Now().UTC())
		return err
	}
	rejectWrites[1].Store(true)
	rejectWrites[2].Store(true)
	if err := advance(); !errors.Is(err, identitywitness.ErrQuorum) {
		t.Fatalf("partial publication: %v", err)
	}
	first := nodes[0].Load()
	reopened, err := Open(first.dataRoot, first.private)
	if err != nil {
		t.Fatal(err)
	}
	nodes[0].Store(reopened)
	// The successor reached only one witness and remains uncommitted.
	// While it is unreachable, both other witnesses can still attest to
	// genesis. A caller already expecting the successor must reject it.
	rejectReads[0].Store(true)
	if err := client.VerifyFreshness(t.Context(), identitywitness.GlobalIdentity, identityID, genesisSummary.Sequence, genesisSummary.HeadHash, time.Now().UTC()); err != nil {
		t.Fatalf("genesis quorum with uncommitted minority offline: %v", err)
	}
	if err := client.VerifyFreshness(t.Context(), identitywitness.GlobalIdentity, identityID, "1", nextHead, time.Now().UTC()); !errors.Is(err, identitywitness.ErrConflict) {
		t.Fatalf("genesis quorum against expected successor: %v", err)
	}
	rejectReads[0].Store(false)
	if err := client.VerifyFreshness(context.Background(), identitywitness.GlobalIdentity, identityID, genesisSummary.Sequence, genesisSummary.HeadHash, time.Now().UTC()); !errors.Is(err, identitywitness.ErrConflict) {
		t.Fatalf("two stale witnesses outvoted restarted successor: %v", err)
	}
	// Commit on 0 and 2 while 1 is offline. Rolling back only 2
	// now erases the intersection between the committed and stale quorums.
	rejectReads[1].Store(true)
	rejectWrites[2].Store(false)
	if err := advance(); err != nil {
		t.Fatalf("commit successor on two witnesses: %v", err)
	}
	rejectReads[1].Store(false)
	current := nodes[2].Load()
	rolledBack, err := Open(oldRoot, current.private)
	if err != nil {
		t.Fatal(err)
	}
	checkRestore(rolledBack, inventory, identitywitness.ErrConflict)
	// Simulate bypassing the operator's isolation requirement. Even with
	// the current peer offline, restore must exclude its own stale vote.
	nodes[2].Store(rolledBack)
	rejectReads[0].Store(true)
	checkRestore(rolledBack, inventory, identitywitness.ErrQuorum)
	if err := client.VerifyFreshness(t.Context(), identitywitness.GlobalIdentity, identityID, "1", nextHead, time.Now().UTC()); !errors.Is(err, identitywitness.ErrConflict) {
		t.Fatalf("stale quorum accepted expected successor: %v", err)
	}
	rejectReads[0].Store(false)
	nodes[2].Store(current)
	rejectWrites[1].Store(false)
	if err := advance(); err != nil {
		t.Fatalf("retry partial publication: %v", err)
	}
	checkRestore(old, inventory, identitywitness.ErrConflict)
	backup := nodes[2].Load()
	checkRestore(backup, inventory, ErrInventory)
	currentInventory, err := backup.InventoryDigest()
	if err != nil {
		t.Fatal(err)
	}
	checkRestore(backup, currentInventory, nil)
	nodes[2].Store(old)
	if err := client.VerifyFreshness(context.Background(), identitywitness.GlobalIdentity, identityID, "1", nextHead, time.Now().UTC()); !errors.Is(err, identitywitness.ErrConflict) {
		t.Fatalf("rolled-back witness did not veto quorum: %v", err)
	}
	if err := advance(); err != nil {
		t.Fatalf("resynchronize restored witness: %v", err)
	}

	t.Run("owner policy disable survives partial publication and stale restart", func(t *testing.T) {
		at := time.Now().UTC().Truncate(time.Second)
		state, err := nodes[0].Load().identityResolver(at)(identityID, "", at)
		if err != nil {
			t.Fatal(err)
		}
		subject, err := authority.NewPersonOwnerSubject(identityID, "1", at, rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		history := discovery.OwnerAuthorityHistoryBundle{Version: 1, Identity: identityID, Subject: subject.ID}
		head := ""
		appendEvent := func(op string, payload any) {
			t.Helper()
			seq := strconv.Itoa(len(history.Events) + 1)
			event, err := authority.NewAuthorityEvent(subject.ID, seq, head, op, payload, state, at)
			if err != nil {
				t.Fatal(err)
			}
			signed, err := authority.SignAuthorityEvent(event, recovery)
			if err != nil {
				t.Fatal(err)
			}
			encoded, err := json.Marshal(signed)
			if err != nil {
				t.Fatal(err)
			}
			history.Events = append(history.Events, encoded)
			head, err = authority.AuthorityEventHash(event)
			if err != nil {
				t.Fatal(err)
			}
		}
		publish := func() error {
			t.Helper()
			body, err := json.Marshal(history)
			if err != nil {
				t.Fatal(err)
			}
			_, err = client.PublishHistory(context.Background(), identitywitness.OwnerSubject, subject.ID, strconv.Itoa(len(history.Events)), head, body, time.Now().UTC())
			return err
		}
		appendEvent(authority.AuthorityCreateSubject, authority.SubjectCreatePayload{Subject: subject})
		if err := publish(); err != nil {
			t.Fatal(err)
		}
		// A separate state directory under the third witness's same key
		// retains only the enabled prefix while all live witnesses advance.
		if _, err := backup.PublishOwnerAuthorityHistory(history, at); err != nil {
			t.Fatal(err)
		}
		policy := authority.DefaultReplicationPolicy()
		policy.MinimumReplicas = "1"
		appendEvent(authority.AuthoritySetReplicationPolicy, authority.ReplicationPolicyPayload{Policy: policy})
		if err := publish(); err != nil {
			t.Fatal(err)
		}
		if _, err := backup.PublishOwnerAuthorityHistory(history, at); err != nil {
			t.Fatal(err)
		}
		enabled := head
		appendEvent(authority.AuthoritySetReplicationPolicy, authority.ReplicationPolicyPayload{Policy: authority.DefaultReplicationPolicy()})
		rejectWrites[1].Store(true)
		rejectWrites[2].Store(true)
		if err := publish(); !errors.Is(err, identitywitness.ErrQuorum) {
			t.Fatalf("partial disable: %v", err)
		}
		if err := client.VerifyFreshness(context.Background(), identitywitness.OwnerSubject, subject.ID, "2", enabled, time.Now().UTC()); !errors.Is(err, identitywitness.ErrConflict) {
			t.Fatalf("stale enabled majority not vetoed: %v", err)
		}
		rejectWrites[1].Store(false)
		rejectWrites[2].Store(false)
		if err := publish(); err != nil {
			t.Fatal(err)
		}
		restored, err := Open(backup.dataRoot, backup.private)
		if err != nil {
			t.Fatal(err)
		}
		staleInventory, err := restored.InventoryDigest()
		if err != nil {
			t.Fatal(err)
		}
		checkRestore(restored, staleInventory, identitywitness.ErrConflict)
		nodes[2].Store(restored)
		if err := client.VerifyFreshness(context.Background(), identitywitness.OwnerSubject, subject.ID, "3", head, time.Now().UTC()); !errors.Is(err, identitywitness.ErrConflict) {
			t.Fatalf("restored enabled prefix did not veto: %v", err)
		}
		if err := publish(); err != nil {
			t.Fatalf("reconcile restored policy: %v", err)
		}

		reconciled, err := restored.InventoryDigest()
		if err != nil {
			t.Fatal(err)
		}
		checkRestore(restored, reconciled, nil)
		// Present a valid competing sequence 3 to the restored service only.
		// Even after restart, its frozen state must veto the two matching
		// witnesses. Replaying the majority branch must not resolve the fork.
		disabled, accepted := head, history
		history.Events = history.Events[:2:2]
		head = enabled
		policy.MinimumReplicas = "2"
		appendEvent(authority.AuthoritySetReplicationPolicy, authority.ReplicationPolicyPayload{Policy: policy})
		if _, err := restored.PublishOwnerAuthorityHistory(history, time.Now().UTC()); !errors.Is(err, ErrFrozen) {
			t.Fatalf("competing signed policy: %v", err)
		}
		restarted, err := Open(restored.dataRoot, restored.private)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := restarted.InventoryDigest(); !errors.Is(err, ErrFrozen) {
			t.Fatalf("frozen owner inventory: %v", err)
		}
		nodes[2].Store(restarted)
		if err := client.VerifyFreshness(context.Background(), identitywitness.OwnerSubject, subject.ID, "3", disabled, time.Now().UTC()); !errors.Is(err, identitywitness.ErrConflict) {
			t.Fatalf("frozen witness lost its veto after restart: %v", err)
		}
		history, head = accepted, disabled
		if err := publish(); !errors.Is(err, identitywitness.ErrConflict) {
			t.Fatalf("majority replay bypassed freeze: %v", err)
		}
	})

	// One healthy witness cannot satisfy the configured 2-of-3 threshold.
	servers[1].Close()
	servers[2].Close()
	if err := client.VerifyFreshness(context.Background(), identitywitness.GlobalIdentity, identityID, "1", nextHead, time.Now().UTC().Truncate(time.Second)); !errors.Is(err, identitywitness.ErrQuorum) {
		t.Fatalf("freshness passed below the configured witness threshold: %v", err)
	}
}

func testWitnessTLSCertificate(hostname string, ips ...net.IP) (tls.Certificate, error) {
	publicKey, privateKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return tls.Certificate{}, err
	}
	now := time.Now()
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(now.UnixNano()),
		Subject:               pkix.Name{CommonName: hostname},
		DNSNames:              []string{hostname},
		IPAddresses:           ips,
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
