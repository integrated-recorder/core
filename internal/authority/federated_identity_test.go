package authority

import (
	"bytes"
	"context"
	"crypto/ecdh"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-webauthn/webauthn/webauthn"
	"github.com/integrated-recorder/core/internal/discovery"
	"github.com/integrated-recorder/core/internal/globalidentity"
	"github.com/integrated-recorder/core/internal/identityprotocol"
	"github.com/integrated-recorder/core/internal/identitywitness"
)

func TestFederatedResolverRequiresAllProviderHistoriesOnEveryAuthorization(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	bundle := authorityFederatedHistoryFixture(t, 0x51, 0x61, now)
	first := newAuthorityHistoryDirectory(t, bundle)
	second := newAuthorityHistoryDirectory(t, bundle)
	transport := &authorityDirectoryTransport{handlers: map[string]http.Handler{"one.example": discovery.HTTPHandler(first), "two.example": discovery.HTTPHandler(second)}, failures: map[string]bool{}}
	federation, err := discovery.NewFederationClient([]string{"https://one.example", "https://two.example"}, &http.Client{Transport: transport})
	if err != nil {
		t.Fatal(err)
	}
	registry, err := globalidentity.OpenHistoryRegistry(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	resolver := NewFederatedIdentityResolver(registry, federation, allowIdentityWitness{})
	state, err := resolver.Resolve(bundle.IdentityID, "", now)
	if err != nil || state.IdentityID != bundle.IdentityID || state.Frozen || len(state.CurrentKeys) != 1 {
		t.Fatalf("agreed identity did not resolve: state=%+v err=%v", state, err)
	}
	if state.VerifiedAt != now {
		t.Fatalf("freshness timestamp is not the local observation time: got=%s want=%s", state.VerifiedAt, now)
	}
	if !state.FreshUntil.Equal(now.Add(15 * time.Second)) {
		t.Fatalf("identity outlived signed witness deadline: %v", state.FreshUntil.Sub(now))
	}
	transport.failures["two.example"] = true
	if _, err := resolver.Resolve(bundle.IdentityID, "", now.Add(time.Second)); !errors.Is(err, ErrStaleIdentity) {
		t.Fatalf("cached provider agreement authorized while a provider was unavailable: %v", err)
	}
}

func TestFederatedResolverImportsDivergenceThenFailsClosedOnFrozenIdentity(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	firstBundle := authorityFederatedHistoryFixture(t, 0x52, 0x62, now)
	secondBundle := authorityFederatedHistoryFixture(t, 0x52, 0x63, now)
	first := newAuthorityHistoryDirectory(t, firstBundle)
	second := newAuthorityHistoryDirectory(t, secondBundle)
	transport := &authorityDirectoryTransport{handlers: map[string]http.Handler{"one.example": discovery.HTTPHandler(first), "two.example": discovery.HTTPHandler(second)}}
	federation, err := discovery.NewFederationClient([]string{"https://one.example", "https://two.example"}, &http.Client{Transport: transport})
	if err != nil {
		t.Fatal(err)
	}
	registry, err := globalidentity.OpenHistoryRegistry(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	resolver := NewFederatedIdentityResolver(registry, federation, allowIdentityWitness{})
	if _, err := resolver.Resolve(firstBundle.IdentityID, "", now); !errors.Is(err, ErrStaleIdentity) && !errors.Is(err, ErrFrozenIdentity) {
		t.Fatalf("provider disagreement authorized a remote identity: %v", err)
	}
	projection, err := registry.AuthorityProjection(firstBundle.IdentityID)
	if err != nil || !projection.Frozen {
		t.Fatalf("valid competing histories were not retained as frozen evidence: projection=%+v err=%v", projection, err)
	}
	if _, err := resolver.Resolve(firstBundle.IdentityID, "", now.Add(time.Second)); !errors.Is(err, ErrFrozenIdentity) && !errors.Is(err, ErrStaleIdentity) {
		t.Fatalf("frozen identity resolved unexpectedly: %v", err)
	}
}

func TestFederatedResolverDoesNotTreatDurableImportAsFreshAfterRestart(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	bundle := authorityFederatedHistoryFixture(t, 0x53, 0x64, now)
	registry, err := globalidentity.OpenHistoryRegistry(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := registry.Import(bundle); err != nil {
		t.Fatal(err)
	}
	first := newAuthorityHistoryDirectory(t, bundle)
	second := newAuthorityHistoryDirectory(t, bundle)
	transport := &authorityDirectoryTransport{handlers: map[string]http.Handler{"one.example": discovery.HTTPHandler(first), "two.example": discovery.HTTPHandler(second)}, failures: map[string]bool{"one.example": true, "two.example": true}}
	federation, err := discovery.NewFederationClient([]string{"https://one.example", "https://two.example"}, &http.Client{Transport: transport})
	if err != nil {
		t.Fatal(err)
	}
	// Durable imported history is evidence, not proof that all configured
	// providers still agree at the time of this authorization decision.
	resolver := NewFederatedIdentityResolver(registry, federation, allowIdentityWitness{})
	if _, err := resolver.Resolve(bundle.IdentityID, "", now); !errors.Is(err, ErrStaleIdentity) {
		t.Fatalf("durable imported history became fresh after restart without federation lookup: %v", err)
	}
}

type allowIdentityWitness struct{}

func (allowIdentityWitness) VerifyFreshness(context.Context, identitywitness.SubjectKind, string, string, string, time.Time) error {
	return nil
}

func (allowIdentityWitness) Lookup(_ context.Context, kind identitywitness.SubjectKind, subject, sequence, head string, now time.Time) (identitywitness.Checkpoint, []identitywitness.Status, error) {
	return identitywitness.Checkpoint{SubjectKind: kind, SubjectID: subject, Sequence: sequence, HeadHash: head, ExpiresAt: now.Add(15 * time.Second).Format(time.RFC3339)}, nil, nil
}

type changingHeadWitness struct {
	allowIdentityWitness
	change func()
}

func (w changingHeadWitness) Lookup(ctx context.Context, kind identitywitness.SubjectKind, subject, sequence, head string, now time.Time) (identitywitness.Checkpoint, []identitywitness.Status, error) {
	w.change()
	return w.allowIdentityWitness.Lookup(ctx, kind, subject, sequence, head, now)
}

func TestFederatedResolverFailsClosedWithoutIndependentWitness(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	bundle := authorityFederatedHistoryFixture(t, 0x54, 0x65, now)
	first := newAuthorityHistoryDirectory(t, bundle)
	second := newAuthorityHistoryDirectory(t, bundle)
	transport := &authorityDirectoryTransport{handlers: map[string]http.Handler{"one.example": discovery.HTTPHandler(first), "two.example": discovery.HTTPHandler(second)}}
	federation, err := discovery.NewFederationClient([]string{"https://one.example", "https://two.example"}, &http.Client{Transport: transport})
	if err != nil {
		t.Fatal(err)
	}
	registry, err := globalidentity.OpenHistoryRegistry(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	resolver := NewFederatedIdentityResolver(registry, federation, nil)
	if _, err := resolver.Resolve(bundle.IdentityID, "", now); !errors.Is(err, ErrStaleIdentity) {
		t.Fatalf("unwitnessed mirror agreement authorized identity: %v", err)
	}
}

func newAuthorityHistoryDirectory(t *testing.T, bundle globalidentity.HistoryBundle) *discovery.Directory {
	t.Helper()
	directory, err := discovery.OpenDirectory(filepath.Join(t.TempDir(), "directory"))
	if err != nil {
		t.Fatal(err)
	}
	if err := directory.PublishIdentityHistory(bundle); err != nil {
		t.Fatal(err)
	}
	return directory
}

func authorityFederatedHistoryFixture(t *testing.T, rootSeed, challengeSeed byte, now time.Time) globalidentity.HistoryBundle {
	t.Helper()
	rootPrivate := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{rootSeed}, ed25519.SeedSize))
	rootPublic := rootPrivate.Public().(ed25519.PublicKey)
	identityID, err := identityprotocol.IdentityID(rootPublic)
	if err != nil {
		t.Fatal(err)
	}
	recoveryPrivate, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	credentialID := []byte{challengeSeed, 0x66}
	challenge := base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{challengeSeed}, 32))
	genesis := signAuthorityHistoryEvent(t, rootPrivate, identityID, "0", nil, "genesis", map[string]any{
		"identity_format":                "global-identity/v1",
		"recovery_encryption_public_key": base64.RawURLEncoding.EncodeToString(recoveryPrivate.PublicKey().Bytes()),
		"webauthn_challenge":             challenge,
		"credential_id":                  base64.RawURLEncoding.EncodeToString(credentialID),
	}, now)
	store, err := globalidentity.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	credential := webauthn.Credential{ID: credentialID, PublicKey: []byte("authority fixture credential")}
	if err := store.CreateGenesis(genesis.Canonical, genesis.Signature, bytes.Repeat([]byte{0x77}, 32), credential, challenge); err != nil {
		t.Fatal(err)
	}
	bundle, err := store.ExportHistory()
	if err != nil {
		t.Fatal(err)
	}
	return bundle
}

type authorityDirectoryTransport struct {
	handlers map[string]http.Handler
	failures map[string]bool
}

func (transport *authorityDirectoryTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	host := request.URL.Hostname()
	if transport.failures[host] {
		return nil, errors.New("test discovery endpoint unavailable")
	}
	handler := transport.handlers[host]
	if handler == nil {
		return nil, errors.New("test discovery endpoint missing")
	}
	copy := request.Clone(request.Context())
	copy.RemoteAddr = "192.0.2.52:443"
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, copy)
	response := recorder.Result()
	response.Request = request
	return response, nil
}

var _ = json.Marshal
var _ = strings.TrimSpace

// Witness clocks can lag the Recorder. These receipts are correctly signed
// for a new nonce but expire on the Recorder while it waits for Discovery.
func TestFederatedResolverChargesDiscoveryTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		now := time.Now().UTC()
		bundle := authorityFederatedHistoryFixture(t, 0x53, 0x64, now)
		first, second := newAuthorityHistoryDirectory(t, bundle), newAuthorityHistoryDirectory(t, bundle)
		fed := newAuthorityFederation(t, first, second, nil)
		lookup, err := fed.LookupIdentityHistory(t.Context(), bundle.IdentityID, now)
		if err != nil {
			t.Fatal(err)
		}
		mirror := discovery.HTTPHandler(first)
		transport := &authorityDirectoryTransport{handlers: map[string]http.Handler{
			"one.example": http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				time.Sleep(time.Second)
				mirror.ServeHTTP(w, r)
			}),
			"two.example": discovery.HTTPHandler(second),
		}}
		slow, err := discovery.NewFederationClient([]string{"https://one.example", "https://two.example"}, &http.Client{Transport: transport})
		if err != nil {
			t.Fatal(err)
		}
		expires := now.Add(time.Second)
		var keys []identitywitness.WitnessKey
		var endpoints []identitywitness.Endpoint
		for _, host := range []string{"a.example", "b.example"} {
			pub, priv, err := ed25519.GenerateKey(rand.Reader)
			if err != nil {
				t.Fatal(err)
			}
			id, err := identitywitness.KeyID(pub)
			if err != nil {
				t.Fatal(err)
			}
			keys = append(keys, identitywitness.WitnessKey{ID: id, PublicKey: pub})
			endpoints = append(endpoints, identitywitness.Endpoint{URL: "https://" + host, WitnessID: id})
			transport.handlers[host] = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				receipt, err := identitywitness.SignReceipt(identitywitness.Checkpoint{
					Protocol: identitywitness.ProtocolVersion, SubjectKind: identitywitness.GlobalIdentity, SubjectID: bundle.IdentityID,
					Sequence: lookup.Summary.Sequence, HeadHash: lookup.Summary.HeadHash,
					Nonce: r.URL.Query().Get("nonce"), WitnessID: id,
					IssuedAt: now.Format(time.RFC3339), ExpiresAt: expires.Format(time.RFC3339),
				}, priv)
				if err != nil {
					t.Error(err)
					return
				}
				if err := json.NewEncoder(w).Encode(receipt); err != nil {
					t.Error(err)
				}
			})
		}
		trust, err := identitywitness.NewTrustSet(keys, 2)
		if err != nil {
			t.Fatal(err)
		}
		client, err := identitywitness.NewClient(trust, endpoints, &http.Client{Transport: transport})
		if err != nil {
			t.Fatal(err)
		}
		registry, err := globalidentity.OpenHistoryRegistry(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := NewFederatedIdentityResolver(registry, fed, client).Resolve(bundle.IdentityID, "", now); err != nil {
			t.Fatalf("live quorum: %v", err)
		}
		if _, err := NewFederatedIdentityResolver(registry, slow, client).Resolve(bundle.IdentityID, "", now); !errors.Is(err, ErrStaleIdentity) {
			t.Fatalf("expired quorum allowed after %v: %v", time.Since(now), err)
		}
		// The same mirrors and trust set must still accept a fresh response.
		expires = time.Now().UTC().Add(2 * time.Second)
		got, err := NewFederatedIdentityResolver(registry, slow, client).Resolve(bundle.IdentityID, "", time.Now().UTC())
		if err != nil || !got.FreshUntil.Equal(expires) {
			t.Fatalf("fresh quorum after delay: until=%v err=%v", got.FreshUntil, err)
		}
	})
}
