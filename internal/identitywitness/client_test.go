package identitywitness

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type witnessRoundTripper func(*http.Request) (*http.Response, error)

func (fn witnessRoundTripper) RoundTrip(request *http.Request) (*http.Response, error) {
	return fn(request)
}

func TestHTTPClientQueriesPinnedHTTPSWitnessesAndVerifiesQuorum(t *testing.T) {
	trust, fixtures := newTestTrust(t, 2)
	now := time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)
	var calls atomic.Int32
	client := newHTTPTestClient(t, trust, fixtures, witnessRoundTripper(func(request *http.Request) (*http.Response, error) {
		calls.Add(1)
		if request.Method != http.MethodGet || request.URL.Scheme != "https" || request.URL.Path != "/v1/checkpoints/global_identity/"+testIdentityID || request.URL.Query().Get("nonce") == "" {
			return nil, errors.New("unexpected witness request")
		}
		index := witnessIndex(request.URL.Hostname())
		return signedWitnessResponse(request, fixtures[index], GlobalIdentity, testIdentityID, "7", testHead, now)
	}))
	checkpoint, statuses, err := client.Lookup(context.Background(), GlobalIdentity, testIdentityID, "7", testHead, now)
	if err != nil {
		t.Fatal(err)
	}
	if checkpoint.HeadHash != testHead || checkpoint.Sequence != "7" || checkpoint.SubjectID != testIdentityID || len(statuses) != 3 || calls.Load() != 3 {
		t.Fatalf("unexpected lookup result: checkpoint=%+v statuses=%+v calls=%d", checkpoint, statuses, calls.Load())
	}
}

func TestHTTPClientAllowsOneWitnessOutageButFailsBelowThreshold(t *testing.T) {
	trust, fixtures := newTestTrust(t, 2)
	now := time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)
	client := newHTTPTestClient(t, trust, fixtures, witnessRoundTripper(func(request *http.Request) (*http.Response, error) {
		index := witnessIndex(request.URL.Hostname())
		if index == 0 {
			return nil, errors.New("simulated outage")
		}
		return signedWitnessResponse(request, fixtures[index], GlobalIdentity, testIdentityID, "7", testHead, now)
	}))
	if _, _, err := client.Lookup(context.Background(), GlobalIdentity, testIdentityID, "7", testHead, now); err != nil {
		t.Fatalf("two of three witnesses should meet threshold: %v", err)
	}
	client = newHTTPTestClient(t, trust, fixtures, witnessRoundTripper(func(request *http.Request) (*http.Response, error) {
		if request.URL.Hostname() != "w2.example" {
			return nil, errors.New("simulated outage")
		}
		return signedWitnessResponse(request, fixtures[2], GlobalIdentity, testIdentityID, "7", testHead, now)
	}))
	if _, _, err := client.Lookup(context.Background(), GlobalIdentity, testIdentityID, "7", testHead, now); !errors.Is(err, ErrQuorum) {
		t.Fatalf("one witness unexpectedly met threshold: %v", err)
	}
}

func TestHTTPClientConflictVetoesMatchingStaleQuorum(t *testing.T) {
	trust, fixtures := newTestTrust(t, 2)
	now := time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)
	const privateBody = `{"error":"history_stale","path":"/private/witness/state.json"}`
	client := newHTTPTestClient(t, trust, fixtures, witnessRoundTripper(func(request *http.Request) (*http.Response, error) {
		index := witnessIndex(request.URL.Hostname())
		if index == 2 {
			return witnessResponse(request, http.StatusConflict, privateBody), nil
		}
		// These two witnesses agree on the queried checkpoint, but a trusted
		// witness's explicit conflict means the durable history is not fresh.
		return signedWitnessResponse(request, fixtures[index], GlobalIdentity, testIdentityID, "7", testHead, now)
	}))
	_, statuses, err := client.Lookup(context.Background(), GlobalIdentity, testIdentityID, "7", testHead, now)
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("matching witness quorum overrode an explicit conflict: %v", err)
	}
	if len(statuses) != 3 {
		t.Fatalf("expected status for every witness, got %+v", statuses)
	}
	for _, status := range statuses {
		if strings.Contains(status.Code, "private") || strings.Contains(status.Host, "private") {
			t.Fatalf("witness response body leaked into status: %+v", status)
		}
		if status.Host == "w2.example" && (status.Success || status.Code != "history_conflict") {
			t.Fatalf("conflicting witness status was not sanitized: %+v", status)
		}
	}
}

func TestHTTPClientRejectsReplayAndConflictingCheckpoint(t *testing.T) {
	trust, fixtures := newTestTrust(t, 2)
	now := time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)
	client := newHTTPTestClient(t, trust, fixtures, witnessRoundTripper(func(request *http.Request) (*http.Response, error) {
		index := witnessIndex(request.URL.Hostname())
		if index == 2 {
			return nil, errors.New("simulated outage")
		}
		nonce := request.URL.Query().Get("nonce")
		if index == 1 {
			nonce = testNonce()
		}
		return signedWitnessResponseForNonce(request, fixtures[index], GlobalIdentity, testIdentityID, "7", testHead, nonce, now)
	}))
	if _, _, err := client.Lookup(context.Background(), GlobalIdentity, testIdentityID, "7", testHead, now); !errors.Is(err, ErrReplay) {
		t.Fatalf("replayed checkpoint did not fail closed: %v", err)
	}
	client = newHTTPTestClient(t, trust, fixtures, witnessRoundTripper(func(request *http.Request) (*http.Response, error) {
		index := witnessIndex(request.URL.Hostname())
		if index == 2 {
			return nil, errors.New("simulated outage")
		}
		head := testHead
		if index == 1 {
			head = testHeadOther
		}
		return signedWitnessResponse(request, fixtures[index], GlobalIdentity, testIdentityID, "7", head, now)
	}))
	if _, _, err := client.Lookup(context.Background(), GlobalIdentity, testIdentityID, "7", testHead, now); !errors.Is(err, ErrConflict) {
		t.Fatalf("valid conflicting witness head was not rejected: %v", err)
	}
}

func TestHTTPClientRejectsRedirectWithoutFollowingIt(t *testing.T) {
	trust, fixtures := newTestTrust(t, 2)
	var calls atomic.Int32
	client := newHTTPTestClient(t, trust, fixtures, witnessRoundTripper(func(request *http.Request) (*http.Response, error) {
		calls.Add(1)
		response := witnessResponse(request, http.StatusTemporaryRedirect, "")
		response.Header.Set("Location", "https://redirected.example/steal")
		return response, nil
	}))
	_, _, err := client.Lookup(context.Background(), GlobalIdentity, testIdentityID, "7", testHead, time.Now().UTC().Truncate(time.Second))
	if !errors.Is(err, ErrQuorum) || calls.Load() != 3 {
		t.Fatalf("redirect was followed or accepted: err=%v calls=%d", err, calls.Load())
	}
}

func TestHTTPClientBoundsAndRejectsMalformedResponses(t *testing.T) {
	trust, fixtures := newTestTrust(t, 2)
	for _, tc := range []struct {
		name string
		body string
	}{
		{name: "oversized", body: strings.Repeat("x", maxWitnessBody+1)},
		{name: "malformed", body: `{"checkpoint":{}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := newHTTPTestClient(t, trust, fixtures, witnessRoundTripper(func(request *http.Request) (*http.Response, error) {
				return witnessResponse(request, http.StatusOK, tc.body), nil
			}))
			if _, _, err := client.Lookup(context.Background(), GlobalIdentity, testIdentityID, "7", testHead, time.Now().UTC().Truncate(time.Second)); !errors.Is(err, ErrQuorum) {
				t.Fatalf("invalid response unexpectedly met quorum: %v", err)
			}
		})
	}
}

func TestHTTPClientPublishesHistoryAndVerifiesSignedLookupQuorum(t *testing.T) {
	trust, fixtures := newTestTrust(t, 2)
	now := time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)
	var puts, gets atomic.Int32
	client := newHTTPTestClient(t, trust, fixtures, witnessRoundTripper(func(request *http.Request) (*http.Response, error) {
		index := witnessIndex(request.URL.Hostname())
		switch request.Method {
		case http.MethodPut:
			puts.Add(1)
			if request.URL.Path != "/v1/histories/global_identity/"+testIdentityID || request.Header.Get("Content-Type") != "application/json" {
				return nil, errors.New("unexpected history publication request")
			}
			body, err := io.ReadAll(request.Body)
			if err != nil || string(body) != `{"history":[]}` {
				return nil, errors.New("publication body changed")
			}
			return publicationAckResponse(request, http.StatusOK, true, "7", testHead), nil
		case http.MethodGet:
			gets.Add(1)
			return signedWitnessResponse(request, fixtures[index], GlobalIdentity, testIdentityID, "7", testHead, now)
		default:
			return nil, errors.New("unexpected method")
		}
	}))
	statuses, err := client.PublishHistory(context.Background(), GlobalIdentity, testIdentityID, "7", testHead, []byte(`{"history":[]}`), now)
	if err != nil || len(statuses) != 3 || puts.Load() != 3 || gets.Load() != 3 {
		t.Fatalf("publication was not confirmed by signed quorum: statuses=%+v puts=%d gets=%d err=%v", statuses, puts.Load(), gets.Load(), err)
	}
}

func TestHTTPClientPublicationAllowsOneOutageWithTwoOfThree(t *testing.T) {
	trust, fixtures := newTestTrust(t, 2)
	now := time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)
	client := newHTTPTestClient(t, trust, fixtures, witnessRoundTripper(func(request *http.Request) (*http.Response, error) {
		index := witnessIndex(request.URL.Hostname())
		if request.Method == http.MethodPut {
			if index == 0 {
				return nil, errors.New("one witness unavailable")
			}
			return publicationAckResponse(request, http.StatusOK, true, "7", testHead), nil
		}
		return signedWitnessResponse(request, fixtures[index], GlobalIdentity, testIdentityID, "7", testHead, now)
	}))
	if _, err := client.PublishHistory(context.Background(), GlobalIdentity, testIdentityID, "7", testHead, []byte(`{"history":[]}`), now); err != nil {
		t.Fatalf("two of three witnesses should publish and verify: %v", err)
	}
}

func TestHTTPClientPublicationConflictVetoesAcknowledgements(t *testing.T) {
	trust, fixtures := newTestTrust(t, 2)
	var gets atomic.Int32
	client := newHTTPTestClient(t, trust, fixtures, witnessRoundTripper(func(request *http.Request) (*http.Response, error) {
		if request.Method == http.MethodGet {
			gets.Add(1)
		}
		if request.URL.Hostname() == "w2.example" {
			return witnessResponse(request, http.StatusConflict, `{"error":"private detail"}`), nil
		}
		return publicationAckResponse(request, http.StatusOK, true, "7", testHead), nil
	}))
	if _, err := client.PublishHistory(context.Background(), GlobalIdentity, testIdentityID, "7", testHead, []byte(`{"history":[]}`), time.Now().UTC().Truncate(time.Second)); !errors.Is(err, ErrConflict) {
		t.Fatalf("HTTP 409 did not veto publication: %v", err)
	}
	if gets.Load() != 0 {
		t.Fatalf("lookup ran despite conflict veto: GET count=%d", gets.Load())
	}
}

func TestHTTPClientPublicationRejectsWrongAcknowledgement(t *testing.T) {
	trust, fixtures := newTestTrust(t, 2)
	var gets atomic.Int32
	client := newHTTPTestClient(t, trust, fixtures, witnessRoundTripper(func(request *http.Request) (*http.Response, error) {
		if request.Method == http.MethodGet {
			gets.Add(1)
			return signedWitnessResponse(request, fixtures[witnessIndex(request.URL.Hostname())], GlobalIdentity, testIdentityID, "7", testHead, time.Now().UTC().Truncate(time.Second))
		}
		if request.URL.Hostname() == "w0.example" {
			return publicationAckResponse(request, http.StatusOK, true, "6", testHead), nil
		}
		if request.URL.Hostname() == "w1.example" {
			return nil, errors.New("one witness unavailable")
		}
		return publicationAckResponse(request, http.StatusOK, true, "7", testHead), nil
	}))
	_, err := client.PublishHistory(context.Background(), GlobalIdentity, testIdentityID, "7", testHead, []byte(`{"history":[]}`), time.Now().UTC().Truncate(time.Second))
	if !errors.Is(err, ErrQuorum) || gets.Load() != 0 {
		t.Fatalf("wrong ack counted toward publication quorum: err=%v GETs=%d", err, gets.Load())
	}
}

func TestHTTPClientPublicationRejectsMalformedAndOversizedBodies(t *testing.T) {
	trust, fixtures := newTestTrust(t, 2)
	var calls atomic.Int32
	client := newHTTPTestClient(t, trust, fixtures, witnessRoundTripper(func(request *http.Request) (*http.Response, error) {
		calls.Add(1)
		return nil, errors.New("should not send invalid body")
	}))
	now := time.Now().UTC().Truncate(time.Second)
	for name, body := range map[string][]byte{
		"malformed": []byte(`{"history":`),
		"duplicate": []byte(`{"history":[],"history":[]}`),
		"trailing":  []byte(`{"history":[]} {}`),
		"deep":      []byte(strings.Repeat("[", 66) + "0" + strings.Repeat("]", 66)),
		"oversized": append([]byte(`{"history":"`), append(bytes.Repeat([]byte{'x'}, maxGlobalHistoryBody), []byte(`"}`)...)...),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := client.PublishHistory(context.Background(), GlobalIdentity, testIdentityID, "7", testHead, body, now); !errors.Is(err, ErrInvalid) {
				t.Fatalf("invalid body accepted: %v", err)
			}
		})
	}
	if calls.Load() != 0 {
		t.Fatalf("invalid publication body reached network: requests=%d", calls.Load())
	}
}

func TestHTTPClientPublicationRejectsMalformedAndOversizedAcknowledgements(t *testing.T) {
	trust, fixtures := newTestTrust(t, 2)
	now := time.Now().UTC().Truncate(time.Second)
	for name, body := range map[string]string{
		"malformed": `{"accepted":true,"sequence":"7","head_hash":"` + testHead + `","unknown":true}`,
		"oversized": strings.Repeat("x", maxWitnessBody+1),
	} {
		t.Run(name, func(t *testing.T) {
			var gets atomic.Int32
			client := newHTTPTestClient(t, trust, fixtures, witnessRoundTripper(func(request *http.Request) (*http.Response, error) {
				if request.Method == http.MethodGet {
					gets.Add(1)
					return signedWitnessResponse(request, fixtures[witnessIndex(request.URL.Hostname())], GlobalIdentity, testIdentityID, "7", testHead, now)
				}
				return witnessResponse(request, http.StatusOK, body), nil
			}))
			if _, err := client.PublishHistory(context.Background(), GlobalIdentity, testIdentityID, "7", testHead, []byte(`{"history":[]}`), now); !errors.Is(err, ErrQuorum) {
				t.Fatalf("invalid acknowledgements unexpectedly met quorum: %v", err)
			}
			if gets.Load() != 0 {
				t.Fatalf("lookup ran without acknowledgement quorum: %d", gets.Load())
			}
		})
	}
}

func TestHTTPClientPublicationRequiresExactPostPublishLookupHead(t *testing.T) {
	trust, fixtures := newTestTrust(t, 2)
	now := time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)
	client := newHTTPTestClient(t, trust, fixtures, witnessRoundTripper(func(request *http.Request) (*http.Response, error) {
		if request.Method == http.MethodPut {
			return publicationAckResponse(request, http.StatusOK, true, "7", testHead), nil
		}
		return signedWitnessResponse(request, fixtures[witnessIndex(request.URL.Hostname())], GlobalIdentity, testIdentityID, "7", testHeadOther, now)
	}))
	if _, err := client.PublishHistory(context.Background(), GlobalIdentity, testIdentityID, "7", testHead, []byte(`{"history":[]}`), now); !errors.Is(err, ErrConflict) {
		t.Fatalf("mismatched signed lookup head was accepted: %v", err)
	}
}

func TestNewHTTPClientRequiresDistinctHTTPSOriginsBoundToPinnedKeys(t *testing.T) {
	trust, fixtures := newTestTrust(t, 2)
	client := &http.Client{Transport: witnessRoundTripper(func(request *http.Request) (*http.Response, error) {
		return witnessResponse(request, http.StatusOK, `{}`), nil
	})}
	tests := []struct {
		name      string
		endpoints []Endpoint
	}{
		{name: "http", endpoints: []Endpoint{{URL: "http://w0.example", WitnessID: fixtures[0].key.ID}, {URL: "https://w1.example", WitnessID: fixtures[1].key.ID}}},
		{name: "duplicate host", endpoints: []Endpoint{{URL: "https://w0.example", WitnessID: fixtures[0].key.ID}, {URL: "https://w0.example:9443", WitnessID: fixtures[1].key.ID}}},
		{name: "duplicate key", endpoints: []Endpoint{{URL: "https://w0.example", WitnessID: fixtures[0].key.ID}, {URL: "https://w1.example", WitnessID: fixtures[0].key.ID}}},
		{name: "unpinned key", endpoints: []Endpoint{{URL: "https://w0.example", WitnessID: fixtures[0].key.ID}, {URL: "https://w1.example", WitnessID: "iw_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"}}},
		{name: "query", endpoints: []Endpoint{{URL: "https://w0.example?x=y", WitnessID: fixtures[0].key.ID}, {URL: "https://w1.example", WitnessID: fixtures[1].key.ID}}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NewClient(trust, tc.endpoints, client); !errors.Is(err, ErrTrustSet) {
				t.Fatalf("invalid endpoint config accepted: %v", err)
			}
		})
	}
}

func newHTTPTestClient(t *testing.T, trust *TrustSet, fixtures []witnessFixture, transport http.RoundTripper) *Client {
	t.Helper()
	endpoints := make([]Endpoint, len(fixtures))
	for i, fixture := range fixtures {
		endpoints[i] = Endpoint{URL: "https://w" + string(rune('0'+i)) + ".example", WitnessID: fixture.key.ID}
	}
	client, err := NewClient(trust, endpoints, &http.Client{Transport: transport, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func witnessIndex(host string) int {
	if strings.HasPrefix(host, "w") && len(host) > 1 {
		return int(host[1] - '0')
	}
	return -1
}

func witnessResponse(request *http.Request, status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body)), ContentLength: int64(len(body)), Request: request}
}

func publicationAckResponse(request *http.Request, status int, accepted bool, sequence, head string) *http.Response {
	body, _ := json.Marshal(map[string]any{"accepted": accepted, "sequence": sequence, "head_hash": head})
	return witnessResponse(request, status, string(body))
}

func signedWitnessResponse(request *http.Request, fixture witnessFixture, kind SubjectKind, id, sequence, head string, now time.Time) (*http.Response, error) {
	return signedWitnessResponseForNonce(request, fixture, kind, id, sequence, head, request.URL.Query().Get("nonce"), now)
}

func signedWitnessResponseForNonce(request *http.Request, fixture witnessFixture, kind SubjectKind, id, sequence, head, nonce string, now time.Time) (*http.Response, error) {
	checkpoint := Checkpoint{
		SubjectKind: kind, SubjectID: id, Sequence: sequence, HeadHash: head, Nonce: nonce,
		IssuedAt:  now.UTC().Truncate(time.Second).Format(time.RFC3339),
		ExpiresAt: now.UTC().Truncate(time.Second).Add(time.Minute).Format(time.RFC3339),
	}
	receipt, err := SignReceipt(checkpoint, fixture.private)
	if err != nil {
		return nil, err
	}
	body, err := json.Marshal(receipt)
	if err != nil {
		return nil, err
	}
	return witnessResponse(request, http.StatusOK, string(body)), nil
}

func TestLookupRejectsQuorumThatExpiresDuringCollection(t *testing.T) {
	trust, fixtures := newTestTrust(t, 2)
	issued := time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)
	// Each receipt is valid at request start. Even one clock tick spent
	// collecting and verifying the replies consumes the remaining lifetime.
	now := issued.Add(time.Minute - time.Nanosecond)
	client := newHTTPTestClient(t, trust, fixtures, witnessRoundTripper(func(request *http.Request) (*http.Response, error) {
		return signedWitnessResponse(request, fixtures[witnessIndex(request.URL.Hostname())], GlobalIdentity, testIdentityID, "7", testHead, issued)
	}))
	if err := client.VerifyFreshness(context.Background(), GlobalIdentity, testIdentityID, "7", testHead, now); !errors.Is(err, ErrExpired) {
		t.Fatalf("accepted an expired quorum at lookup completion: %v", err)
	}
}

func TestPublicationRetryRequiresFreshQuorumAfterPartialAcceptance(t *testing.T) {
	trust, fixtures := newTestTrust(t, 2)
	now := time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)
	// Witnesses retain the history across client restarts. On the second
	// attempt two witnesses have it, but only one acknowledges this PUT.
	var accepted [3]atomic.Bool
	var gets atomic.Int32
	for _, attempt := range []struct {
		online   [3]bool
		wantErr  error
		wantGets int32
	}{
		{[3]bool{true, false, false}, ErrQuorum, 0},
		{[3]bool{false, true, false}, ErrQuorum, 0},
		{[3]bool{true, true, false}, nil, 3},
	} {
		client := newHTTPTestClient(t, trust, fixtures, witnessRoundTripper(func(req *http.Request) (*http.Response, error) {
			i := witnessIndex(req.URL.Hostname())
			if req.Method == http.MethodGet {
				gets.Add(1)
			}
			if !attempt.online[i] {
				return nil, errors.New("witness offline")
			}
			if req.Method == http.MethodPut {
				accepted[i].Store(true)
				return publicationAckResponse(req, http.StatusOK, true, "7", testHead), nil
			}
			if !accepted[i].Load() {
				return witnessResponse(req, http.StatusNotFound, ""), nil
			}
			return signedWitnessResponse(req, fixtures[i], GlobalIdentity, testIdentityID, "7", testHead, now)
		}))
		statuses, err := client.PublishHistory(context.Background(), GlobalIdentity, testIdentityID, "7", testHead, []byte(`{"history":[]}`), now)
		if !errors.Is(err, attempt.wantErr) || gets.Load() != attempt.wantGets || len(statuses) != len(fixtures) {
			t.Fatalf("online=%v statuses=%+v err=%v GETs=%d", attempt.online, statuses, err, gets.Load())
		}
		for i, status := range statuses {
			if status.Success != attempt.online[i] || (status.Success && !accepted[i].Load()) {
				t.Fatalf("online=%v unexpected status %+v", attempt.online, status)
			}
		}
	}
}
