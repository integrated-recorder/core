package identitywitness

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	maxWitnessEndpoints   = 16
	maxWitnessBody        = 16 << 10
	maxGlobalHistoryBody  = 4 << 20
	maxOwnerHistoryBody   = 16 << 20
	defaultWitnessTimeout = 5 * time.Second
	maxWitnessTimeout     = 15 * time.Second
)

// Endpoint binds one HTTPS witness origin to one key already pinned in the
// supplied TrustSet. Hostnames must be distinct; ports on the same hostname
// do not count as independent endpoints.
type Endpoint struct {
	URL       string
	WitnessID string
}

type witnessEndpoint struct {
	base  *url.URL
	host  string
	keyID string
}

// Status exposes only a sanitized endpoint identifier and result code.
type Status struct {
	Host    string `json:"host"`
	Success bool   `json:"success"`
	Code    string `json:"code,omitempty"`
}

// Client obtains nonce-bound checkpoint receipts over HTTPS. A configured
// endpoint can only speak as the independently pinned key bound to it.
type Client struct {
	trust     *TrustSet
	endpoints []witnessEndpoint
	http      *http.Client
}

// FreshnessVerifier is implemented by Client and may be substituted with a
// deterministic verifier in package tests. Production callers must supply a
// configured independent witness client; nil must be treated as unavailable.
type FreshnessVerifier interface {
	VerifyFreshness(context.Context, SubjectKind, string, string, string, time.Time) error
}

// HistoryPublisher distributes one already signed public history to the
// independently configured witness set, then verifies that a threshold has
// durably observed the exact expected head.
type HistoryPublisher interface {
	PublishHistory(context.Context, SubjectKind, string, string, string, []byte, time.Time) ([]Status, error)
}

type endpointResult struct {
	status   Status
	receipt  Receipt
	valid    bool
	conflict bool
}

// CheckpointLookup provides the exact head and signed expiry to consumers
// that may retain an authorization decision beyond the instant of lookup.
type CheckpointLookup interface {
	Lookup(context.Context, SubjectKind, string, string, string, time.Time) (Checkpoint, []Status, error)
}

// NewClient validates endpoint uniqueness and public-key binding. It does not
// establish that different keys or hosts have different human operators.
func NewClient(trust *TrustSet, endpoints []Endpoint, client *http.Client) (*Client, error) {
	if trust == nil || len(trust.keys) < 2 || len(endpoints) < trust.threshold || len(endpoints) > maxWitnessEndpoints {
		return nil, ErrTrustSet
	}
	parsedEndpoints := make([]witnessEndpoint, 0, len(endpoints))
	seenHosts := make(map[string]struct{}, len(endpoints))
	seenKeys := make(map[string]struct{}, len(endpoints))
	for _, configured := range endpoints {
		parsed, err := url.Parse(strings.TrimSpace(configured.URL))
		if err != nil || parsed.Scheme != "https" || parsed.Host == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" || parsed.Path != "" && parsed.Path != "/" {
			return nil, ErrTrustSet
		}
		host := strings.ToLower(strings.TrimSuffix(parsed.Hostname(), "."))
		if host == "" || configured.WitnessID == "" {
			return nil, ErrTrustSet
		}
		if _, exists := trust.keys[configured.WitnessID]; !exists {
			return nil, ErrTrustSet
		}
		if _, exists := seenHosts[host]; exists {
			return nil, ErrTrustSet
		}
		if _, exists := seenKeys[configured.WitnessID]; exists {
			return nil, ErrTrustSet
		}
		seenHosts[host] = struct{}{}
		seenKeys[configured.WitnessID] = struct{}{}
		parsed.Path = ""
		parsed.RawPath = ""
		parsedEndpoints = append(parsedEndpoints, witnessEndpoint{base: parsed, host: host, keyID: configured.WitnessID})
	}
	if client == nil {
		client = &http.Client{}
	} else {
		copyClient := *client
		client = &copyClient
	}
	if client.Timeout <= 0 || client.Timeout > maxWitnessTimeout {
		client.Timeout = defaultWitnessTimeout
	}
	// A witness endpoint must not redirect to a different trust boundary.
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &Client{trust: trust, endpoints: parsedEndpoints, http: client}, nil
}

// Lookup obtains a fresh checkpoint for the exact expected authority head.
// It queries all configured endpoints concurrently and accepts only a
// threshold of distinct pinned signatures bound to a fresh random challenge.
func (c *Client) Lookup(ctx context.Context, kind SubjectKind, subjectID, sequence, headHash string, now time.Time) (Checkpoint, []Status, error) {
	started := time.Now()
	if c == nil || c.trust == nil || ctx == nil || ctx.Err() != nil || now.IsZero() || !validSubject(kind, subjectID) || !validSequence(sequence) || !headPattern.MatchString(headHash) {
		return Checkpoint{}, nil, ErrInvalid
	}
	nonce, err := NewNonce()
	if err != nil {
		return Checkpoint{}, nil, ErrInvalid
	}
	results := make(chan endpointResult, len(c.endpoints))
	for _, endpoint := range c.endpoints {
		endpoint := endpoint
		go func() {
			results <- c.lookupEndpoint(ctx, endpoint, kind, subjectID, nonce, now)
		}()
	}
	receipts := make([]Receipt, 0, len(c.endpoints))
	statuses := make([]Status, 0, len(c.endpoints))
	conflict := false
	for range c.endpoints {
		select {
		case <-ctx.Done():
			return Checkpoint{}, statuses, ctx.Err()
		case response := <-results:
			statuses = append(statuses, response.status)
			conflict = conflict || response.conflict
			if response.valid {
				receipts = append(receipts, response.receipt)
			}
		}
	}
	sort.Slice(statuses, func(i, j int) bool { return statuses[i].Host < statuses[j].Host })
	// An authenticated witness that explicitly reports stale or frozen durable
	// history vetoes a quorum, even when other witnesses agree on a checkpoint.
	// The response body is intentionally ignored: it is not authenticated and
	// may contain sensitive server details.
	if conflict {
		return Checkpoint{}, statuses, ErrConflict
	}
	checkpoint, verifyErr := VerifyQuorum(c.trust, receipts, kind, subjectID, sequence, headHash, nonce, now)
	if verifyErr != nil {
		return Checkpoint{}, statuses, verifyErr
	}
	// Keep the caller's clock domain but charge the full monotonic elapsed
	// time, including waiting for a possible veto and signature verification.
	if err := ctx.Err(); err != nil {
		return Checkpoint{}, statuses, err
	}
	if err := validateCheckpoint(checkpoint, now.Add(time.Since(started)), true); err != nil {
		return Checkpoint{}, statuses, err
	}
	return checkpoint, statuses, nil
}

// VerifyFreshness requires a fresh witness quorum for one exact signed-history
// head. It deliberately does not cache successful results.
func (c *Client) VerifyFreshness(ctx context.Context, kind SubjectKind, subjectID, sequence, headHash string, now time.Time) error {
	_, _, err := c.Lookup(ctx, kind, subjectID, sequence, headHash, now)
	return err
}

// PublishHistory sends a bounded, strict JSON history bundle to every pinned
// HTTPS witness endpoint. HTTP 409 from any endpoint vetoes publication. At
// least the configured threshold must acknowledge the exact requested head,
// followed by a signed nonce-bound lookup quorum for that same head.
func (c *Client) PublishHistory(ctx context.Context, kind SubjectKind, subjectID, sequence, headHash string, body []byte, now time.Time) ([]Status, error) {
	started := time.Now()
	if c == nil || c.trust == nil || ctx == nil || ctx.Err() != nil || now.IsZero() || !validSubject(kind, subjectID) || !validSequence(sequence) || !headPattern.MatchString(headHash) {
		return nil, ErrInvalid
	}
	limit := 0
	switch kind {
	case GlobalIdentity:
		limit = maxGlobalHistoryBody
	case OwnerSubject:
		limit = maxOwnerHistoryBody
	default:
		return nil, ErrInvalid
	}
	if len(body) == 0 || len(body) > limit || !strictJSONObject(body) {
		return nil, ErrInvalid
	}
	immutableBody := append([]byte(nil), body...)
	results := make(chan endpointResult, len(c.endpoints))
	for _, endpoint := range c.endpoints {
		endpoint := endpoint
		go func() {
			results <- c.publishEndpoint(ctx, endpoint, kind, subjectID, sequence, headHash, immutableBody)
		}()
	}
	statuses := make([]Status, 0, len(c.endpoints))
	acks := 0
	conflict := false
	for range c.endpoints {
		select {
		case <-ctx.Done():
			return statuses, ctx.Err()
		case result := <-results:
			statuses = append(statuses, result.status)
			conflict = conflict || result.conflict
			if result.valid {
				acks++
			}
		}
	}
	sort.Slice(statuses, func(i, j int) bool { return statuses[i].Host < statuses[j].Host })
	if conflict {
		return statuses, ErrConflict
	}
	if acks < c.trust.threshold {
		return statuses, ErrQuorum
	}
	if _, _, err := c.Lookup(ctx, kind, subjectID, sequence, headHash, now.Add(time.Since(started))); err != nil {
		return statuses, err
	}
	return statuses, nil
}

func (c *Client) publishEndpoint(ctx context.Context, endpoint witnessEndpoint, kind SubjectKind, subjectID, sequence, headHash string, body []byte) endpointResult {
	result := endpointResult{status: Status{Host: endpoint.host}}
	requestURL := *endpoint.base
	requestURL.Path = "/v1/histories/" + string(kind) + "/" + url.PathEscape(subjectID)
	request, err := http.NewRequestWithContext(ctx, http.MethodPut, requestURL.String(), bytes.NewReader(body))
	if err != nil {
		result.status.Code = "request_invalid"
		return result
	}
	request.Header.Set("Accept", "application/json")
	request.Header.Set("Content-Type", "application/json")
	response, err := c.http.Do(request)
	if err != nil {
		result.status.Code = "transport_failed"
		return result
	}
	defer response.Body.Close()
	if response.StatusCode == http.StatusConflict {
		result.status.Code = "history_conflict"
		result.conflict = true
		return result
	}
	if response.StatusCode != http.StatusOK {
		result.status.Code = "http_status"
		return result
	}
	if response.ContentLength > maxWitnessBody {
		result.status.Code = "response_too_large"
		return result
	}
	ackBody, err := io.ReadAll(io.LimitReader(response.Body, maxWitnessBody+1))
	if err != nil || len(ackBody) == 0 || len(ackBody) > maxWitnessBody {
		result.status.Code = "response_invalid"
		return result
	}
	var ack publicationAck
	decoder := json.NewDecoder(bytes.NewReader(ackBody))
	decoder.DisallowUnknownFields()
	if !strictWitnessObject(ackBody) || decoder.Decode(&ack) != nil || decoder.Decode(&struct{}{}) != io.EOF {
		result.status.Code = "response_invalid"
		return result
	}
	if !ack.Accepted || ack.Sequence != sequence || ack.HeadHash != headHash {
		result.status.Code = "ack_mismatch"
		return result
	}
	result.status.Success = true
	result.valid = true
	return result
}

type publicationAck struct {
	Accepted bool   `json:"accepted"`
	Sequence string `json:"sequence"`
	HeadHash string `json:"head_hash"`
}

// strictJSONObject checks JSON syntax, UTF-8, duplicate keys, a top-level
// object, trailing data, and bounded nesting before any typed decoding.
func strictJSONObject(data []byte) bool {
	return checkJSONObject(data, false)
}

// encoding/json case-folds struct keys, including Unicode aliases. Witness
// receipts, acknowledgements and trust configuration use only lowercase
// ASCII field names. Opaque signed history payloads retain their own schema.
func strictWitnessObject(data []byte) bool {
	return checkJSONObject(data, true)
}

func checkJSONObject(data []byte, witnessFields bool) bool {
	validKey := func(key string) bool {
		if !witnessFields {
			return true
		}
		for _, c := range key {
			if c != '_' && (c < 'a' || c > 'z') {
				return false
			}
		}
		return key != ""
	}
	if len(data) == 0 || !utf8.Valid(data) {
		return false
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var walk func(int) error
	walk = func(depth int) error {
		if depth > 64 {
			return ErrInvalid
		}
		token, err := decoder.Token()
		if err != nil {
			return err
		}
		delim, ok := token.(json.Delim)
		if !ok {
			return nil
		}
		switch delim {
		case '{':
			seen := make(map[string]struct{})
			for decoder.More() {
				keyToken, err := decoder.Token()
				if err != nil {
					return err
				}
				key, ok := keyToken.(string)
				if !ok || !validKey(key) {
					return ErrInvalid
				}
				if _, exists := seen[key]; exists {
					return ErrInvalid
				}
				seen[key] = struct{}{}
				if err := walk(depth + 1); err != nil {
					return err
				}
			}
			_, err := decoder.Token()
			return err
		case '[':
			for decoder.More() {
				if err := walk(depth + 1); err != nil {
					return err
				}
			}
			_, err := decoder.Token()
			return err
		default:
			return ErrInvalid
		}
	}
	first, err := decoder.Token()
	if err != nil || first != json.Delim('{') {
		return false
	}
	// The opening object token was consumed above; walk its contents directly.
	seen := make(map[string]struct{})
	for decoder.More() {
		keyToken, err := decoder.Token()
		if err != nil {
			return false
		}
		key, ok := keyToken.(string)
		if !ok || !validKey(key) {
			return false
		}
		if _, exists := seen[key]; exists {
			return false
		}
		seen[key] = struct{}{}
		if err := walk(1); err != nil {
			return false
		}
	}
	close, err := decoder.Token()
	if err != nil || close != json.Delim('}') {
		return false
	}
	return errors.Is(mustToken(decoder), io.EOF)
}

func mustToken(decoder *json.Decoder) error {
	_, err := decoder.Token()
	return err
}

func (c *Client) lookupEndpoint(ctx context.Context, endpoint witnessEndpoint, kind SubjectKind, subjectID, nonce string, now time.Time) endpointResult {
	result := endpointResult{status: Status{Host: endpoint.host}}
	requestURL := *endpoint.base
	requestURL.Path = "/v1/checkpoints/" + string(kind) + "/" + url.PathEscape(subjectID)
	query := requestURL.Query()
	query.Set("nonce", nonce)
	requestURL.RawQuery = query.Encode()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, requestURL.String(), nil)
	if err != nil {
		result.status.Code = "request_invalid"
		return result
	}
	request.Header.Set("Accept", "application/json")
	response, err := c.http.Do(request)
	if err != nil {
		result.status.Code = "transport_failed"
		return result
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		if response.StatusCode == http.StatusConflict {
			result.status.Code = "history_conflict"
			result.conflict = true
		} else {
			result.status.Code = "http_status"
		}
		return result
	}
	if response.ContentLength > maxWitnessBody {
		result.status.Code = "response_too_large"
		return result
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, maxWitnessBody+1))
	if err != nil || len(body) == 0 || len(body) > maxWitnessBody {
		result.status.Code = "response_invalid"
		return result
	}
	receipt, err := ValidateWireJSON(body)
	if err != nil {
		result.status.Code = "response_invalid"
		return result
	}
	if receipt.Checkpoint.WitnessID != endpoint.keyID {
		result.status.Code = "witness_key_mismatch"
		return result
	}
	checkpoint := receipt.Checkpoint
	if err := validateCheckpoint(checkpoint, now, true); err != nil {
		if errors.Is(err, ErrExpired) {
			result.status.Code = "checkpoint_stale"
		} else {
			result.status.Code = "checkpoint_invalid"
		}
		return result
	}
	publicKey := c.trust.keys[endpoint.keyID]
	signature, err := base64.RawURLEncoding.DecodeString(receipt.Signature)
	canonical, canonicalErr := CanonicalCheckpoint(checkpoint)
	if err != nil || len(signature) != ed25519.SignatureSize || base64.RawURLEncoding.EncodeToString(signature) != receipt.Signature || canonicalErr != nil || !ed25519.Verify(publicKey, append([]byte(signDomain), canonical...), signature) {
		result.status.Code = "signature_invalid"
		return result
	}
	result.status.Success = true
	result.receipt = receipt
	result.valid = true
	return result
}

// ExcludingWitness returns a recovery-only client that cannot count the
// restored endpoint towards its own verification. The threshold is unchanged.
func (c *Client) ExcludingWitness(id string) (*Client, error) {
	if c == nil || c.trust == nil {
		return nil, ErrTrustSet
	}
	peers := make([]witnessEndpoint, 0, len(c.endpoints))
	for _, endpoint := range c.endpoints {
		if endpoint.keyID != id {
			peers = append(peers, endpoint)
		}
	}
	if len(peers) != len(c.endpoints)-1 || len(peers) < c.trust.threshold {
		return nil, ErrTrustSet
	}
	return &Client{trust: c.trust, endpoints: peers, http: c.http}, nil
}
