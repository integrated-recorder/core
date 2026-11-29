package identitywitness

import (
	"bytes"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
)

const maxClientConfigBytes = 32 << 10

type clientConfig struct {
	Threshold int             `json:"threshold"`
	Witnesses []witnessConfig `json:"witnesses"`
}

type witnessConfig struct {
	URL       string `json:"url"`
	PublicKey string `json:"public_key"`
}

// NewClientFromJSON parses an out-of-band operator configuration. Public keys
// are the trust roots; endpoints are transport locations and cannot introduce
// their own trust. Unknown fields and non-canonical key encodings fail closed.
func NewClientFromJSON(raw string, httpClient *http.Client) (*Client, error) {
	if strings.TrimSpace(raw) == "" || len(raw) > maxClientConfigBytes {
		return nil, ErrTrustSet
	}
	if rejectDuplicateJSONKeys([]byte(raw)) != nil {
		return nil, ErrTrustSet
	}
	decoder := json.NewDecoder(bytes.NewBufferString(raw))
	decoder.DisallowUnknownFields()
	var config clientConfig
	if decoder.Decode(&config) != nil || decoder.Decode(&struct{}{}) != io.EOF {
		return nil, ErrTrustSet
	}
	if config.Threshold < 2 || len(config.Witnesses) < config.Threshold || len(config.Witnesses) > maxWitnessEndpoints {
		return nil, ErrTrustSet
	}
	keys := make([]WitnessKey, 0, len(config.Witnesses))
	endpoints := make([]Endpoint, 0, len(config.Witnesses))
	for _, item := range config.Witnesses {
		if strings.TrimSpace(item.URL) != item.URL || strings.TrimSpace(item.PublicKey) != item.PublicKey {
			return nil, ErrTrustSet
		}
		publicKey, err := base64.RawURLEncoding.DecodeString(item.PublicKey)
		if err != nil || len(publicKey) != ed25519.PublicKeySize || base64.RawURLEncoding.EncodeToString(publicKey) != item.PublicKey {
			return nil, ErrTrustSet
		}
		key := ed25519.PublicKey(publicKey)
		id, err := KeyID(key)
		if err != nil {
			return nil, ErrTrustSet
		}
		keys = append(keys, WitnessKey{ID: id, PublicKey: key})
		endpoints = append(endpoints, Endpoint{URL: item.URL, WitnessID: id})
	}
	trust, err := NewTrustSet(keys, config.Threshold)
	if err != nil {
		return nil, err
	}
	client, err := NewClient(trust, endpoints, httpClient)
	if err != nil {
		return nil, errors.Join(ErrTrustSet, err)
	}
	return client, nil
}
