package identitywitness

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
)

func TestNewClientFromJSONPinsKeysAndRejectsAmbiguousConfiguration(t *testing.T) {
	var witnesses []witnessConfig
	for index := 0; index < 3; index++ {
		publicKey, _, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		witnesses = append(witnesses, witnessConfig{URL: "https://witness-" + string(rune('a'+index)) + ".example", PublicKey: base64.RawURLEncoding.EncodeToString(publicKey)})
	}
	encoded, err := json.Marshal(clientConfig{Threshold: 2, Witnesses: witnesses})
	if err != nil {
		t.Fatal(err)
	}
	client, err := NewClientFromJSON(string(encoded), nil)
	if err != nil || client == nil || len(client.endpoints) != 3 {
		t.Fatalf("valid pinned trust configuration rejected: client=%v err=%v", client, err)
	}

	duplicatePublic, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	duplicate := clientConfig{Threshold: 2, Witnesses: []witnessConfig{
		{URL: "https://one.example", PublicKey: base64.RawURLEncoding.EncodeToString(duplicatePublic)},
		{URL: "https://two.example", PublicKey: base64.RawURLEncoding.EncodeToString(duplicatePublic)},
	}}
	duplicateJSON, _ := json.Marshal(duplicate)
	if _, err := NewClientFromJSON(string(duplicateJSON), nil); err == nil {
		t.Fatal("duplicate witness trust root accepted")
	}
	for _, invalid := range []string{
		strings.Replace(string(encoded), `"threshold":`, `"Threshold":3,"threshold":`, 1),
		strings.Replace(string(encoded), `"public_key":`, `"PUBLIC_KEY":`, 1),
		`{"threshold":2,"witnesses":[],"extra":true}`,
		`{"threshold":2,"threshold":3,"witnesses":[]}`,
		`{"threshold":2,"witnesses":[]} {}`,
		strings.Repeat(" ", maxClientConfigBytes+1),
	} {
		if _, err := NewClientFromJSON(invalid, nil); err == nil {
			t.Fatal("malformed witness trust configuration accepted")
		}
	}
}
