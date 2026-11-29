package identitywitness

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestLegacyTransitionSignatureBindsExactAnchor(t *testing.T) {
	pub, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	other, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 11, 29, 12, 34, 56, 0, time.UTC)
	transition, err := SignLegacyTransition(GlobalIdentity, "gi_abcdefghijklmnopqrstuv", "42", "sha256:"+strings.Repeat("a", 64), "sha256:"+strings.Repeat("b", 64), now, private)
	if err != nil {
		t.Fatal(err)
	}
	if err := VerifyLegacyTransition(transition, pub); err != nil {
		t.Fatalf("verify signed transition: %v", err)
	}
	if err := VerifyLegacyTransition(transition, other); err == nil {
		t.Fatal("wrong recovery root verified transition")
	}
	mutations := []func(*LegacyTransition){
		func(v *LegacyTransition) { v.SubjectID = "gi_abcdefghijklmnopqrstuw" },
		func(v *LegacyTransition) { v.Sequence = "41" },
		func(v *LegacyTransition) { v.HeadHash = "sha256:" + strings.Repeat("c", 64) },
		func(v *LegacyTransition) { v.HistoryHash = "sha256:" + strings.Repeat("d", 64) },
		func(v *LegacyTransition) { v.IssuedAt = now.Add(time.Second).Format(time.RFC3339) },
		func(v *LegacyTransition) { v.SubjectKind = OwnerSubject },
		func(v *LegacyTransition) { v.Signature = "!" },
	}
	for i, mutate := range mutations {
		changed := transition
		mutate(&changed)
		if err := VerifyLegacyTransition(changed, pub); err == nil {
			t.Fatalf("mutation %d verified", i)
		}
	}
}

func TestLegacyTransitionRejectsMalformedFieldsAndCanonicalDigestInput(t *testing.T) {
	pub, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	valid, err := SignLegacyTransition(GlobalIdentity, "gi_abcdefghijklmnopqrstuv", "0", "sha256:"+strings.Repeat("a", 64), "sha256:"+strings.Repeat("b", 64), time.Now().UTC().Truncate(time.Second), private)
	if err != nil {
		t.Fatal(err)
	}
	for _, mutate := range []func(*LegacyTransition){
		func(v *LegacyTransition) { v.Version = "unknown" },
		func(v *LegacyTransition) { v.SubjectID = "owner" },
		func(v *LegacyTransition) { v.Sequence = "01" },
		func(v *LegacyTransition) { v.HeadHash = "SHA256:bad" },
		func(v *LegacyTransition) { v.HistoryHash = "sha256:bad" },
		func(v *LegacyTransition) { v.IssuedAt = "2026-11-29T12:34:56+00:00" },
	} {
		candidate := valid
		mutate(&candidate)
		if err := VerifyLegacyTransition(candidate, pub); err == nil {
			t.Fatal("malformed transition accepted")
		}
	}
	if _, err := LegacyHistoryDigest([]byte(`{"b":2}`)); err == nil {
		t.Fatal("numeric JSON accepted by canonical profile")
	}
	if _, err := LegacyHistoryDigest([]byte(`{"a":1,"a":2}`)); err == nil {
		t.Fatal("duplicate JSON property accepted")
	}
	first, err := LegacyHistoryDigest([]byte(`{"a":"x","b":"y"}`))
	if err != nil {
		t.Fatal(err)
	}
	second, err := LegacyHistoryDigest([]byte(" { \"b\" : \"y\", \"a\" : \"x\" } "))
	if err != nil || first != second {
		t.Fatalf("canonical digest differs: %q %q err=%v", first, second, err)
	}
	encoded, err := json.Marshal(valid)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := LegacyHistoryDigest(encoded); err != nil {
		t.Fatalf("valid transition JSON digest: %v", err)
	}
}
