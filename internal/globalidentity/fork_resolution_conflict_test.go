package globalidentity

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"testing"

	"github.com/integrated-recorder/core/internal/identityprotocol"
)

func TestRecoveryRootResolvesConflictingForkDecisionsAndRetainsEvidence(t *testing.T) {
	genesis, genesisSignature, userHandle, credential, challenge := testGenesis(t)
	identity, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := identity.CreateGenesis(genesis, genesisSignature, userHandle, credential, challenge); err != nil {
		t.Fatal(err)
	}
	initial, _, err := identity.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	first, firstSignature, _ := signNodeDelegate(t, initial.IdentityID, "1", initial.HeadHash, bytes.Repeat([]byte{0x71}, 32))
	second, secondSignature, _ := signNodeDelegate(t, initial.IdentityID, "1", initial.HeadHash, bytes.Repeat([]byte{0x72}, 32))
	if err := identity.ApplyNodeEvent(first, firstSignature); err != nil {
		t.Fatal(err)
	}
	if err := identity.ApplyNodeEvent(second, secondSignature); !errors.Is(err, ErrIdentityFork) {
		t.Fatalf("competing signed successor did not freeze identity: %v", err)
	}
	forked := mustExportHistory(t, identity)
	rootKey := rootRecoveryPrivateKey(t)
	stores := make([]*Store, 2)
	for index := range stores {
		stores[index], err = Open(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		if err := stores[index].CreateGenesis(genesis, genesisSignature, userHandle, credential, challenge); err != nil {
			t.Fatal(err)
		}
		if err := stores[index].ImportHistory(forked, ""); err != nil && !errors.Is(err, ErrIdentityFork) {
			t.Fatalf("import fork into store %d: %v", index, err)
		}
		choice, err := stores[index].ForkChoices()
		if err != nil || len(choice) != 1 {
			t.Fatalf("initial choices=%+v err=%v", choice, err)
		}
		selected := choice[0].FirstHeadHash
		if index == 1 {
			selected = choice[0].SecondHeadHash
		}
		decision, signature := signIdentityEvent(t, rootKey, initial.IdentityID, "2", &selected, "fork_resolve", map[string]any{
			"fork_id": choice[0].ForkID, "previous_event_hash": choice[0].PreviousHash,
			"first_head_hash": choice[0].FirstHeadHash, "second_head_hash": choice[0].SecondHeadHash,
			"selected_head_hash": selected,
		})
		if err := stores[index].ApplyForkResolution(decision, signature); err != nil {
			t.Fatalf("apply decision %d: %v", index, err)
		}
	}
	if err := stores[0].ImportHistory(mustExportHistory(t, stores[1]), ""); !errors.Is(err, ErrIdentityFork) {
		t.Fatalf("opposing valid root decisions must freeze identity: %v", err)
	}
	before, exists, err := stores[0].Snapshot()
	if err != nil || !exists || !before.Frozen {
		t.Fatalf("conflict was not frozen: snapshot=%+v exists=%v err=%v", before, exists, err)
	}
	choices, err := stores[0].ForkChoices()
	if err != nil || len(choices) != 1 || !choices[0].ResolutionConflict {
		t.Fatalf("expected explicit resolution-conflict choice: %+v err=%v", choices, err)
	}
	choice := choices[0]
	makePayload := func(selectedHead, selectedResolution string) map[string]any {
		return map[string]any{
			"fork_id":                        choice.ResolutionForkID,
			"previous_event_hash":            choice.ResolutionParentHash,
			"conflict_fork_id":               choice.ForkID,
			"conflict_previous_event_hash":   choice.PreviousHash,
			"first_head_hash":                choice.FirstHeadHash,
			"second_head_hash":               choice.SecondHeadHash,
			"selected_head_hash":             selectedHead,
			"first_resolution_event_hash":    choice.FirstResolutionEventHash,
			"second_resolution_event_hash":   choice.SecondResolutionEventHash,
			"selected_resolution_event_hash": selectedResolution,
		}
	}
	selectedHead, selectedResolution := choice.FirstHeadHash, choice.FirstResolutionEventHash
	if selectedHead == choice.FirstResolutionEventHash && selectedHead != choice.FirstHeadHash {
		t.Fatal("fixture expected decision event at selected branch head")
	}
	valid, validSignature := signIdentityEvent(t, rootKey, initial.IdentityID, "3", &selectedHead, "fork_resolution_resolve", makePayload(selectedHead, selectedResolution))

	badPayload := makePayload(selectedHead, choice.SecondResolutionEventHash)
	badChoice, badSignature := signIdentityEvent(t, rootKey, initial.IdentityID, "3", &selectedHead, "fork_resolution_resolve", badPayload)
	if err := stores[0].ApplyForkResolution(badChoice, badSignature); !errors.Is(err, ErrForkResolutionInvalid) {
		t.Fatalf("mismatched selected decision accepted: %v", err)
	}
	missingField := makePayload(selectedHead, selectedResolution)
	delete(missingField, "selected_resolution_event_hash")
	missing, missingSignature := signIdentityEvent(t, rootKey, initial.IdentityID, "3", &selectedHead, "fork_resolution_resolve", missingField)
	if err := stores[0].ApplyForkResolution(missing, missingSignature); !errors.Is(err, ErrForkResolutionInvalid) {
		t.Fatalf("missing conflict evidence accepted: %v", err)
	}
	extraField := makePayload(selectedHead, selectedResolution)
	extraField["unreviewed_choice"] = true
	extra, extraSignature := signIdentityEvent(t, rootKey, initial.IdentityID, "3", &selectedHead, "fork_resolution_resolve", extraField)
	if err := stores[0].ApplyForkResolution(extra, extraSignature); !errors.Is(err, ErrForkResolutionInvalid) {
		t.Fatalf("extra conflict field accepted: %v", err)
	}
	wrongFork := makePayload(selectedHead, selectedResolution)
	wrongFork["conflict_fork_id"] = choice.FirstResolutionEventHash
	wrongForkEvent, wrongForkSignature := signIdentityEvent(t, rootKey, initial.IdentityID, "3", &selectedHead, "fork_resolution_resolve", wrongFork)
	if err := stores[0].ApplyForkResolution(wrongForkEvent, wrongForkSignature); !errors.Is(err, ErrForkResolutionInvalid) {
		t.Fatalf("wrong conflict fork accepted: %v", err)
	}
	wrongSource := makePayload(selectedHead, selectedResolution)
	wrongSource["fork_id"] = choice.SecondResolutionEventHash
	wrongSourceEvent, wrongSourceSignature := signIdentityEvent(t, rootKey, initial.IdentityID, "3", &selectedHead, "fork_resolution_resolve", wrongSource)
	if err := stores[0].ApplyForkResolution(wrongSourceEvent, wrongSourceSignature); !errors.Is(err, ErrForkResolutionInvalid) {
		t.Fatalf("wrong source fork accepted: %v", err)
	}
	_, nonRoot, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	nonRootChoice, nonRootSignature := signIdentityEvent(t, nonRoot, initial.IdentityID, "3", &selectedHead, "fork_resolution_resolve", makePayload(selectedHead, selectedResolution))
	if err := stores[0].ApplyForkResolution(nonRootChoice, nonRootSignature); !errors.Is(err, ErrForkResolutionInvalid) {
		t.Fatalf("non-root second-stage signer accepted: %v", err)
	}
	afterRejected, _, err := stores[0].Snapshot()
	if err != nil || !afterRejected.Frozen || afterRejected.HeadHash != before.HeadHash {
		t.Fatalf("rejected choices changed frozen state: before=%+v after=%+v err=%v", before, afterRejected, err)
	}
	other, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := other.CreateGenesis(genesis, genesisSignature, userHandle, credential, challenge); err != nil {
		t.Fatal(err)
	}
	otherInitial, _, _ := other.Snapshot()
	otherFirst, otherFirstSig, _ := signNodeDelegate(t, otherInitial.IdentityID, "1", otherInitial.HeadHash, bytes.Repeat([]byte{0x31}, 32))
	otherSecond, otherSecondSig, _ := signNodeDelegate(t, otherInitial.IdentityID, "1", otherInitial.HeadHash, bytes.Repeat([]byte{0x32}, 32))
	if err := other.ApplyNodeEvent(otherFirst, otherFirstSig); err != nil {
		t.Fatal(err)
	}
	if err := other.ApplyNodeEvent(otherSecond, otherSecondSig); !errors.Is(err, ErrIdentityFork) {
		t.Fatalf("other identity fixture did not freeze: %v", err)
	}
	if err := other.ApplyForkResolution(valid, validSignature); !errors.Is(err, ErrForkResolutionInvalid) {
		t.Fatalf("resolution replayed against unrelated fork state: %v", err)
	}
	if err := stores[0].ApplyForkResolution(valid, validSignature); err != nil {
		t.Fatalf("apply explicit second-stage choice: %v", err)
	}
	resolved, exists, err := stores[0].Snapshot()
	resolvedEvent, verifyErr := identityprotocol.VerifyEvent(valid, validSignature)
	if err != nil || verifyErr != nil || !exists || resolved.Frozen || resolved.HeadHash != resolvedEvent.EventHash || resolved.ForkCount != 1 {
		t.Fatalf("selected branch was not applied with evidence retained: snapshot=%+v exists=%v err=%v", resolved, exists, err)
	}
	bundle := mustExportHistory(t, stores[0])
	decoded, err := decodeHistoryBundle(bundle)
	if err != nil || len(decoded.ForkEvidence) != 1 {
		t.Fatalf("resolution evidence did not survive export: evidence=%d err=%v", len(decoded.ForkEvidence), err)
	}
	reopened, err := Open(stores[0].root)
	if err != nil {
		t.Fatal(err)
	}
	restarted, exists, err := reopened.Snapshot()
	if err != nil || !exists || restarted.Frozen || restarted.HeadHash != resolved.HeadHash || restarted.ForkCount != 1 {
		t.Fatalf("resolution did not survive restart: snapshot=%+v exists=%v err=%v", restarted, exists, err)
	}
	imported, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := imported.CreateGenesis(genesis, genesisSignature, userHandle, credential, challenge); err != nil {
		t.Fatal(err)
	}
	if err := imported.ImportHistory(bundle, ""); err != nil {
		t.Fatalf("import resolved history: %v", err)
	}
	importedState, exists, err := imported.Snapshot()
	if err != nil || !exists || importedState.Frozen || importedState.HeadHash != resolved.HeadHash || importedState.ForkCount != 1 {
		t.Fatalf("imported resolution/evidence mismatch: snapshot=%+v exists=%v err=%v", importedState, exists, err)
	}
}
