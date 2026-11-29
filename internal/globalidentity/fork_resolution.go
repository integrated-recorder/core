package globalidentity

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"

	"github.com/integrated-recorder/core/internal/identityprotocol"
)

var (
	ErrForkResolutionInvalid     = errors.New("global identity fork resolution is invalid")
	ErrForkResolutionUnavailable = errors.New("global identity fork cannot be resolved safely")
)

// ForkChoice is a public, signature-verifiable summary of the two observed
// branch heads. It contains no local credentials or recovery material.
type ForkChoice struct {
	ForkID                    string `json:"fork_id"`
	PreviousHash              string `json:"previous_event_hash"`
	FirstHeadHash             string `json:"first_head_hash"`
	SecondHeadHash            string `json:"second_head_hash"`
	FirstSequence             string `json:"first_sequence"`
	SecondSequence            string `json:"second_sequence"`
	ResolutionConflict        bool   `json:"resolution_conflict,omitempty"`
	ResolutionForkID          string `json:"resolution_fork_id,omitempty"`
	ResolutionParentHash      string `json:"resolution_parent_hash"`
	FirstResolutionEventHash  string `json:"first_resolution_event_hash,omitempty"`
	SecondResolutionEventHash string `json:"second_resolution_event_hash,omitempty"`
}

type forkResolution struct {
	ForkID         string
	PreviousHash   string
	FirstHeadHash  string
	SecondHeadHash string
	SelectedHead   string
}

type forkResolutionConflict struct {
	SourceForkID                string
	SourcePreviousHash          string
	ConflictForkID              string
	ConflictPreviousHash        string
	FirstHeadHash               string
	SecondHeadHash              string
	SelectedHead                string
	FirstResolutionEventHash    string
	SecondResolutionEventHash   string
	SelectedResolutionEventHash string
}

type forkResolutionConflictEvidence struct {
	SourceForkID       string
	SourcePreviousHash string
	Events             [2]identityprotocol.Event
}

// ForkChoices returns only unresolved forks on the current linear history.
// Branch choice is never inferred from arrival order or timestamps.
func (s *Store) ForkChoices() ([]ForkChoice, error) {
	if s == nil {
		return nil, ErrCorruptStore
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	unlock, err := lockGlobalIdentity(s.root)
	if err != nil {
		return nil, err
	}
	defer unlock()
	stored, err := s.readLocked()
	if err != nil {
		return nil, err
	}
	choices := make([]ForkChoice, 0, len(stored.ForkEvidence))
	for _, fork := range stored.ForkEvidence {
		if forkOrphanedByResolution(stored, fork) {
			continue
		}
		conflict, conflicting := conflictingResolutionEvents(stored, fork)
		if forkResolvedInHistory(stored.History, fork) && !conflicting {
			continue
		}
		if conflicting && resolutionConflictResolvedInHistory(stored.History, fork, conflict) {
			continue
		}
		choice, err := forkChoice(stored, fork)
		if err != nil {
			return nil, ErrCorruptStore
		}
		if conflicting {
			choice.ResolutionConflict = true
			choice.ResolutionForkID = conflict.SourceForkID
			choice.ResolutionParentHash = conflict.SourcePreviousHash
			choice.FirstResolutionEventHash = conflict.Events[0].EventHash
			choice.SecondResolutionEventHash = conflict.Events[1].EventHash
		}
		choices = append(choices, choice)
	}
	return choices, nil
}

// ApplyForkResolution accepts only a recovery-root-signed fork_resolve event.
// The event must reference both observed branch heads and append to the
// explicitly selected branch. Competing branches remain in ForkEvidence.
func (s *Store) ApplyForkResolution(canonicalEvent, signature []byte) error {
	if s == nil {
		return ErrForkResolutionInvalid
	}
	event, err := identityprotocol.VerifyEvent(canonicalEvent, signature)
	if err != nil {
		return ErrForkResolutionInvalid
	}
	if event.Operation == "fork_resolution_resolve" {
		return s.applyForkResolutionConflict(event)
	}
	if event.Operation != "fork_resolve" {
		return ErrForkResolutionInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	unlock, err := lockGlobalIdentity(s.root)
	if err != nil {
		return err
	}
	defer unlock()
	stored, err := s.readLocked()
	if err != nil {
		return err
	}
	// Only an event in the active authoritative history has already been
	// applied. Fork evidence is retained for audit and may include a competing
	// root-signed resolution that was never selected.
	if eventInHistory(stored.History, event.EventHash) {
		return nil
	}
	if !stored.Frozen {
		return ErrForkResolutionUnavailable
	}
	resolution, err := parseForkResolution(event)
	if err != nil || resolution.ForkID == "" || event.IdentityID != stored.IdentityID {
		return ErrForkResolutionInvalid
	}
	var selected forkEvidence
	found := false
	for _, fork := range stored.ForkEvidence {
		id, idErr := forkEvidenceID(fork)
		if idErr != nil || id != resolution.ForkID {
			continue
		}
		if forkResolvedInHistory(stored.History, fork) {
			return ErrForkResolutionUnavailable
		}
		selected, found = fork, true
		break
	}
	if !found {
		return ErrForkResolutionInvalid
	}
	choice, err := forkChoice(stored, selected)
	if err != nil || resolution.PreviousHash != choice.PreviousHash || resolution.FirstHeadHash != choice.FirstHeadHash || resolution.SecondHeadHash != choice.SecondHeadHash || resolution.SelectedHead != choice.FirstHeadHash && resolution.SelectedHead != choice.SecondHeadHash {
		return ErrForkResolutionInvalid
	}
	firstBranch, secondBranch := normalizedForkBranches(selected)
	branch := firstBranch
	if resolution.SelectedHead == choice.SecondHeadHash {
		branch = secondBranch
	}
	prefix := []signedEvent(nil)
	if selected.PreviousHash != "" {
		var ok bool
		prefix, ok = historyPrefixForHash(stored, selected.PreviousHash)
		if !ok {
			return ErrForkResolutionUnavailable
		}
	}
	selectedBranch, ok := branchThroughHash(branch, resolution.SelectedHead)
	if !ok {
		return ErrForkResolutionInvalid
	}
	candidate := cloneSignedEvents(prefix)
	candidate = append(candidate, cloneSignedEvents(selectedBranch)...)
	if len(candidate) == 0 {
		return ErrForkResolutionInvalid
	}
	if err := validateSuccessorInRecord(stored, candidate, event); err != nil {
		return ErrForkResolutionInvalid
	}
	if len(stored.History) == 0 {
		return ErrCorruptStore
	}
	root, err := identityprotocol.VerifyEvent(candidate[0].Canonical, candidate[0].Signature)
	if err != nil || !bytes.Equal(event.SignerPublicKey, root.SignerPublicKey) {
		return ErrForkResolutionInvalid
	}
	candidate = append(candidate, signedEvent{Canonical: append([]byte(nil), event.Canonical...), Signature: append([]byte(nil), event.Signature...)})
	stored.History = candidate
	for _, other := range stored.ForkEvidence {
		if other.PreviousHash == "" || historyIndexByHash(stored.History, other.PreviousHash) >= 0 || forkOrphanedByResolution(stored, other) {
			continue
		}
		return ErrForkResolutionUnavailable
	}
	stored.CredentialInventoryMode = "local"
	active, err := activeCredentialIDs(stored.History)
	if err != nil {
		return ErrForkResolutionInvalid
	}
	credentials := stored.Credentials[:0]
	for _, credential := range stored.Credentials {
		if _, ok := active[base64CredentialID(credential.ID)]; ok {
			credentials = append(credentials, credential)
		}
	}
	stored.Credentials = credentials
	stored.Frozen = hasUnresolvedForks(stored)
	return s.writeLocked(stored)
}

// applyForkResolutionConflict resolves a conflict between two previously
// valid recovery-root fork_resolve events. It selects one of the exact retained
// decision branches and appends a second root-signed event to that branch.
// Neither competing decision nor its branch evidence is deleted.
func (s *Store) applyForkResolutionConflict(event identityprotocol.Event) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	unlock, err := lockGlobalIdentity(s.root)
	if err != nil {
		return err
	}
	defer unlock()
	stored, err := s.readLocked()
	if err != nil {
		return err
	}
	if eventInHistory(stored.History, event.EventHash) {
		return nil
	}
	if !stored.Frozen || event.IdentityID != stored.IdentityID {
		return ErrForkResolutionUnavailable
	}
	resolution, err := parseForkResolutionConflict(event)
	if err != nil {
		return ErrForkResolutionInvalid
	}
	fork, found := findForkEvidence(stored, resolution.ConflictForkID, resolution.ConflictPreviousHash)
	if !found {
		return ErrForkResolutionInvalid
	}
	conflicts, ok := conflictingResolutionEvents(stored, fork)
	if !ok || resolution.SourceForkID != conflicts.SourceForkID || resolution.SourcePreviousHash != conflicts.SourcePreviousHash || resolution.FirstResolutionEventHash != conflicts.Events[0].EventHash || resolution.SecondResolutionEventHash != conflicts.Events[1].EventHash {
		return ErrForkResolutionInvalid
	}
	choice, err := forkChoice(stored, fork)
	if err != nil || resolution.FirstHeadHash != choice.FirstHeadHash || resolution.SecondHeadHash != choice.SecondHeadHash || resolution.SelectedHead != choice.FirstHeadHash && resolution.SelectedHead != choice.SecondHeadHash {
		return ErrForkResolutionInvalid
	}
	firstBranch, secondBranch := normalizedForkBranches(fork)
	branch := firstBranch
	if resolution.SelectedHead == choice.SecondHeadHash {
		branch = secondBranch
	}
	var selectedResolution *identityprotocol.Event
	for index := range conflicts.Events {
		if conflicts.Events[index].EventHash == resolution.SelectedResolutionEventHash {
			selectedResolution = &conflicts.Events[index]
			break
		}
	}
	if selectedResolution == nil || !branchContainsHash(branch, selectedResolution.EventHash) || !branchContainsHash(branch, resolution.SelectedHead) || (resolution.SelectedHead != choice.FirstHeadHash && resolution.SelectedHead != choice.SecondHeadHash) {
		return ErrForkResolutionInvalid
	}
	prefix := []signedEvent(nil)
	if fork.PreviousHash != "" {
		var prefixOK bool
		prefix, prefixOK = historyPrefixForHash(stored, fork.PreviousHash)
		if !prefixOK {
			return ErrForkResolutionUnavailable
		}
	}
	selectedBranch, ok := branchThroughHash(branch, resolution.SelectedHead)
	if !ok {
		return ErrForkResolutionInvalid
	}
	candidate := cloneSignedEvents(prefix)
	candidate = append(candidate, cloneSignedEvents(selectedBranch)...)
	if len(candidate) == 0 || validateSuccessorInRecord(stored, candidate, event) != nil {
		return ErrForkResolutionInvalid
	}
	root, err := identityprotocol.VerifyEvent(candidate[0].Canonical, candidate[0].Signature)
	if err != nil || !bytes.Equal(event.SignerPublicKey, root.SignerPublicKey) {
		return ErrForkResolutionInvalid
	}
	candidate = append(candidate, signedEvent{Canonical: append([]byte(nil), event.Canonical...), Signature: append([]byte(nil), event.Signature...)})
	stored.History = candidate
	stored.CredentialInventoryMode = "local"
	active, err := activeCredentialIDs(stored.History)
	if err != nil {
		return ErrForkResolutionInvalid
	}
	credentials := stored.Credentials[:0]
	for _, credential := range stored.Credentials {
		if _, ok := active[base64CredentialID(credential.ID)]; ok {
			credentials = append(credentials, credential)
		}
	}
	stored.Credentials = credentials
	stored.Frozen = hasUnresolvedForks(stored)
	return s.writeLocked(stored)
}

func forkChoice(stored record, fork forkEvidence) (ForkChoice, error) {
	firstBranch, secondBranch := normalizedForkBranches(fork)
	genesis := fork.PreviousHash == ""
	var prefix []signedEvent
	if !genesis {
		var ok bool
		prefix, ok = historyPrefixForHash(stored, fork.PreviousHash)
		if !ok {
			return ForkChoice{}, ErrForkResolutionUnavailable
		}
	}
	_, firstHead, _, firstErr := validateForkBranch(stored, prefix, firstBranch, genesis)
	_, secondHead, _, secondErr := validateForkBranch(stored, prefix, secondBranch, genesis)
	if firstErr != nil || secondErr != nil {
		return ForkChoice{}, ErrForkResolutionInvalid
	}
	firstPresent := branchPresent(stored.History, firstBranch, genesis)
	secondPresent := branchPresent(stored.History, secondBranch, genesis)
	if firstPresent == secondPresent {
		return ForkChoice{}, ErrForkResolutionUnavailable
	}
	id, err := forkEvidenceID(fork)
	if err != nil {
		return ForkChoice{}, err
	}
	return ForkChoice{
		ForkID: id, PreviousHash: fork.PreviousHash,
		FirstHeadHash: firstHead.EventHash, SecondHeadHash: secondHead.EventHash,
		FirstSequence: firstHead.Sequence, SecondSequence: secondHead.Sequence,
	}, nil
}

func normalizedForkBranches(fork forkEvidence) ([]signedEvent, []signedEvent) {
	first, second := fork.FirstBranch, fork.SecondBranch
	if len(first) == 0 {
		first = []signedEvent{fork.First}
	}
	if len(second) == 0 {
		second = []signedEvent{fork.Second}
	}
	return first, second
}

func forkEvidenceID(fork forkEvidence) (string, error) {
	first, err := identityprotocol.VerifyEvent(fork.First.Canonical, fork.First.Signature)
	if err != nil {
		return "", err
	}
	second, err := identityprotocol.VerifyEvent(fork.Second.Canonical, fork.Second.Signature)
	if err != nil {
		return "", err
	}
	a, b := first.EventHash, second.EventHash
	if b < a {
		a, b = b, a
	}
	input := []byte("IR/global-identity-fork/v1\x00" + fork.PreviousHash + "\x00" + a + "\x00" + b)
	digest := sha256.Sum256(input)
	return "sha256:" + hex.EncodeToString(digest[:]), nil
}

func forkBranchHead(branch []signedEvent) (identityprotocol.Event, error) {
	if len(branch) == 0 {
		return identityprotocol.Event{}, ErrForkResolutionInvalid
	}
	return identityprotocol.VerifyEvent(branch[len(branch)-1].Canonical, branch[len(branch)-1].Signature)
}

func branchThroughHash(branch []signedEvent, hash string) ([]signedEvent, bool) {
	for index, signed := range branch {
		event, err := identityprotocol.VerifyEvent(signed.Canonical, signed.Signature)
		if err == nil && event.EventHash == hash {
			return cloneSignedEvents(branch[:index+1]), true
		}
	}
	return nil, false
}

func historyIndexByHash(history []signedEvent, hash string) int {
	for index, signed := range history {
		event, err := identityprotocol.VerifyEvent(signed.Canonical, signed.Signature)
		if err == nil && event.EventHash == hash {
			return index
		}
	}
	return -1
}

// historyPrefixForHash reconstructs a signed prefix from the authoritative
// history and retained fork transcripts. It is used only to validate evidence
// whose parent is no longer on the selected canonical history. Every event is
// signature-checked and the complete path is replayed under the same
// successor/authority rules as an ordinary history.
func historyPrefixForHash(stored record, target string) ([]signedEvent, bool) {
	if target == "" || !validHistoryHash(target) {
		return nil, false
	}
	known := make(map[string]signedEvent)
	add := func(signed signedEvent) bool {
		event, err := identityprotocol.VerifyEvent(signed.Canonical, signed.Signature)
		if err != nil || event.IdentityID != stored.IdentityID {
			return false
		}
		if existing, exists := known[event.EventHash]; exists {
			return sameSignedEvent(existing, signed)
		}
		known[event.EventHash] = cloneSignedEvent(signed)
		return true
	}
	for _, signed := range stored.History {
		if !add(signed) {
			return nil, false
		}
	}
	for _, fork := range stored.ForkEvidence {
		first, second := normalizedForkBranches(fork)
		for _, branch := range [][]signedEvent{first, second} {
			for _, signed := range branch {
				if !add(signed) {
					return nil, false
				}
			}
		}
	}
	current, ok := known[target]
	if !ok {
		return nil, false
	}
	backwards := make([]signedEvent, 0, 16)
	seen := make(map[string]struct{})
	for len(backwards) <= 10000 {
		event, err := identityprotocol.VerifyEvent(current.Canonical, current.Signature)
		if err != nil || event.IdentityID != stored.IdentityID {
			return nil, false
		}
		if _, duplicate := seen[event.EventHash]; duplicate {
			return nil, false
		}
		seen[event.EventHash] = struct{}{}
		backwards = append(backwards, cloneSignedEvent(current))
		if event.PreviousHash == nil {
			if event.Operation != "genesis" || event.Sequence != "0" || !validGenesisPayload(event.Payload, "", "") {
				return nil, false
			}
			break
		}
		parent, exists := known[*event.PreviousHash]
		if !exists {
			return nil, false
		}
		current = parent
	}
	if len(backwards) == 0 || len(backwards) > 10000 || len(backwards[len(backwards)-1].Canonical) == 0 {
		return nil, false
	}
	prefix := make([]signedEvent, len(backwards))
	for i := range backwards {
		prefix[len(backwards)-1-i] = backwards[i]
	}
	for index := 1; index < len(prefix); index++ {
		event, err := identityprotocol.VerifyEvent(prefix[index].Canonical, prefix[index].Signature)
		if err != nil || validateSuccessorInRecord(stored, prefix[:index], event) != nil {
			return nil, false
		}
	}
	last, err := identityprotocol.VerifyEvent(prefix[len(prefix)-1].Canonical, prefix[len(prefix)-1].Signature)
	if err != nil || last.EventHash != target {
		return nil, false
	}
	return prefix, true
}

func parseForkResolution(event identityprotocol.Event) (forkResolution, error) {
	if event.Operation != "fork_resolve" || len(event.Payload) != 5 || event.PreviousHash == nil {
		return forkResolution{}, ErrForkResolutionInvalid
	}
	resolution := forkResolution{
		ForkID:         stringPayload(event.Payload, "fork_id"),
		PreviousHash:   stringPayload(event.Payload, "previous_event_hash"),
		FirstHeadHash:  stringPayload(event.Payload, "first_head_hash"),
		SecondHeadHash: stringPayload(event.Payload, "second_head_hash"),
		SelectedHead:   stringPayload(event.Payload, "selected_head_hash"),
	}
	if !validHistoryHash(resolution.ForkID) || !validHistoryHash(resolution.FirstHeadHash) || !validHistoryHash(resolution.SecondHeadHash) || !validHistoryHash(resolution.SelectedHead) || resolution.PreviousHash != "" && !validHistoryHash(resolution.PreviousHash) || resolution.SelectedHead != *event.PreviousHash {
		return forkResolution{}, ErrForkResolutionInvalid
	}
	return resolution, nil
}

func parseForkResolutionConflict(event identityprotocol.Event) (forkResolutionConflict, error) {
	if event.Operation != "fork_resolution_resolve" || len(event.Payload) != 10 || event.PreviousHash == nil {
		return forkResolutionConflict{}, ErrForkResolutionInvalid
	}
	resolution := forkResolutionConflict{
		SourceForkID:                stringPayload(event.Payload, "fork_id"),
		SourcePreviousHash:          stringPayload(event.Payload, "previous_event_hash"),
		ConflictForkID:              stringPayload(event.Payload, "conflict_fork_id"),
		ConflictPreviousHash:        stringPayload(event.Payload, "conflict_previous_event_hash"),
		FirstHeadHash:               stringPayload(event.Payload, "first_head_hash"),
		SecondHeadHash:              stringPayload(event.Payload, "second_head_hash"),
		SelectedHead:                stringPayload(event.Payload, "selected_head_hash"),
		FirstResolutionEventHash:    stringPayload(event.Payload, "first_resolution_event_hash"),
		SecondResolutionEventHash:   stringPayload(event.Payload, "second_resolution_event_hash"),
		SelectedResolutionEventHash: stringPayload(event.Payload, "selected_resolution_event_hash"),
	}
	for _, hash := range []string{resolution.SourceForkID, resolution.ConflictForkID, resolution.FirstHeadHash, resolution.SecondHeadHash, resolution.SelectedHead, resolution.FirstResolutionEventHash, resolution.SecondResolutionEventHash, resolution.SelectedResolutionEventHash} {
		if !validHistoryHash(hash) {
			return forkResolutionConflict{}, ErrForkResolutionInvalid
		}
	}
	if (resolution.SourcePreviousHash != "" && !validHistoryHash(resolution.SourcePreviousHash)) || (resolution.ConflictPreviousHash != "" && !validHistoryHash(resolution.ConflictPreviousHash)) || resolution.SelectedHead != *event.PreviousHash || resolution.FirstResolutionEventHash == resolution.SecondResolutionEventHash || (resolution.SelectedResolutionEventHash != resolution.FirstResolutionEventHash && resolution.SelectedResolutionEventHash != resolution.SecondResolutionEventHash) {
		return forkResolutionConflict{}, ErrForkResolutionInvalid
	}
	return resolution, nil
}

func validateSuccessorInRecord(stored record, prefix []signedEvent, event identityprotocol.Event) error {
	if err := validateSuccessorInHistory(stored.IdentityID, prefix, event); err != nil {
		return err
	}
	if event.Operation == "fork_resolution_resolve" {
		return validateForkResolutionConflictSuccessor(stored, prefix, event)
	}
	if event.Operation != "fork_resolve" {
		return nil
	}
	resolution, err := parseForkResolution(event)
	if err != nil {
		return err
	}
	if resolution.PreviousHash == "" {
		if len(prefix) == 0 || prefix[0].Canonical == nil {
			return ErrForkResolutionInvalid
		}
	} else if historyIndexByHash(prefix, resolution.PreviousHash) < 0 {
		return ErrForkResolutionInvalid
	}
	for _, entry := range prefix[1:] {
		prior, verifyErr := identityprotocol.VerifyEvent(entry.Canonical, entry.Signature)
		if verifyErr != nil {
			return ErrForkResolutionInvalid
		}
		if prior.Operation == "fork_resolve" {
			priorResolution, parseErr := parseForkResolution(prior)
			if parseErr == nil && priorResolution.ForkID == resolution.ForkID {
				return ErrForkResolutionInvalid
			}
		}
	}
	for _, fork := range stored.ForkEvidence {
		id, idErr := forkEvidenceID(fork)
		if idErr != nil || id != resolution.ForkID || fork.PreviousHash != resolution.PreviousHash {
			continue
		}
		firstBranch, secondBranch := normalizedForkBranches(fork)
		if _, ok := branchThroughHash(firstBranch, resolution.FirstHeadHash); !ok {
			return ErrForkResolutionInvalid
		}
		if _, ok := branchThroughHash(secondBranch, resolution.SecondHeadHash); !ok {
			return ErrForkResolutionInvalid
		}
		selectedBranch := firstBranch
		if resolution.SelectedHead == resolution.SecondHeadHash {
			selectedBranch = secondBranch
		} else if resolution.SelectedHead != resolution.FirstHeadHash {
			return ErrForkResolutionInvalid
		}
		genesis := fork.PreviousHash == ""
		if !branchPresent(prefix, mustBranchThrough(selectedBranch, resolution.SelectedHead), genesis) {
			return ErrForkResolutionInvalid
		}
		return nil
	}
	return ErrForkResolutionInvalid
}

func validateForkResolutionConflictSuccessor(stored record, prefix []signedEvent, event identityprotocol.Event) error {
	resolution, err := parseForkResolutionConflict(event)
	if err != nil || event.IdentityID != stored.IdentityID {
		return ErrForkResolutionInvalid
	}
	fork, found := findForkEvidence(stored, resolution.ConflictForkID, resolution.ConflictPreviousHash)
	if !found {
		return ErrForkResolutionInvalid
	}
	conflicts, ok := conflictingResolutionEvents(stored, fork)
	if !ok || conflicts.SourceForkID != resolution.SourceForkID || conflicts.SourcePreviousHash != resolution.SourcePreviousHash || conflicts.Events[0].EventHash != resolution.FirstResolutionEventHash || conflicts.Events[1].EventHash != resolution.SecondResolutionEventHash {
		return ErrForkResolutionInvalid
	}
	choice, err := forkChoice(stored, fork)
	if err != nil || choice.FirstHeadHash != resolution.FirstHeadHash || choice.SecondHeadHash != resolution.SecondHeadHash || (resolution.SelectedHead != choice.FirstHeadHash && resolution.SelectedHead != choice.SecondHeadHash) {
		return ErrForkResolutionInvalid
	}
	firstBranch, secondBranch := normalizedForkBranches(fork)
	selectedBranch := firstBranch
	if resolution.SelectedHead == choice.SecondHeadHash {
		selectedBranch = secondBranch
	}
	if !branchContainsHash(selectedBranch, resolution.SelectedResolutionEventHash) || !branchContainsHash(selectedBranch, resolution.SelectedHead) || !branchPresent(prefix, mustBranchThrough(selectedBranch, resolution.SelectedHead), fork.PreviousHash == "") {
		return ErrForkResolutionInvalid
	}
	if historyIndexByHash(prefix, resolution.SelectedHead) < 0 || (fork.PreviousHash != "" && historyIndexByHash(prefix, fork.PreviousHash) < 0) {
		return ErrForkResolutionInvalid
	}
	for _, signed := range prefix {
		prior, verifyErr := identityprotocol.VerifyEvent(signed.Canonical, signed.Signature)
		if verifyErr != nil {
			return ErrForkResolutionInvalid
		}
		if prior.Operation != "fork_resolution_resolve" {
			continue
		}
		priorResolution, parseErr := parseForkResolutionConflict(prior)
		if parseErr == nil && priorResolution.ConflictForkID == resolution.ConflictForkID && priorResolution.ConflictPreviousHash == resolution.ConflictPreviousHash {
			return ErrForkResolutionInvalid
		}
	}
	return nil
}

func mustBranchThrough(branch []signedEvent, hash string) []signedEvent {
	selected, ok := branchThroughHash(branch, hash)
	if !ok {
		return nil
	}
	return selected
}

func forkResolvedInHistory(history []signedEvent, fork forkEvidence) bool {
	id, err := forkEvidenceID(fork)
	if err != nil {
		return false
	}
	for _, signed := range history {
		event, verifyErr := identityprotocol.VerifyEvent(signed.Canonical, signed.Signature)
		if verifyErr != nil || event.Operation != "fork_resolve" {
			continue
		}
		resolution, parseErr := parseForkResolution(event)
		if parseErr == nil && resolution.ForkID == id && resolution.PreviousHash == fork.PreviousHash {
			return true
		}
	}
	return false
}

func hasUnresolvedForks(stored record) bool {
	for _, fork := range stored.ForkEvidence {
		// A recovery-root resolution is itself authority-bearing. If two valid
		// branches retain different decisions for the same observed fork, the
		// presence of either decision in the selected history must not make the
		// conflict appear resolved. A second recovery-root event may resolve
		// this only by naming both exact decision events and selecting one.
		conflicts, conflicting := conflictingResolutionEvents(stored, fork)
		if conflicting {
			if resolutionConflictResolvedInHistory(stored.History, fork, conflicts) {
				continue
			}
			return true
		}
		if forkResolvedInHistory(stored.History, fork) || forkOrphanedByResolution(stored, fork) {
			continue
		}
		first, second := normalizedForkBranches(fork)
		if branchPresent(stored.History, first, fork.PreviousHash == "") != branchPresent(stored.History, second, fork.PreviousHash == "") {
			return true
		}
	}
	return false
}

func forkHasConflictingResolutionEvidence(stored record, fork forkEvidence) bool {
	_, ok := conflictingResolutionEvents(stored, fork)
	return ok
}

func conflictingResolutionEvents(stored record, fork forkEvidence) (forkResolutionConflictEvidence, bool) {
	var none forkResolutionConflictEvidence
	if len(stored.History) == 0 {
		return none, false
	}
	root, err := identityprotocol.VerifyEvent(stored.History[0].Canonical, stored.History[0].Signature)
	if err != nil {
		return none, false
	}
	if _, err := forkEvidenceID(fork); err != nil {
		return none, false
	}
	firstBranch, secondBranch := normalizedForkBranches(fork)
	var resolutions [2]identityprotocol.Event
	var sourceForkID, sourceParent string
	for index, branch := range [][]signedEvent{firstBranch, secondBranch} {
		count := 0
		branchForkID, branchParent := "", ""
		for _, signed := range branch {
			event, verifyErr := identityprotocol.VerifyEvent(signed.Canonical, signed.Signature)
			if verifyErr != nil || event.Operation != "fork_resolve" || !bytes.Equal(event.SignerPublicKey, root.SignerPublicKey) {
				continue
			}
			decision, parseErr := parseForkResolution(event)
			if parseErr != nil {
				continue
			}
			if count > 0 && (decision.ForkID != branchForkID || decision.PreviousHash != branchParent) {
				return none, false
			}
			if count == 0 {
				branchForkID, branchParent = decision.ForkID, decision.PreviousHash
			}
			if !validSourceResolution(stored, decision) {
				continue
			}
			count++
			resolutions[index] = event
		}
		// Multiple root decisions on one evidence branch are ambiguous; do not
		// offer a recovery path that would silently choose between them.
		if count != 1 {
			return none, false
		}
		decision, _ := parseForkResolution(resolutions[index])
		if index == 0 {
			sourceForkID, sourceParent = decision.ForkID, decision.PreviousHash
		} else if decision.ForkID != sourceForkID || decision.PreviousHash != sourceParent {
			return none, false
		}
	}
	firstDecision, errFirst := parseForkResolution(resolutions[0])
	secondDecision, errSecond := parseForkResolution(resolutions[1])
	if errFirst != nil || errSecond != nil || resolutions[0].EventHash == resolutions[1].EventHash || firstDecision.SelectedHead == secondDecision.SelectedHead {
		return none, false
	}
	return forkResolutionConflictEvidence{SourceForkID: sourceForkID, SourcePreviousHash: sourceParent, Events: resolutions}, true
}

func validSourceResolution(stored record, decision forkResolution) bool {
	_, found := findForkEvidence(stored, decision.ForkID, decision.PreviousHash)
	if !found {
		return false
	}
	for _, source := range stored.ForkEvidence {
		id, err := forkEvidenceID(source)
		if err != nil || id != decision.ForkID || source.PreviousHash != decision.PreviousHash {
			continue
		}
		first, second := normalizedForkBranches(source)
		_, firstOK := branchThroughHash(first, decision.FirstHeadHash)
		_, secondOK := branchThroughHash(second, decision.SecondHeadHash)
		return firstOK && secondOK && (decision.SelectedHead == decision.FirstHeadHash || decision.SelectedHead == decision.SecondHeadHash)
	}
	return false
}

func findForkEvidence(stored record, id, parent string) (forkEvidence, bool) {
	for _, fork := range stored.ForkEvidence {
		forkID, err := forkEvidenceID(fork)
		if err == nil && forkID == id && fork.PreviousHash == parent {
			return fork, true
		}
	}
	return forkEvidence{}, false
}

func resolutionConflictResolvedInHistory(history []signedEvent, fork forkEvidence, conflicts forkResolutionConflictEvidence) bool {
	conflictID, err := forkEvidenceID(fork)
	if err != nil {
		return false
	}
	for _, signed := range history {
		event, verifyErr := identityprotocol.VerifyEvent(signed.Canonical, signed.Signature)
		if verifyErr != nil || event.Operation != "fork_resolution_resolve" {
			continue
		}
		resolution, parseErr := parseForkResolutionConflict(event)
		if parseErr != nil || resolution.ConflictForkID != conflictID || resolution.ConflictPreviousHash != fork.PreviousHash || resolution.SourceForkID != conflicts.SourceForkID || resolution.SourcePreviousHash != conflicts.SourcePreviousHash || resolution.FirstResolutionEventHash != conflicts.Events[0].EventHash || resolution.SecondResolutionEventHash != conflicts.Events[1].EventHash {
			continue
		}
		if resolution.SelectedHead != resolution.FirstHeadHash && resolution.SelectedHead != resolution.SecondHeadHash {
			continue
		}
		if resolution.SelectedResolutionEventHash != resolution.FirstResolutionEventHash && resolution.SelectedResolutionEventHash != resolution.SecondResolutionEventHash {
			continue
		}
		return true
	}
	return false
}

func forkResolvedInRecord(stored record, fork forkEvidence) bool {
	if conflicts, conflicting := conflictingResolutionEvents(stored, fork); conflicting {
		return resolutionConflictResolvedInHistory(stored.History, fork, conflicts)
	}
	return forkResolvedInHistory(stored.History, fork) || forkOrphanedByResolution(stored, fork)
}

func isAuthorizedForkResolutionAdvance(current, incoming record) bool {
	if !current.Frozen || incoming.Frozen || len(current.ForkEvidence) == 0 || !forkEvidenceSubset(current.ForkEvidence, incoming.ForkEvidence) {
		return false
	}
	resolvedAny := false
	for _, fork := range current.ForkEvidence {
		if forkResolvedInRecord(current, fork) {
			continue
		}
		if !forkResolvedInRecord(incoming, fork) {
			return false
		}
		resolvedAny = true
	}
	return resolvedAny
}

// forkOrphanedByResolution reports whether a root-signed resolution on the
// selected history explicitly discarded the branch containing this fork's
// parent. Its evidence remains durable, but it no longer represents a live
// ambiguity in the selected identity history.
func forkOrphanedByResolution(stored record, candidate forkEvidence) bool {
	if candidate.PreviousHash == "" || len(stored.History) < 2 {
		return false
	}
	if len(stored.History[0].Canonical) == 0 {
		return false
	}
	root, err := identityprotocol.VerifyEvent(stored.History[0].Canonical, stored.History[0].Signature)
	if err != nil {
		return false
	}
	for index, signed := range stored.History[1:] {
		actualIndex := index + 1
		resolutionEvent, verifyErr := identityprotocol.VerifyEvent(signed.Canonical, signed.Signature)
		if verifyErr != nil || resolutionEvent.Operation != "fork_resolve" || !bytes.Equal(resolutionEvent.SignerPublicKey, root.SignerPublicKey) {
			continue
		}
		resolution, parseErr := parseForkResolution(resolutionEvent)
		if parseErr != nil || validateSuccessorInRecord(stored, stored.History[:actualIndex], resolutionEvent) != nil {
			continue
		}
		for _, ancestor := range stored.ForkEvidence {
			ancestorID, idErr := forkEvidenceID(ancestor)
			if idErr != nil || ancestorID != resolution.ForkID || ancestor.PreviousHash != resolution.PreviousHash {
				continue
			}
			firstBranch, secondBranch := normalizedForkBranches(ancestor)
			if _, ok := branchThroughHash(firstBranch, resolution.FirstHeadHash); !ok {
				continue
			}
			if _, ok := branchThroughHash(secondBranch, resolution.SecondHeadHash); !ok {
				continue
			}
			var discarded []signedEvent
			switch resolution.SelectedHead {
			case resolution.FirstHeadHash:
				discarded = secondBranch
			case resolution.SecondHeadHash:
				discarded = firstBranch
			default:
				continue
			}
			if branchContainsHash(discarded, candidate.PreviousHash) {
				return true
			}
		}
	}
	return false
}

func branchContainsHash(branch []signedEvent, target string) bool {
	for _, signed := range branch {
		event, err := identityprotocol.VerifyEvent(signed.Canonical, signed.Signature)
		if err == nil && event.EventHash == target {
			return true
		}
	}
	return false
}

func base64CredentialID(value []byte) string {
	return base64.RawURLEncoding.EncodeToString(value)
}
