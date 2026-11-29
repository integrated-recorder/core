package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/integrated-recorder/core/internal/discovery"
	"github.com/integrated-recorder/core/internal/globalidentity"
	"github.com/integrated-recorder/core/internal/identitywitness"
	"github.com/integrated-recorder/core/internal/witnessservice"
)

const maxTransitionFileBytes = (16 << 20) + (32 << 10)

type transitionApprovalOptions struct {
	dataDir    string
	signingKey string
	file       string
}

type downloadedLegacyTransition struct {
	History    json.RawMessage `json:"history"`
	Transition json.RawMessage `json:"transition"`
}

// runApproveTransition is deliberately local-only: it opens the witness's
// private state, reads public history and an already recovery-root-signed
// transition artifact, and requires an interactive operator confirmation.
// It accepts no recovery secret and has no HTTP approval surface.
func runApproveTransition(args []string, stdin io.Reader, stdout, stderr io.Writer, interactive bool) error {
	fs := flag.NewFlagSet("identity-witness approve-transition", flag.ContinueOnError)
	fs.SetOutput(stderr)
	opts := transitionApprovalOptions{}
	fs.StringVar(&opts.dataDir, "data-dir", os.Getenv("IR_WITNESS_DATA_DIR"), "absolute private witness data directory")
	fs.StringVar(&opts.signingKey, "signing-key", os.Getenv("IR_WITNESS_SIGNING_KEY"), "local Ed25519 witness signing key file")
	fs.StringVar(&opts.file, "transition-file", "", "downloaded Global Identity history and signed transition JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 || strings.TrimSpace(opts.dataDir) == "" || strings.TrimSpace(opts.signingKey) == "" ||
		strings.TrimSpace(opts.file) == "" {
		return errors.New("transition approval configuration is incomplete")
	}
	if !interactive || stdin == nil {
		return errors.New("transition approval requires an interactive terminal")
	}
	if err := validatePrivateDataDir(opts.dataDir); err != nil {
		return errors.New("witness data directory is unavailable")
	}
	privateKey, err := loadSigningKey(opts.signingKey)
	if err != nil {
		return errors.New("local witness signing key is unavailable")
	}
	service, err := witnessservice.Open(opts.dataDir, privateKey)
	if err != nil {
		return errors.New("witness durable state is unavailable")
	}
	fileRaw, err := readRegularNoFollow(opts.file, maxTransitionFileBytes, 0)
	if err != nil {
		return errors.New("transition file is unavailable or invalid")
	}
	var downloaded downloadedLegacyTransition
	if decodeStrictDocument(fileRaw, &downloaded) != nil || len(downloaded.History) == 0 || len(downloaded.Transition) == 0 {
		return errors.New("transition file is malformed")
	}
	var transition identitywitness.LegacyTransition
	if decodeStrictDocument(downloaded.Transition, &transition) != nil {
		return errors.New("signed transition artifact is malformed")
	}

	controllerIdentityID := ""
	switch transition.SubjectKind {
	case identitywitness.GlobalIdentity:
		var bundle globalidentity.HistoryBundle
		if decodeStrictDocument(downloaded.History, &bundle) != nil || bundle.IdentityID != transition.SubjectID {
			return errors.New("legacy identity history does not match the transition subject")
		}
		summary, err := globalidentity.SummarizeHistoryBundle(bundle)
		if err != nil || summary.Frozen || summary.Sequence != transition.Sequence || summary.HeadHash != transition.HeadHash {
			return errors.New("legacy identity history does not match the signed transition head")
		}
		digest, digestErr := witnessservice.DigestLegacyHistory(bundle)
		if digestErr != nil || digest != transition.HistoryHash {
			return errors.New("legacy identity history is invalid")
		}
		controllerIdentityID = bundle.IdentityID
	case identitywitness.OwnerSubject:
		var bundle discovery.OwnerAuthorityHistoryBundle
		if decodeStrictDocument(downloaded.History, &bundle) != nil || bundle.Subject != transition.SubjectID {
			return errors.New("legacy OwnerSubject history does not match the transition subject")
		}
		digest, digestErr := witnessservice.DigestLegacyHistory(bundle)
		if digestErr != nil || digest != transition.HistoryHash {
			return errors.New("legacy OwnerSubject history is invalid")
		}
		controllerIdentityID = bundle.Identity
	default:
		return errors.New("transition subject kind is unsupported")
	}

	witnessID := service.WitnessID()
	confirmation := "APPROVE " + witnessID + " " + controllerIdentityID + " " + string(transition.SubjectKind) + " " + transition.SubjectID + " " + transition.Sequence + " " + transition.HeadHash + " " + transition.HistoryHash + " " + transition.IssuedAt
	if _, err := fmt.Fprintf(stdout,
		"Legacy witness enrollment is being approved. This establishes freshness only from this anchor; it cannot prove no later unwitnessed history existed.\nwitness_id=%s\ncontroller_identity_id=%s\nsubject_kind=%s\nsubject_id=%s\nsequence=%s\nhead_hash=%s\nhistory_sha256=%s\nissued_at=%s\nType exactly:\n%s\n> ",
		witnessID, controllerIdentityID, transition.SubjectKind, transition.SubjectID, transition.Sequence, transition.HeadHash, transition.HistoryHash, transition.IssuedAt, confirmation); err != nil {
		return errors.New("approval prompt could not be displayed")
	}
	line, err := bufio.NewReader(stdin).ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return errors.New("approval confirmation could not be read")
	}
	if strings.TrimSpace(line) != confirmation {
		return errors.New("approval confirmation did not match the displayed transition")
	}

	now := time.Now().UTC().Truncate(time.Second)
	switch transition.SubjectKind {
	case identitywitness.GlobalIdentity:
		var bundle globalidentity.HistoryBundle
		if decodeStrictDocument(downloaded.History, &bundle) != nil {
			return errors.New("legacy identity history is invalid")
		}
		if _, err := service.ApproveLegacyIdentityTransition(bundle, transition, now); err != nil {
			return errors.New("legacy identity transition was rejected")
		}
	case identitywitness.OwnerSubject:
		var bundle discovery.OwnerAuthorityHistoryBundle
		if decodeStrictDocument(downloaded.History, &bundle) != nil {
			return errors.New("legacy OwnerSubject history is invalid")
		}
		if _, err := service.ApproveLegacyOwnerSubjectTransition(bundle, transition, now); err != nil {
			return errors.New("legacy OwnerSubject transition was rejected")
		}
	}
	if _, err := fmt.Fprintf(stdout, "transition approval recorded subject_id=%s head_hash=%s history_sha256=%s\n", transition.SubjectID, transition.HeadHash, transition.HistoryHash); err != nil {
		return errors.New("approval result could not be displayed")
	}
	return nil
}

func decodeStrictDocument(raw []byte, target any) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if decoder.Decode(target) != nil {
		return errors.New("invalid JSON document")
	}
	if decoder.Decode(&struct{}{}) != io.EOF {
		return errors.New("trailing JSON data")
	}
	return nil
}
