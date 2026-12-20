package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/integrated-recorder/core/internal/identitywitness"
	"github.com/integrated-recorder/core/internal/witnessservice"
)

func runInventory(args []string, out io.Writer) error {
	// Don't echo unknown flags, file names, environment or raw transport errors.
	fs := flag.NewFlagSet(args[0], flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	dir := fs.String("data-dir", os.Getenv("IR_WITNESS_DATA_DIR"), "private stopped witness directory")
	key := fs.String("signing-key", os.Getenv("IR_WITNESS_SIGNING_KEY"), "existing signing key file")
	var digest string
	if args[0] == "verify-restore" {
		fs.StringVar(&digest, "expected-inventory", "", "independently retained backup inventory SHA-256")
	}
	if fs.Parse(args[1:]) != nil || fs.NArg() != 0 || validatePrivateDataDir(*dir) != nil || (args[0] == "verify-restore" && len(digest) != 64) {
		return witnessservice.ErrInventory
	}
	private, err := loadSigningKey(*key)
	if err != nil {
		return witnessservice.ErrInventory
	}
	defer clear(private)
	s, err := witnessservice.Open(*dir, private)
	if err != nil {
		return witnessservice.ErrInventory
	}
	if args[0] == "backup-inventory" {
		value, err := s.InventoryDigest()
		if err != nil {
			return err
		}
		_, err = fmt.Fprintln(out, value)
		return err
	}
	c, err := identitywitness.NewClientFromJSON(os.Getenv("IR_IDENTITY_WITNESS_CONFIG"), nil)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := s.VerifyRestore(ctx, c, digest); err != nil {
		return err
	}
	_, err = fmt.Fprintln(out, "Inventory and external quorum matched. No listener started by this check.")
	return err
}

// Only fixed diagnostics may cross the CLI boundary.
func inventoryFailure(err error) string {
	switch {
	case errors.Is(err, witnessservice.ErrFrozen), errors.Is(err, identitywitness.ErrConflict):
		return "history frozen or conflicting"
	case errors.Is(err, identitywitness.ErrTrustSet):
		return "check pinned trust configuration and threshold excluding this witness"
	case errors.Is(err, identitywitness.ErrQuorum):
		return "external quorum unavailable"
	case errors.Is(err, identitywitness.ErrExpired), errors.Is(err, context.DeadlineExceeded):
		return "restore verification window expired"
	default:
		return "inventory or recovery verification failed"
	}
}
