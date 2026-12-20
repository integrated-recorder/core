package witnessservice

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/integrated-recorder/core/internal/identitywitness"
)

// This inventory binds the complete set of locally known heads at backup
// time. It is neither a signature nor proof that a backup is globally latest.
type restoreHead struct {
	Kind               identitywitness.SubjectKind
	ID, Sequence, Hash string
	Forks              int
}

var ErrInventory = errors.New("witness recovery inventory unavailable or changed")

func (s *Service) inventory() ([]restoreHead, string, error) {
	if s == nil {
		return nil, "", ErrInventory
	}
	ids, err := s.identities.List()
	if err != nil || len(ids) == 0 {
		return nil, "", ErrInventory
	}
	now := time.Now().UTC()
	owners, err := s.authorities.List(s.identityResolver(now), now)
	if err != nil {
		return nil, "", ErrInventory
	}
	heads := make([]restoreHead, 0, len(ids)+len(owners))
	for _, id := range ids {
		if id.Frozen {
			return nil, "", ErrFrozen
		}
		heads = append(heads, restoreHead{identitywitness.GlobalIdentity, id.IdentityID, id.Sequence, id.HeadHash, id.ForkCount})
	}
	for _, owner := range owners {
		if owner.Frozen || owner.ForkCount != 0 {
			return nil, "", ErrFrozen
		}
		heads = append(heads, restoreHead{identitywitness.OwnerSubject, owner.Subject.ID, owner.Sequence, owner.HeadHash, owner.ForkCount})
	}
	sort.Slice(heads, func(i, j int) bool {
		if heads[i].Kind != heads[j].Kind {
			return heads[i].Kind < heads[j].Kind
		}
		return heads[i].ID < heads[j].ID
	})
	h := sha256.New()
	enc := json.NewEncoder(h)
	if enc.Encode("ir.witness-inventory/1") != nil || enc.Encode(s.WitnessID()) != nil || enc.Encode(heads) != nil {
		return nil, "", ErrInventory
	}
	// Legacy transitions also require a durable, operator-approved anchor.
	// Bind these records to the independently retained inventory so that a
	// partial restore cannot silently drop one while keeping the same heads.
	dir := filepath.Join(s.dataRoot, "legacy-transition-approvals")
	if info, err := os.Lstat(dir); err == nil {
		if !info.IsDir() || info.Mode().Perm()&0077 != 0 {
			return nil, "", ErrInventory
		}
		entries, err := os.ReadDir(dir)
		if err != nil || len(entries) > len(heads) {
			return nil, "", ErrInventory
		}
		expected := make(map[string]bool, len(heads))
		for _, head := range heads {
			expected[string(head.Kind)+"-"+head.ID+".json"] = true
		}
		for _, entry := range entries {
			if !expected[entry.Name()] {
				return nil, "", ErrInventory
			}
			record, err := readLegacyApproval(filepath.Join(dir, entry.Name()))
			if err != nil || record.Schema != legacyApprovalSchema || record.WitnessID != s.WitnessID() || record.State != "committed" ||
				entry.Name() != string(record.SubjectKind)+"-"+record.SubjectID+".json" || enc.Encode(record) != nil {
				return nil, "", ErrInventory
			}
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, "", ErrInventory
	}
	return heads, hex.EncodeToString(h.Sum(nil)), nil
}

// InventoryDigest is for a stopped witness. Protect its result separately from the backup.
func (s *Service) InventoryDigest() (string, error) {
	_, digest, err := s.inventory()
	return digest, err
}

// VerifyRestore never publishes histories, approves transitions or serves
// checkpoints. Each head gets a new nonce. The operator must keep the restored
// service isolated throughout verification and explicitly rejoin it afterward.
func (s *Service) VerifyRestore(ctx context.Context, c *identitywitness.Client, expected string) error {
	if ctx == nil || s == nil {
		return ErrInventory
	}
	peers, err := c.ExcludingWitness(s.WitnessID())
	if err != nil {
		return err
	}
	heads, digest, err := s.inventory()
	if err != nil {
		return err
	}
	if digest != expected {
		return ErrInventory
	}
	var earliest time.Time
	for _, head := range heads {
		cp, _, err := peers.Lookup(ctx, head.Kind, head.ID, head.Sequence, head.Hash, time.Now().UTC())
		if err != nil {
			return err
		}
		expiry, err := time.Parse(time.RFC3339, cp.ExpiresAt)
		if err != nil {
			return identitywitness.ErrExpired
		}
		if earliest.IsZero() || expiry.Before(earliest) {
			earliest = expiry
		}
	}
	again, err := s.InventoryDigest()
	if err != nil || again != digest {
		return ErrInventory
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if !time.Now().Before(earliest) {
		return identitywitness.ErrExpired
	}
	return nil
}
