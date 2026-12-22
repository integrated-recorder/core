package archivecatalog

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/archiveindex"
	"github.com/integrated-recorder/core/internal/archivesnapshot"
)

// Each node reads its own canonical files and maintains its own inventory and
// catalog. Local recording IDs, paths, claim IDs, clocks and sources differ.
type historyPayloads map[archiveindex.Coordinate]string

func (p historyPayloads) OpenCanonical(ctx context.Context, coordinate archiveindex.Coordinate) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	path, ok := p[coordinate]
	if !ok {
		return nil, os.ErrNotExist
	}
	return os.Open(path)
}

func TestIndependentStoresPreserveCompleteArchiveHistory(t *testing.T) {
	ctx := context.Background()
	originals := [][]byte{
		{0x00, 0x01, 0xff, 0x12},
		[]byte("second original segment\x00\xff"),
		[]byte("third original segment\x00\xfe"),
	}
	type node struct {
		store     *Store
		inventory archiveindex.Inventory
		payloads  historyPayloads
		dir       string
		previous  string
		ids       []string
	}
	nodes := make([]node, 2)
	for i := range nodes {
		n := &nodes[i]
		n.dir = t.TempDir()
		var err error
		n.store, err = Open(filepath.Join(n.dir, "catalog"))
		if err != nil {
			t.Fatal(err)
		}
		recordingID := fmt.Sprintf("local-recording-%d", i)
		// Session identity is replicated with the logical archive.
		session, err := archiveindex.NewSessionIdentity("shared-recording", "fixture", nil, "broadcast")
		if err != nil {
			t.Fatal(err)
		}
		n.inventory, err = archiveindex.NewInventory(recordingID, session)
		if err != nil {
			t.Fatal(err)
		}
		n.inventory.ArchiveID = "arc_AAAAAAAAAAAAAAAAAAAAAA"
		n.payloads = make(historyPayloads)
	}
	for step, payload := range originals {
		for i := range nodes {
			n := &nodes[i]
			coordinate := archiveindex.Coordinate{SessionID: n.inventory.Session.ID, TrackID: "main", SourceEpoch: 1, DiscontinuitySequence: 1, Sequence: uint64(step + 1), Kind: archiveindex.ObjectMedia}
			path := filepath.Join(n.dir, fmt.Sprintf("canonical-%d.bin", step))
			if err := os.WriteFile(path, payload, 0600); err != nil {
				t.Fatal(err)
			}
			n.payloads[coordinate] = path
			// Derive the claim from the node's actual original bytes.
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			digest := sha256.Sum256(data)
			source := archiveindex.ClaimLiveOrigin
			if i == 1 {
				source = archiveindex.ClaimPeer
			}
			_, err = archiveindex.ApplyClaim(&n.inventory, archiveindex.ClaimInput{
				Coordinate: coordinate, ClaimID: fmt.Sprintf("node-%d-claim-%d", i, step),
				Source: source, AcquiredAt: time.Date(2026, 11, 2, i+1, 0, step, 0, time.UTC),
				PayloadPath: fmt.Sprintf("private/node-%d/segment-%d.bin", i, step),
				Size:        int64(len(data)), SHA256: hex.EncodeToString(digest[:]),
				Verification: archiveindex.VerificationVerified, Duration: 2.5,
			})
			if err != nil {
				t.Fatal(err)
			}
			snapshot, err := archivesnapshot.Build(n.inventory, uint64(step+1), n.previous)
			if err != nil {
				t.Fatal(err)
			}
			if err := archivesnapshot.VerifyPayloads(ctx, snapshot, n.payloads); err != nil {
				t.Fatal(err)
			}
			if err := n.store.Append(ctx, snapshot); err != nil {
				t.Fatal(err)
			}
			n.previous = snapshot.SnapshotID
			n.ids = append(n.ids, snapshot.SnapshotID)
		}
		if nodes[0].previous != nodes[1].previous {
			t.Fatalf("step %d: independent stores disagree on content identity", step)
		}
	}
	for i := range nodes {
		n := &nodes[i]
		var history []archivesnapshot.Snapshot
		head, err := n.store.WalkHistory(ctx, n.inventory.ArchiveID, func(snapshot archivesnapshot.Snapshot) error {
			if err := archivesnapshot.VerifyPayloads(ctx, snapshot, n.payloads); err != nil {
				return err
			}
			history = append(history, snapshot)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if head.Sequence != uint64(len(originals)) || head.SnapshotID != n.previous || len(history) != len(originals) {
			t.Fatalf("node %d incomplete history: head=%+v count=%d", i, head, len(history))
		}
		for left, right := 0, len(history)-1; left < right; left, right = left+1, right-1 {
			history[left], history[right] = history[right], history[left]
		}
		if err := archivesnapshot.VerifyChain(history); err != nil {
			t.Fatal(err)
		}
		for j, snapshot := range history {
			if snapshot.SnapshotID != nodes[1-i].ids[j] || len(snapshot.Content.Objects) != j+1 {
				t.Fatalf("node %d sequence %d differs", i, j+1)
			}
			for _, object := range snapshot.Content.Objects {
				data, err := os.ReadFile(n.payloads[object.Coordinate])
				if err != nil || string(data) != string(originals[object.Coordinate.Sequence-1]) {
					t.Fatalf("node %d original bytes changed: %v", i, err)
				}
			}
		}
	}
}
