package peercoordinator

import (
	"os"
	"path/filepath"
	"testing"
)

func TestPeerConnectionCursorStoreReopensAndScopesProgress(t *testing.T) {
	root := filepath.Join(t.TempDir(), "peer-connection")
	store, err := OpenCursorStore(root)
	if err != nil {
		t.Fatal(err)
	}
	identityID := "gi_AAAAAAAAAAAAAAAAAAAAAA"
	desiredSet := peerConnectionDesiredSetHash("nd_0000000000000000000000", map[string]struct{}{
		"nd_1111111111111111111111": {},
		"nd_2222222222222222222222": {},
	})
	last := "nd_2222222222222222222222"
	if err := store.SaveLastPlanned(identityID, desiredSet, last); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenCursorStore(root)
	if err != nil {
		t.Fatal(err)
	}
	got, err := reopened.LastPlanned(identityID, desiredSet)
	if err != nil || got != last {
		t.Fatalf("reopened cursor=%q, err=%v; want %q", got, err, last)
	}
	if got, err := reopened.LastPlanned("gi_BBBBBBBBBBBBBBBBBBBBBB", desiredSet); err != nil || got != "" {
		t.Fatalf("different identity inherited cursor=%q, err=%v", got, err)
	}
	if got, err := reopened.LastPlanned(identityID, peerConnectionDesiredSetHash("nd_0000000000000000000000", map[string]struct{}{"nd_3333333333333333333333": {}})); err != nil || got != "" {
		t.Fatalf("different delegated set inherited cursor=%q, err=%v", got, err)
	}
}

func TestPeerConnectionCursorStoreFailsClosedOnMalformedState(t *testing.T) {
	root := filepath.Join(t.TempDir(), "peer-connection")
	store, err := OpenCursorStore(root)
	if err != nil {
		t.Fatal(err)
	}
	identityID := "gi_AAAAAAAAAAAAAAAAAAAAAA"
	desiredSet := peerConnectionDesiredSetHash("nd_0000000000000000000000", map[string]struct{}{"nd_1111111111111111111111": {}})
	if err := store.SaveLastPlanned(identityID, desiredSet, "nd_1111111111111111111111"); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, peerConnectionCursorName)
	malformed := []byte(`{"state_version":"1","state_version":"1","identity_id":"gi_AAAAAAAAAAAAAAAAAAAAAA","desired_set_hash":"` + desiredSet + `","last_planned_node_id":"nd_1111111111111111111111"}` + "\n")
	if err := os.WriteFile(path, malformed, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := store.LastPlanned(identityID, desiredSet); err == nil {
		t.Fatal("duplicate-field cursor state was accepted")
	}
	if _, err := OpenCursorStore(root); err == nil {
		t.Fatal("store open accepted malformed durable state")
	}
}
