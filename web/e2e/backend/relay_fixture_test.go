package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestBrowserICERequiresConfiguredLoopbackRelay(t *testing.T) {
	const node = "nd_aaaaaaaaaaaaaaaaaaaaaa"
	now := time.Now().UTC()
	t.Setenv("IR_E2E_RELAY_ONLY", "")
	if cfg, err := browserICE(node, now); err != nil || cfg.RelayOnly || len(cfg.Servers) != 0 {
		t.Fatal("default browser test changed its ICE routes")
	}
	t.Setenv("IR_E2E_RELAY_ONLY", "1")
	t.Setenv("IR_E2E_RELAY_SECRET_FILE", "")
	t.Setenv("IR_E2E_RELAY_ADDR", "127.0.0.1:3478")
	if _, err := browserICE(node, now); err == nil {
		t.Fatal("missing credentials allowed direct fallback")
	}
	root := t.TempDir()
	server, err := startBrowserRelay(root)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	info, err := os.Stat(filepath.Join(root, "relay-secret"))
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatal("relay credential not private")
	}
	if cfg, err := browserICE(node, now); err != nil || !cfg.RelayOnly || len(cfg.Servers) != 1 {
		t.Fatal("fixture failed to require relay")
	}
	t.Setenv("IR_E2E_RELAY_ADDR", "192.0.2.1:3478")
	if _, err := browserICE(node, now); err == nil {
		t.Fatal("external relay accepted")
	}
}
