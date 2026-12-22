package peertransport

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/pion/turn/v5"
)

// The REST secret stays in the parent. Only short-lived, node-specific
// credentials travel over the child stdin pipe.
func (n processNetwork) withRelay(t *testing.T, relayOnly bool) processNetwork {
	t.Helper()
	var key [32]byte
	if _, err := rand.Read(key[:]); err != nil {
		t.Fatal(err)
	}
	secret := hex.EncodeToString(key[:])
	socket, err := net.ListenPacket("udp4", net.JoinHostPort(n.gateway, "0"))
	if err != nil {
		t.Fatal(err)
	}
	server, err := turn.NewServer(turn.ServerConfig{
		Realm:             "relay.example",
		AuthHandler:       turn.LongTermTURNRESTAuthHandler(secret, nil),
		PacketConnConfigs: []turn.PacketConnConfig{{PacketConn: socket, RelayAddressGenerator: &turn.RelayAddressGeneratorStatic{RelayAddress: net.ParseIP(n.gateway), Address: n.gateway}}},
	})
	if err != nil {
		socket.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := server.Close(); err != nil {
			t.Error(err)
		}
	})
	n.turn, err = NewTURNAuthConfig([]string{"turn:" + socket.LocalAddr().String() + "?transport=udp"}, nil, []byte(secret), 2*time.Minute, relayOnly)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func TestPeerTransportSeparateProcessRelay(t *testing.T) {
	n := processNetwork{gateway: "127.0.0.1"}
	runProcessPair(t, n.withRelay(t, true), n.withRelay(t, true))
}

func runnerDocker(args ...string) *exec.Cmd {
	return exec.Command("docker", append([]string{"--host", "unix:///var/run/docker.sock"}, args...)...)
}

func isolatedBridge(t *testing.T) processNetwork {
	t.Helper()
	var nonce [8]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		t.Fatal(err)
	}
	out, err := runnerDocker("network", "create", "--internal", "--driver", "bridge", "ir-peer-"+hex.EncodeToString(nonce[:])).Output()
	if err != nil {
		t.Fatalf("create internal bridge: %v", err)
	}
	id := strings.TrimSpace(string(out))
	t.Cleanup(func() {
		if err := runnerDocker("network", "rm", id).Run(); err != nil {
			t.Error(err)
		}
	})
	out, err = runnerDocker("network", "inspect", "--format", "{{(index .IPAM.Config 0).Gateway}}", id).Output()
	ip := net.ParseIP(strings.TrimSpace(string(out)))
	if err != nil || ip.To4() == nil || !ip.IsPrivate() {
		t.Fatal("expected private runner bridge gateway")
	}
	return processNetwork{networkID: id, gateway: ip.String()}
}

func (n processNetwork) containerCommand(t *testing.T, dir, run, cidFile string) *exec.Cmd {
	t.Helper()
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	return runnerDocker("run", "--rm", "--cidfile", cidFile, "-i", "--read-only", "--network", n.networkID,
		"--cap-drop=ALL", "--security-opt=no-new-privileges", "--user", fmt.Sprintf("%d:%d", os.Getuid(), os.Getgid()),
		"--mount", "type=bind,src="+dir+",dst=/state", "-e", "IR_PEER_PROCESS_HELPER=1", "-e", "IR_PEER_NODE_DIR=/state",
		os.Getenv("IR_PEER_TEST_IMAGE"), run)
}

// The two private bridges have no external route. The runner hosts the two
// HTTPS directories and one local TURN endpoint per bridge. This exercises
// network namespaces, not independent operators or Internet NAT traversal.
func TestPeerTransportDockerNetworks(t *testing.T) {
	image := os.Getenv("IR_PEER_TEST_IMAGE")
	if image == "" {
		t.Skip("requires isolated Linux Actions runner")
	}
	digest, err := hex.DecodeString(strings.TrimPrefix(image, "sha256:"))
	if runtime.GOOS != "linux" || os.Getenv("GITHUB_ACTIONS") != "true" || !strings.HasPrefix(image, "sha256:") || err != nil || len(digest) != 32 {
		t.Fatal("requires Linux Actions and content-addressed test image")
	}
	a, b := isolatedBridge(t), isolatedBridge(t)
	if a.gateway == b.gateway {
		t.Fatal("expected distinct bridges")
	}
	t.Run("direct-shared-bridge", func(t *testing.T) { runProcessPair(t, a, a) })
	t.Run("relay-separate-bridges", func(t *testing.T) { runProcessPair(t, a.withRelay(t, true), b.withRelay(t, true)) })
	t.Run("automatic-fallback-separate-bridges", func(t *testing.T) {
		runProcessPair(t, a.withRelay(t, false), b.withRelay(t, false))
	})
}

// Detach only our isolated test endpoint. The original stdin/stdout pipes
// remain open, so a restarted container cannot satisfy the redial checks.
func (n processNetwork) partition(t *testing.T, left, right *peerTransportProcess) {
	t.Helper()
	raw, err := os.ReadFile(left.cidFile)
	id := strings.TrimSpace(string(raw))
	b, e := hex.DecodeString(id)
	if err != nil || e != nil || len(b) != 32 {
		t.Fatal("missing isolated container ID")
	}
	for _, p := range []*peerTransportProcess{left, right} {
		p.send(t, peerProcessCommand{Operation: "monitor"})
		p.next(t, "watching", 5*time.Second)
	}
	if err := runnerDocker("network", "disconnect", n.networkID, id).Run(); err != nil {
		t.Fatalf("detach test endpoint: %v", err)
	}
	for _, p := range []*peerTransportProcess{left, right} {
		p.next(t, "closed", 50*time.Second)
	}
	if err := runnerDocker("network", "connect", n.networkID, id).Run(); err != nil {
		t.Fatalf("reattach test endpoint: %v", err)
	}
}
