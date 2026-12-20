package main

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"github.com/integrated-recorder/core/internal/peertransport"
	"github.com/pion/logging"
	"github.com/pion/turn/v5"
)

// Count bytes on allocated relay sockets, not client allocation requests.
// Only the threshold crossing is exposed to Playwright.
type measuredRelay struct {
	*turn.RelayAddressGeneratorStatic
	bytes  atomic.Int64
	marker string
}

type measuredConn struct {
	net.PacketConn
	relay *measuredRelay
}

func (m *measuredRelay) AllocatePacketConn(config turn.AllocateListenerConfig) (net.PacketConn, net.Addr, error) {
	c, addr, err := m.RelayAddressGeneratorStatic.AllocatePacketConn(config)
	if err != nil {
		return nil, nil, err
	}
	return &measuredConn{PacketConn: c, relay: m}, addr, nil
}

func (c *measuredConn) WriteTo(b []byte, addr net.Addr) (int, error) {
	n, err := c.PacketConn.WriteTo(b, addr)
	const threshold = 16 << 10
	if total := c.relay.bytes.Add(int64(n)); total >= threshold && total-int64(n) < threshold {
		if writeErr := os.WriteFile(c.relay.marker, []byte("relayed"), 0600); writeErr != nil {
			return n, writeErr
		}
	}
	return n, err
}

func startBrowserRelay(root string) (*turn.Server, error) {
	var key [32]byte
	if _, err := rand.Read(key[:]); err != nil {
		return nil, err
	}
	secret := hex.EncodeToString(key[:])
	path := filepath.Join(root, "relay-secret")
	if err := os.WriteFile(path, []byte(secret), 0600); err != nil {
		return nil, err
	}
	socket, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	gen := &measuredRelay{RelayAddressGeneratorStatic: &turn.RelayAddressGeneratorStatic{RelayAddress: net.ParseIP("127.0.0.1"), Address: "127.0.0.1"}, marker: filepath.Join(root, "relay-observed")}
	server, err := turn.NewServer(turn.ServerConfig{
		Realm: "ir-e2e.local", LoggerFactory: logging.NewDefaultLoggerFactory(),
		AuthHandler: turn.LongTermTURNRESTAuthHandler(secret, nil),
		PacketConnConfigs: []turn.PacketConnConfig{{PacketConn: socket, RelayAddressGenerator: gen,
			PermissionHandler: func(_ net.Addr, peer net.IP) bool { return peer.IsLoopback() }}},
	})
	if err != nil {
		socket.Close()
		return nil, err
	}
	if os.Setenv("IR_E2E_RELAY_SECRET_FILE", path) != nil || os.Setenv("IR_E2E_RELAY_ADDR", socket.LocalAddr().String()) != nil {
		server.Close()
		return nil, errors.New("configure isolated relay")
	}
	return server, nil
}

func browserICE(nodeID string, at time.Time) (peertransport.ICEConfig, error) {
	if os.Getenv("IR_E2E_RELAY_ONLY") != "1" {
		return peertransport.ICEConfig{}, nil
	}
	addr, err := netip.ParseAddrPort(os.Getenv("IR_E2E_RELAY_ADDR"))
	if err != nil || !addr.Addr().IsLoopback() {
		return peertransport.ICEConfig{}, errors.New("missing loopback relay")
	}
	secret, err := os.ReadFile(os.Getenv("IR_E2E_RELAY_SECRET_FILE"))
	if err != nil {
		return peertransport.ICEConfig{}, errors.New("missing relay secret")
	}
	defer clear(secret)
	auth, err := peertransport.NewTURNAuthConfig([]string{"turn:" + addr.String() + "?transport=udp"}, nil, secret, time.Minute*5, true)
	if err != nil {
		return peertransport.ICEConfig{}, err
	}
	return auth.ICE(nodeID, at)
}
