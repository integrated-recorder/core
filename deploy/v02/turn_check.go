// This smoke test runs in a disposable network namespace with a local coturn.
package main

import (
	"context"
	"crypto/ed25519"
	"fmt"
	"net"
	"os"
	"time"

	"github.com/integrated-recorder/core/internal/identityprotocol"
	"github.com/integrated-recorder/core/internal/peertransport"
	"github.com/pion/turn/v5"
)

func main() {
	secret, err := os.ReadFile("/etc/ir-turn/shared-secret")
	if err != nil {
		panic("missing test secret")
	}
	cfg, err := peertransport.NewTURNAuthConfig([]string{"turn:127.0.0.1:3478?transport=udp"}, nil, secret, time.Minute, true)
	if err != nil {
		panic("invalid test configuration")
	}
	id, err := identityprotocol.NodeID(make(ed25519.PublicKey, ed25519.PublicKeySize))
	if err != nil {
		panic("node identity")
	}
	ice, err := cfg.ICE(id, time.Now())
	if err != nil {
		panic("credential derivation")
	}
	conn, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		panic("UDP bind")
	}
	defer conn.Close()
	server := ice.Servers[0]
	client, err := turn.NewClient(&turn.ClientConfig{TURNServerAddr: "127.0.0.1:3478", Username: server.Username, Password: server.Credential.(string), Conn: conn})
	if err != nil || client.Listen() != nil {
		panic("TURN client startup")
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	relay, err := client.AllocateWithContext(ctx)
	if err != nil {
		panic("TURN allocation failed")
	}
	defer relay.Close()
	addr := relay.LocalAddr().(*net.UDPAddr)
	if !addr.IP.IsLoopback() || addr.Port < 49160 || addr.Port > 49259 {
		panic("unexpected relay address")
	}
	fmt.Println("local coturn allocation with Recorder credentials passed")
}
