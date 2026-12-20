package main

import (
	"net"
	"testing"
)

func TestBrowserListenerAvoidsIPv6DiscoveryPort(t *testing.T) {
	discovery, err := net.Listen("tcp6", "[::1]:0")
	if err != nil {
		t.Fatal(err)
	}
	defer discovery.Close()
	port := discovery.Addr().(*net.TCPAddr).Port
	candidate, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: port})
	if err != nil {
		t.Fatal(err)
	}
	defer candidate.Close()
	first := true
	browser, err := browserListener(func() (net.Listener, error) {
		if first {
			first = false
			return candidate, nil
		}
		return net.Listen("tcp4", "127.0.0.1:0")
	})
	if err != nil {
		t.Fatal(err)
	}
	defer browser.Close()
	if browser.Addr().(*net.TCPAddr).Port == port {
		t.Fatal("localhost routes browser traffic to the IPv6 discovery server")
	}
}
