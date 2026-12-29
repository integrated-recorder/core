//go:build linux || darwin

package adapterhost

import (
	"context"
	"testing"
	"time"
)

func TestProducerShutdownReapsDespiteInheritedPipes(t *testing.T) {
	// The wrapper exits after acknowledging shutdown. Its helper inherits
	// both stdout and stderr but never sends a protocol frame.
	cmd := producerCommand("/bin/sh")
	cmd.Args = append(cmd.Args, "-c", `
		read -r request || exit 1
		sleep 15 &
		printf '%s\n' '{"protocol_version":1,"id":"1","result":{"ready":true}}'
		read -r request || exit 1
		printf '%s\n' '{"protocol_version":1,"id":"2","result":{}}'
		exit 0`)
	p, err := startAdapterCommand(cmd)
	if err != nil {
		t.Fatal(err)
	}
	defer p.kill()
	if _, err = p.call(context.Background(), "media.open", struct{}{}); err != nil {
		t.Fatal(err)
	}
	closed := make(chan struct{})
	go func() { p.shutdown(); close(closed) }()
	timer := time.After(6 * time.Second)
	for _, done := range []<-chan struct{}{closed, p.done} {
		select {
		case <-done:
		case <-timer:
			t.Fatal("producer with inherited pipes blocked shutdown")
		}
	}
}
