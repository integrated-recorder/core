package peertransport

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/pion/webrtc/v4"
)

type congestedChannel struct {
	buffered uint64
	sends    int
}

func (*congestedChannel) ReadyState() webrtc.DataChannelState { return webrtc.DataChannelStateOpen }
func (c *congestedChannel) BufferedAmount() uint64            { return c.buffered }
func (c *congestedChannel) Send([]byte) error                 { c.sends++; return nil }

func TestSenderBackpressure(t *testing.T) {
	for _, mode := range []string{"drain", "cancel", "close"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := &congestedChannel{buffered: sendQueueHighWater}
				s := &Sender{channel: c, max: MaxDataFrame, low: make(chan struct{}, 1), closed: make(chan struct{})}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				done := make(chan error, 1)
				go func() { done <- s.Send(ctx, []byte{1}) }()
				synctest.Wait()
				if c.sends != 0 || len(done) != 0 {
					t.Fatal("sent or returned while congested")
				}
				s.low <- struct{}{}
				synctest.Wait()
				if c.sends != 0 || len(done) != 0 {
					t.Fatal("stale notification bypassed queue bound")
				}
				var want error
				sends := 0
				switch mode {
				case "cancel":
					cancel()
					want = context.Canceled
				case "close":
					s.markClosed()
					want = ErrChannelClosed
				case "drain":
					c.buffered = sendQueueLowWater
					s.low <- struct{}{}
					sends = 1
				}
				if err := <-done; err != want || c.sends != sends {
					t.Fatalf("err=%v sends=%d", err, c.sends)
				}
			})
		})
	}
}
