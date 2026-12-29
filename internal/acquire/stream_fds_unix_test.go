//go:build linux || darwin

package acquire

import (
	"context"
	"encoding/hex"
	"io"
	"strings"
	"testing"
	"time"
)

func TestStreamFDTransferPreservesStream(t *testing.T) {
	reader, writer, err := streamSocketPair()
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	defer writer.Close()
	if _, err := writer.Write([]byte("before")); err != nil {
		t.Fatal(err)
	}
	var before [6]byte
	if _, err := io.ReadFull(reader, before[:]); err != nil || string(before[:]) != "before" {
		t.Fatalf("before: %q %v", before, err)
	}

	// A failed preparation never reads or closes the original stream.
	first, ticket, err := offerStreamFD(reader)
	if err != nil {
		t.Fatal(err)
	}
	duplicate, err := receiveStreamFD(context.Background(), ticket)
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	if err := duplicate.AwaitCommit(context.Background()); err == nil {
		t.Fatal("abort accepted")
	}
	_ = duplicate.Close()
	if _, err := writer.Write([]byte("queued")); err != nil {
		t.Fatal(err)
	}

	// A new offer duplicates the same socket without reconnecting it.
	second, ticket, err := offerStreamFD(reader)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	target, err := receiveStreamFD(context.Background(), ticket)
	if err != nil {
		t.Fatal(err)
	}
	defer target.Close()
	committed := make(chan error, 1)
	go func() { committed <- target.AwaitCommit(context.Background()) }()
	if err := second.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-committed; err != nil {
		t.Fatal(err)
	}
	_ = reader.Close()
	var queued [6]byte
	if _, err := io.ReadFull(target.Conn(), queued[:]); err != nil || string(queued[:]) != "queued" {
		t.Fatalf("queued: %q %v", queued, err)
	}
	if _, err := writer.Write([]byte("after")); err != nil {
		t.Fatal(err)
	}
	var after [5]byte
	if _, err := io.ReadFull(target.Conn(), after[:]); err != nil || string(after[:]) != "after" {
		t.Fatalf("after: %q %v", after, err)
	}
}

func TestStreamFDBadTicketAndCancellation(t *testing.T) {
	reader, writer, err := streamSocketPair()
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	defer writer.Close()
	offer, ticket, err := offerStreamFD(reader)
	if err != nil {
		t.Fatal(err)
	}
	defer offer.Close()
	parts := strings.Split(ticket, "/")
	if len(parts) != 2 {
		t.Fatal("invalid generated ticket")
	}
	for _, bad := range []string{"", "../" + parts[1], "/" + ticket, parts[0] + "/" + strings.Repeat("z", 64), parts[0] + "/" + strings.Repeat("0", 64), parts[0] + "/" + strings.ToUpper(parts[1])} {
		if _, err := receiveStreamFD(context.Background(), bad); err == nil {
			t.Fatal("invalid ticket accepted")
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := receiveStreamFD(ctx, ticket); err == nil {
		t.Fatal("cancelled receive accepted")
	}
	// Invalid authentication leaves the legitimate offer available.
	if _, err := hex.DecodeString(parts[1]); err != nil {
		t.Fatal(err)
	}
	target, err := receiveStreamFD(context.Background(), ticket)
	if err != nil {
		t.Fatal(err)
	}
	defer target.Close()
	waitCtx, stop := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer stop()
	if err := target.AwaitCommit(waitCtx); err == nil {
		t.Fatal("cancelled commit wait accepted")
	}
}

func TestStreamFDOneReceiverOnly(t *testing.T) {
	reader, writer, err := streamSocketPair()
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	defer writer.Close()
	offer, ticket, err := offerStreamFD(reader)
	if err != nil {
		t.Fatal(err)
	}
	defer offer.Close()
	first, err := receiveStreamFD(context.Background(), ticket)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	if second, err := receiveStreamFD(context.Background(), ticket); err == nil {
		_ = second.Close()
		t.Fatal("ticket reused")
	}
	if err := offer.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := first.AwaitCommit(context.Background()); err != nil {
		t.Fatal(err)
	}
}
