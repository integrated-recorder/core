// Package localprovider contains the CLI shared by the image executable and
// the signed bundled plugin executable. Both run in a separate provider process.
package localprovider

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"

	"github.com/integrated-recorder/core/internal/storagelocal"
	"github.com/integrated-recorder/core/internal/storageproto"
)

func Main() {
	socket := flag.String("socket", "", "absolute path to the private provider Unix socket")
	tokenFile := flag.String("token-file", "", "absolute path to the private provider token file")
	capacity := flag.Bool("capacity", false, "read archive filesystem counters for the root supplied on stdin")
	flag.Parse()
	if *capacity && *socket == "" && *tokenFile == "" && flag.NArg() == 0 {
		raw, err := io.ReadAll(io.LimitReader(os.Stdin, storageproto.MaxConfigBytes+1))
		provider := storagelocal.New()
		if err != nil || len(raw) > storageproto.MaxConfigBytes || provider.Configure(context.Background(), storageproto.Config{Values: map[string]json.RawMessage{"root": raw}}) != nil {
			os.Exit(2)
		}
		stats, err := provider.Capacity()
		if err != nil || json.NewEncoder(os.Stdout).Encode(stats) != nil {
			os.Exit(1)
		}
		return
	}
	if *capacity || *socket == "" || *tokenFile == "" || flag.NArg() != 0 {
		fmt.Fprintln(os.Stderr, "storage-local requires --socket and --token-file")
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := storageproto.Serve(ctx, storagelocal.New(), storageproto.ServeOptions{
		SocketPath:         *socket,
		TokenFile:          *tokenFile,
		MaxConcurrentReads: storageproto.MaxConcurrentReadStreams,
	}); err != nil {
		fmt.Fprintln(os.Stderr, "storage-local stopped:", err)
		os.Exit(1)
	}
}
