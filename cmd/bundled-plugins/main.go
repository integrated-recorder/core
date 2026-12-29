// Command bundled-plugins keeps the signed adapter-runtime role compatible
// with a v1 source invocation on older Hosts. A storage invocation runs the
// local provider on a private Unix socket, in its own process as before.
package main

import (
	"log"
	"os"

	"github.com/integrated-recorder/core/cmd/internal/localprovider"
	hlsadapter "github.com/integrated-recorder/core/internal/adapters/hls"
)

func main() {
	if len(os.Args) > 1 {
		localprovider.Main()
		return
	}
	if err := hlsadapter.Serve(os.Stdin, os.Stdout); err != nil {
		log.Print("bundled HLS adapter stopped")
		os.Exit(1)
	}
}
