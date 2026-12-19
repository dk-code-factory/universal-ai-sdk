// Command claude-server hosts the repository-owned Claude Code stream bridge.
package main

import (
	"context"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	agents "github.com/dkropachev/universal-ai-sdk"
)

func main() {
	directory := flag.String("runtime", "", "private prepared and installed native runtime directory")
	address := flag.String("listen", "127.0.0.1:8080", "private HTTP listener; terminate remote TLS at a trusted reverse proxy")
	capacity := flag.Int("max-conversations", 32, "maximum simultaneous native conversations")
	flag.Parse()
	service, err := agents.NewClaudeService(&agents.SDKRuntime{Directory: *directory}, os.Getenv("UNIVERSAL_CLAUDE_BRIDGE_TOKEN"), *capacity)
	if err != nil || *directory == "" {
		fmt.Fprintln(os.Stderr, "configure --runtime and a private UNIVERSAL_CLAUDE_BRIDGE_TOKEN of at least 32 bytes")
		os.Exit(1)
	}
	listener, err := net.Listen("tcp", *address)
	if err != nil {
		fmt.Fprintln(os.Stderr, "Claude bridge listener unavailable")
		os.Exit(1)
	}
	host := &http.Server{Handler: service, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	finished := make(chan error, 1)
	go func() { finished <- host.Serve(listener) }()
	fmt.Fprintln(os.Stdout, "Claude bridge listening on", listener.Addr())
	select {
	case <-ctx.Done():
	case <-finished:
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	if err := service.Close(shutdown); err != nil {
		fmt.Fprintln(os.Stderr, "Claude bridge shutdown is uncertain")
		_ = host.Close()
		os.Exit(1)
	}
	_ = host.Shutdown(shutdown)
}
