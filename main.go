// Command paseo-relay is a self-hosted Paseo relay.
//
// It speaks relay protocol version 2, the version current Paseo daemons and
// clients use. Point a daemon at it with daemon.relay.endpoint in config.json
// or PASEO_RELAY_ENDPOINT; see README.md in this directory.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/abowloflrf/paseo-relay-go/relay"
)

func main() {
	// Loopback by default: the relay protocol has no authentication, so
	// exposing one is a decision made with -addr on purpose.
	addr := flag.String("addr", "127.0.0.1:8787", "listen address")
	debug := flag.Bool("debug", false, "enable debug logging")
	flag.Parse()

	level := slog.LevelInfo
	if *debug {
		level = slog.LevelDebug
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))

	if err := run(logger, *addr); err != nil {
		logger.Error("paseo relay failed", "err", err)
		os.Exit(1)
	}
}

// run serves the relay until SIGINT or SIGTERM.
func run(logger *slog.Logger, addr string) error {
	r := relay.New(relay.Config{Logger: logger})
	// Endpoints are told on every exit, a failed one included, so they
	// reconnect at once instead of waiting for TCP to time out.
	defer r.Close()

	server := &http.Server{
		Handler:           r.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		ErrorLog:          slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
	}

	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", addr, err)
	}
	logger.Info("paseo relay listening", "addr", listener.Addr().String())

	serveErr := make(chan error, 1)
	go func() { serveErr <- server.Serve(listener) }()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	select {
	case err := <-serveErr:
		return fmt.Errorf("serve: %w", err)
	case <-ctx.Done():
		logger.Info("paseo relay stopping")
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		logger.Warn("paseo relay shutdown timed out", "err", err)
	}
	return nil
}
