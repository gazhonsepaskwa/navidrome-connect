package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path"
	"strings"
	"syscall"
	"time"
)

func main() {
	if err := run(); err != nil {
		slog.Error("Navidrome Connect stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	upstream, err := url.Parse(os.Getenv("NAVIDROME_URL"))
	if err != nil || upstream.Hostname() == "" || (upstream.Scheme != "http" && upstream.Scheme != "https") ||
		upstream.User != nil || upstream.RawQuery != "" || upstream.Fragment != "" {
		return errors.New("NAVIDROME_URL must be an HTTP(S) base URL, optionally including Navidrome's path")
	}
	base := env("CONNECT_BASE_PATH", "/connect")
	if !strings.HasPrefix(base, "/") || base == "/" || path.Clean(base) != base ||
		strings.ContainsAny(base, "{}?#% \t\r\n") {
		return errors.New("CONNECT_BASE_PATH must be a URL path such as /connect or /music/connect")
	}
	db, err := openDatabase(env("CONNECT_DB", "connect.db"))
	if err != nil {
		return fmt.Errorf("open SQLite: %w", err)
	}
	defer db.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	connect := newServer(db, newAuth(upstream))
	go connect.sweep(ctx)
	httpServer := &http.Server{
		Addr:              env("CONNECT_ADDR", "127.0.0.1:4534"),
		Handler:           connect.routes(base),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       time.Minute,
		MaxHeaderBytes:    16 << 10,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}
	stopped := make(chan error, 1)
	go func() { stopped <- httpServer.ListenAndServe() }()
	slog.Info("Navidrome Connect listening", "address", httpServer.Addr, "path", base)
	select {
	case err := <-stopped:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := httpServer.Shutdown(shutdown); err != nil {
			return err
		}
		if err := <-stopped; !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	}
}

func env(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}
