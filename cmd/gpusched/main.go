// Command gpusched is a VRAM-aware reverse proxy for GPU services.
// See docs/design.md.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"gpusched/internal/admin"
	"gpusched/internal/config"
	"gpusched/internal/proxy"
	"gpusched/internal/sched"
)

func main() {
	configPath := flag.String("config", "/etc/gpusched.yaml", "config file")
	check := flag.Bool("check", false, "validate the config and exit")
	probe := flag.Bool("probe-gpu", false, "print VRAM per process and its service, then exit")
	flag.Parse()
	if *probe {
		runProbe(*configPath)
		return
	}

	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	cfg, err := config.Load(*configPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if *check {
		fmt.Printf("%s: ok, %d services\n", *configPath, len(cfg.Services))
		return
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, cfg, log); err != nil {
		log.Error("exit", "err", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, cfg *config.Config, log *slog.Logger) error {
	s := sched.NewAdmitAll(cfg)

	servers := []*http.Server{{Addr: cfg.Admin.Listen, Handler: admin.Handler(s)}}
	for _, name := range cfg.ServiceNames() {
		svc := cfg.Services[name]
		servers = append(servers, &http.Server{Addr: svc.Listen, Handler: proxy.New(svc, s, log)})
	}

	// Bind every listener before serving any, so a port clash fails at once.
	listeners := make([]net.Listener, len(servers))
	for i, srv := range servers {
		ln, err := net.Listen("tcp", srv.Addr)
		if err != nil {
			for _, l := range listeners[:i] {
				l.Close()
			}
			return err
		}
		listeners[i] = ln
	}

	errc := make(chan error, len(servers))
	var wg sync.WaitGroup
	for i, srv := range servers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := srv.Serve(listeners[i]); !errors.Is(err, http.ErrServerClosed) {
				errc <- fmt.Errorf("%s: %w", srv.Addr, err)
			}
		}()
	}
	log.Info("started", "admin", cfg.Admin.Listen, "services", len(cfg.Services))

	var runErr error
	select {
	case <-ctx.Done():
	case runErr = <-errc:
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, srv := range servers {
		_ = srv.Shutdown(shutdownCtx)
	}
	wg.Wait()
	return runErr
}
