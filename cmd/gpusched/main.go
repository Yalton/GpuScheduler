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

	"gpusched/internal/app"
	"gpusched/internal/attrib"
	"gpusched/internal/config"
	"gpusched/internal/gpu"
	"gpusched/internal/lifecycle"
)

func main() {
	configPath := flag.String("config", "/etc/gpusched.yaml", "config file")
	check := flag.Bool("check", false, "validate the config and exit")
	probe := flag.Bool("probe-gpu", false, "print VRAM per process and its service, then exit")
	fakeGPU := flag.Int("fake-gpu", 0, "development: use an in-memory GPU with this many MiB and no processes instead of NVML")
	debug := flag.Bool("debug", false, "log at debug level")
	flag.Parse()
	if *probe {
		runProbe(*configPath)
		return
	}

	level := slog.LevelInfo
	if *debug {
		level = slog.LevelDebug
	}
	log := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	cfg, err := config.Load(*configPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if *check {
		fmt.Printf("%s: ok, %d services\n", *configPath, len(cfg.Services))
		return
	}

	if err := lifecycle.CheckSystemd(context.Background(), cfg, lifecycle.HostCheck{}); err != nil {
		log.Error("unsupported config", "err", err)
		os.Exit(2)
	}

	dev, closeGPU, err := openGPU(cfg, *fakeGPU)
	if err != nil {
		log.Error("cannot open the GPU", "err", err)
		os.Exit(1)
	}
	defer closeGPU()
	warnPIDNamespace(dev, log)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, cfg, dev, log); err != nil {
		log.Error("exit", "err", err)
		os.Exit(1)
	}
}

// openGPU opens NVML for cfg.GPU.Index, or a fake GPU of fakeMiB MiB.
func openGPU(cfg *config.Config, fakeMiB int) (gpu.GPU, func(), error) {
	if fakeMiB > 0 {
		return gpu.NewFake(fakeMiB), func() {}, nil
	}
	dev, err := gpu.OpenNVML(cfg.GPU.Index)
	if err != nil {
		return nil, nil, fmt.Errorf("NVML init for GPU %d failed: %w (needs the NVIDIA driver's libnvidia-ml.so; in a container run with --gpus all and NVIDIA_DRIVER_CAPABILITIES=utility; for a local run without a GPU use --fake-gpu <MiB>)", cfg.GPU.Index, err)
	}
	return dev, func() { dev.Close() }, nil
}

// warnPIDNamespace logs a warning when NVML lists processes but none of them
// exist in /proc: gpusched then runs in its own PID namespace and every
// process counts as foreign. Run the container with --pid=host (gpusched-5e8).
func warnPIDNamespace(dev gpu.GPU, log *slog.Logger) {
	procs, err := dev.Processes()
	if err != nil {
		return
	}
	pids := make([]int, len(procs))
	for i, p := range procs {
		pids[i] = p.PID
	}
	if !attrib.New(nil, attrib.Options{}).CanSeePIDs(pids) {
		log.Warn("none of the GPU processes are visible in /proc; VRAM cannot be attributed to services and counts as foreign. In a container, run with --pid=host", "gpu_processes", len(pids))
	}
}

func run(ctx context.Context, cfg *config.Config, dev gpu.GPU, log *slog.Logger) error {
	a, err := app.New(cfg, app.Deps{GPU: dev, Log: log})
	if err != nil {
		return err
	}
	if err := a.Start(); err != nil {
		a.Close()
		return err
	}
	defer closeWithin(a, 20*time.Second, log)

	servers := []*http.Server{{Addr: cfg.Admin.Listen, Handler: a.AdminHandler()}}
	handlers := a.ServiceHandlers()
	for _, name := range cfg.ServiceNames() {
		servers = append(servers, &http.Server{Addr: cfg.Services[name].Listen, Handler: handlers[name]})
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

// closeWithin closes the app, but does not wait longer than d for starts and
// unloads in progress.
func closeWithin(a *app.App, d time.Duration, log *slog.Logger) {
	done := make(chan struct{})
	go func() {
		a.Close()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(d):
		log.Warn("shutdown: starts or unloads still running; exiting anyway")
	}
}
