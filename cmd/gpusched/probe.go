package main

import (
	"context"
	"fmt"
	"io"
	"maps"
	"os"
	"slices"
	"text/tabwriter"
	"time"

	"gpusched/internal/attrib"
	"gpusched/internal/config"
	"gpusched/internal/gpu"
)

// probeGPU reads the GPU once and prints device memory and per-process VRAM
// with each process's owner and service. cfg may be nil (no config file):
// every process is then foreign, but owners are still shown.
func probeGPU(w io.Writer, cfg *config.Config) error {
	index := 0
	if cfg != nil {
		index = cfg.GPU.Index
	}
	dev, err := gpu.OpenNVML(index)
	if err != nil {
		return err
	}
	defer dev.Close()

	smp, err := gpu.NewSampler(dev, 0).SampleNow()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	a := attrib.New(cfg, attrib.Options{}).Attribute(ctx, smp)

	m := smp.Memory
	fmt.Fprintf(w, "gpu %d: %s\n", index, dev.Name())
	fmt.Fprintf(w, "memory: total %d MiB, used %d MiB, free %d MiB\n\n", m.TotalMiB, m.UsedMiB, m.FreeMiB)
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "PID\tNAME\tMIB\tSERVICE\tOWNER")
	for _, p := range a.Processes {
		svc := p.Service
		if svc == "" {
			svc = "(foreign)"
		}
		fmt.Fprintf(tw, "%d\t%s\t%d\t%s\t%s\n", p.PID, p.Name, p.UsedMiB, svc, p.Owner)
	}
	tw.Flush()
	fmt.Fprintf(w, "\nservices:")
	if len(a.ServiceMiB) == 0 {
		fmt.Fprint(w, " none")
	}
	for _, name := range slices.Sorted(maps.Keys(a.ServiceMiB)) {
		fmt.Fprintf(w, " %s=%d", name, a.ServiceMiB[name])
	}
	fmt.Fprintf(w, "\nforeign: %d MiB (unmapped processes %d, not listed per process %d)\n",
		a.ForeignMiB, a.UnmappedMiB, a.UnlistedMiB)
	if a.Err != nil {
		fmt.Fprintf(w, "lookup errors: %v\n", a.Err)
	}
	return nil
}

// runProbe is the --probe-gpu entry point. The config is optional for a probe.
func runProbe(configPath string) {
	cfg, err := config.Load(configPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "no usable config (%v); probing GPU 0 with no services\n", err)
		cfg = nil
	}
	if err := probeGPU(os.Stdout, cfg); err != nil {
		fmt.Fprintln(os.Stderr, "probe-gpu:", err)
		os.Exit(1)
	}
}
