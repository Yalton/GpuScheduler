package sched

import (
	"context"
	"sync"

	"gpusched/internal/config"
)

// AdmitAll admits every request at once and only counts in-flight requests.
// It lets the proxy run before the real scheduler exists.
type AdmitAll struct {
	cfg      *config.Config
	mu       sync.Mutex
	inFlight map[string]int
}

func NewAdmitAll(cfg *config.Config) *AdmitAll {
	return &AdmitAll{cfg: cfg, inFlight: map[string]int{}}
}

func (a *AdmitAll) Admit(ctx context.Context, req Request) (Ticket, error) {
	if err := ctx.Err(); err != nil {
		return Ticket{}, err
	}
	if req.Upgrade || req.Light {
		return Ticket{Release: func() {}}, nil
	}
	a.mu.Lock()
	a.inFlight[req.Service]++
	a.mu.Unlock()
	var once sync.Once
	return Ticket{Release: func() {
		once.Do(func() {
			a.mu.Lock()
			a.inFlight[req.Service]--
			a.mu.Unlock()
		})
	}}, nil
}

func (a *AdmitAll) Status() Status {
	a.mu.Lock()
	defer a.mu.Unlock()
	st := Status{Services: []ServiceStatus{}, Queue: []QueuedRequest{}}
	for _, name := range a.cfg.ServiceNames() {
		s := a.cfg.Services[name]
		st.Services = append(st.Services, ServiceStatus{
			Name:     name,
			Listen:   s.Listen,
			State:    "unknown",
			PeakMiB:  s.VRAMMiB,
			InFlight: a.inFlight[name],
		})
	}
	return st
}
