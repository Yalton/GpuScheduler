package sched

import (
	"sort"
	"time"

	"gpusched/internal/config"
)

// UnitConfig is the scheduling view of one unit: a service, or later one model
// of a multi-model service keyed "service/model".
type UnitConfig struct {
	Name          string
	Listen        string
	VRAMMiB       int // floor and initial guess for the peak; 0 = unknown
	Pin           bool
	QueueTimeout  time.Duration
	IdleStopAfter time.Duration // 0 = never
	Grace         time.Duration
	StartTimeout  time.Duration
	Keep          *KeepConfig // keep_loaded; nil = off
}

// UnitsFromConfig builds one unit per configured service, in name order. A
// service with a models block is followed by one unit per model listed in
// models.vram_mib (in name order); models first seen in requests or in
// /api/ps are added later with Broker.AddUnit (internal/models).
//
// The service unit of a models service stands for the server itself (requests
// with no model). Its models are separate units, so it is pinned (it cannot be
// unloaded as a whole) and, without a vram_mib, gets a nominal 1 MiB peak
// instead of "unknown", which would make every model-less request (/api/tags)
// wait for the whole GPU.
func UnitsFromConfig(cfg *config.Config) []UnitConfig {
	var out []UnitConfig
	for _, name := range cfg.ServiceNames() {
		s := cfg.Services[name]
		u := serviceUnit(s)
		u.Name = name
		if s.Models != nil {
			u.Pin = true
			if u.VRAMMiB == 0 {
				u.VRAMMiB = 1
			}
		}
		out = append(out, u)
		if s.Models == nil {
			continue
		}
		models := make([]string, 0, len(s.Models.VRAMMiB))
		for m := range s.Models.VRAMMiB {
			models = append(models, m)
		}
		sort.Strings(models)
		for _, m := range models {
			mu := ModelUnit(s, m)
			mu.Name = UnitKey(name, m)
			out = append(out, mu)
		}
	}
	return out
}

// ModelUnit is the unit for one model of a models service: the service's
// timeouts and pin, and the model's models.vram_mib (0 = unknown).
func ModelUnit(s *config.Service, model string) UnitConfig {
	u := serviceUnit(s)
	u.Name = UnitKey(s.Name, model)
	u.VRAMMiB = 0
	if s.Models != nil {
		u.VRAMMiB = s.Models.VRAMMiB[model]
	}
	return u
}

// queueExpiry is when a request that arrived at now stops waiting. A zero
// timeout means no deadline: the zero time, which never expires.
func queueExpiry(now time.Time, timeout time.Duration) time.Time {
	if timeout <= 0 {
		return time.Time{}
	}
	return now.Add(timeout)
}

func serviceUnit(s *config.Service) UnitConfig {
	return UnitConfig{
		Name:          s.Name,
		Listen:        s.Listen,
		VRAMMiB:       s.VRAMMiB,
		Pin:           s.Pin,
		QueueTimeout:  dur(s.QueueTimeout),
		IdleStopAfter: dur(s.IdleStopAfter),
		Grace:         dur(s.Busy.Grace),
		StartTimeout:  dur(s.StartTimeout),
		Keep:          keepConfig(s),
	}
}

func dur(d *config.Duration) time.Duration {
	if d == nil {
		return 0
	}
	return d.Duration
}

// UnitKey is the unit a request is for: "service", or "service/model" for a
// model of a multi-model service.
func UnitKey(service, model string) string {
	if model == "" {
		return service
	}
	return service + "/" + model
}
