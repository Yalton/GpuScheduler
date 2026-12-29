// Package sched decides when a request may use the GPU (docs/design.md
// section 5). Core is the pure decision logic; Broker wraps it with blocking
// admission, timers and the start and unload goroutines. AdmitAll is a
// stand-in that admits every request at once.
package sched

import (
	"context"
	"fmt"
	"time"

	"gpusched/internal/config"
)

// Request asks for a service (or one model of a multi-model service).
type Request struct {
	Service  string
	Model    string // empty unless the service has a models block
	Priority config.Priority
	// Upgrade is true for WebSocket and other upgraded connections. They need
	// the service running but do not count as busy (design section 4).
	Upgrade bool
	// Light is true for a request that starts no GPU work (a passthrough
	// match: status polls, page loads). If its unit is running it is admitted
	// at once with no reservation and does not count as in flight, so it
	// neither makes the unit busy nor restarts its grace. Otherwise it is
	// admitted like any other request, since it has to start the unit.
	Light bool
	// PeakMiB is the job's own peak when the service's profiles matched its
	// body (design section 4), 0 for the unit's peak. Profile names the rule,
	// for logs.
	PeakMiB int
	Profile string
}

// Ticket is an admission. The caller must call Release once the request has
// finished, including after the response body has been fully streamed.
type Ticket struct {
	Waited  time.Duration
	Release func()
}

// Rejection is returned by Admit when a request will not be served. The proxy
// answers with Status, and with a Retry-After header if RetryAfter is set.
type Rejection struct {
	Status     int // 503 queue timeout, 507 never fits, 502 start failure
	RetryAfter time.Duration
	Reason     string
}

func (r *Rejection) Error() string { return fmt.Sprintf("%d: %s", r.Status, r.Reason) }

// Scheduler admits requests. Admit blocks while the request waits for VRAM,
// and returns early with ctx.Err() if the client goes away.
type Scheduler interface {
	Admit(ctx context.Context, req Request) (Ticket, error)
	Status() Status
}

// Status is what the admin endpoint reports.
type Status struct {
	GPU      *GPUStatus      `json:"gpu,omitempty"`
	Services []ServiceStatus `json:"services"`
	Queue    []QueuedRequest `json:"queue"`
}

type GPUStatus struct {
	TotalMiB    int `json:"total_mib"`
	UsedMiB     int `json:"used_mib"`
	ForeignMiB  int `json:"foreign_mib"`
	ReserveMiB  int `json:"reserve_mib"`
	HeadroomMiB int `json:"headroom_mib"`
}

type ServiceStatus struct {
	Name       string `json:"name"`
	Listen     string `json:"listen"`
	State      string `json:"state"` // stopped, parked, starting, idle, busy, unloading, unknown
	UsedMiB    int    `json:"used_mib"`
	PeakMiB    int    `json:"peak_mib"`
	LearnedMiB int    `json:"learned_mib,omitempty"`
	// JobPeakMiB is the profile peak the unit's current jobs reserve
	// (design section 4), when it is starting or busy with profile jobs only.
	JobPeakMiB  int  `json:"job_peak_mib,omitempty"`
	ReservedMiB int  `json:"reserved_mib"`
	InFlight    int  `json:"in_flight"`
	Pinned      bool `json:"pinned,omitempty"`
	KeepLoaded  bool `json:"keep_loaded,omitempty"` // loaded again when nothing else needs the VRAM
	// WaitEstimate is how long a new interactive request would wait (queue
	// plus recent job times); 0 when nothing is in the way or unknown.
	WaitEstimate time.Duration `json:"wait_estimate_ns,omitempty"`
}

type QueuedRequest struct {
	Service  string          `json:"service"`
	Model    string          `json:"model,omitempty"`
	Priority config.Priority `json:"priority"` // effective: aged batch shows as interactive
	Age      time.Duration   `json:"age_ns"`
}
