package app

import (
	"net/http"
	"strconv"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"gpusched/internal/sched"
)

// metrics are gpusched's Prometheus metrics (docs/design.md section 8). The
// label "service" is the scheduler unit: a service, or "service/model".
// Counters are fed by sched.Hooks; gauges are read from the broker's Status at
// scrape time.
type metrics struct {
	reg           *prometheus.Registry
	admissions    *prometheus.CounterVec
	passthrough   *prometheus.CounterVec
	rejections    *prometheus.CounterVec
	wait          *prometheus.HistogramVec
	unloads       *prometheus.CounterVec
	unloadFails   *prometheus.CounterVec
	coldStarts    *prometheus.CounterVec
	startFailures *prometheus.CounterVec
}

func newMetrics(status func() sched.Status) *metrics {
	m := &metrics{
		reg: prometheus.NewRegistry(),
		admissions: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gpusched_admissions_total", Help: "Requests admitted to their upstream.",
		}, []string{"service"}),
		passthrough: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gpusched_passthrough_total", Help: "Light requests (passthrough) sent to a running unit without a reservation; not in gpusched_admissions_total.",
		}, []string{"service"}),
		rejections: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gpusched_rejections_total", Help: "Requests answered by gpusched with an error (503 queue timeout, 507 never fits, 502 start failure, 404).",
		}, []string{"service", "code"}),
		wait: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "gpusched_queue_wait_seconds", Help: "Time admitted requests waited for VRAM (and for a cold start).",
			Buckets: prometheus.ExponentialBuckets(0.01, 4, 10),
		}, []string{"service"}),
		unloads: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gpusched_evictions_total", Help: "Unloads decided, by reason: evict (to make room), idle (idle_stop_after) or manual.",
		}, []string{"service", "reason"}),
		unloadFails: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gpusched_unload_failures_total", Help: "Unloads that did not free the VRAM.",
		}, []string{"service"}),
		coldStarts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gpusched_cold_starts_total", Help: "Starts of a stopped unit.",
		}, []string{"service"}),
		startFailures: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gpusched_start_failures_total", Help: "Starts that failed or never became ready.",
		}, []string{"service"}),
	}
	m.reg.MustRegister(m.admissions, m.passthrough, m.rejections, m.wait, m.unloads, m.unloadFails, m.coldStarts, m.startFailures,
		&statusCollector{status: status},
		collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	return m
}

func (m *metrics) handler() http.Handler {
	return promhttp.HandlerFor(m.reg, promhttp.HandlerOpts{Registry: m.reg})
}

// decision, startDone and unloadDone are the broker hooks that feed the
// counters.
func (m *metrics) decision(d sched.Decision) {
	switch d.Kind {
	case sched.DecideAdmit:
		if d.Light {
			m.passthrough.WithLabelValues(d.Unit).Inc()
			return
		}
		m.admissions.WithLabelValues(d.Unit).Inc()
		m.wait.WithLabelValues(d.Unit).Observe(d.Waited.Seconds())
	case sched.DecideReject:
		code := "error"
		if d.Rejection != nil {
			code = strconv.Itoa(d.Rejection.Status)
		}
		m.rejections.WithLabelValues(d.Unit, code).Inc()
	case sched.DecideStart:
		m.coldStarts.WithLabelValues(d.Unit).Inc()
	case sched.DecideUnload:
		m.unloads.WithLabelValues(d.Unit, d.Reason).Inc()
	}
}

func (m *metrics) startDone(unit string, err error) {
	if err != nil {
		m.startFailures.WithLabelValues(unit).Inc()
	}
}

func (m *metrics) unloadDone(unit, _ string, err error) {
	if err != nil {
		m.unloadFails.WithLabelValues(unit).Inc()
	}
}

var (
	descQueue    = prometheus.NewDesc("gpusched_queue_length", "Requests waiting for VRAM.", []string{"service"}, nil)
	descUsed     = prometheus.NewDesc("gpusched_vram_used_mib", "VRAM the unit holds now (NVML, or /api/ps for models).", []string{"service"}, nil)
	descPeak     = prometheus.NewDesc("gpusched_vram_peak_mib", "Expected peak: max(learned, vram_mib).", []string{"service"}, nil)
	descReserved = prometheus.NewDesc("gpusched_vram_reserved_mib", "Reservation: max(peak, used) while busy, used when idle.", []string{"service"}, nil)
	descState    = prometheus.NewDesc("gpusched_unit_state", "1 for the unit's current state.", []string{"service", "state"}, nil)
	descGPU      = prometheus.NewDesc("gpusched_gpu_mib", "GPU memory: total, used, foreign, reserve and headroom.", []string{"kind"}, nil)
)

var unitStates = []string{"stopped", "parked", "starting", "idle", "busy", "unloading"}

// statusCollector turns sched.Status into gauges at scrape time.
type statusCollector struct{ status func() sched.Status }

func (c *statusCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{descQueue, descUsed, descPeak, descReserved, descState, descGPU} {
		ch <- d
	}
}

func (c *statusCollector) Collect(ch chan<- prometheus.Metric) {
	st := c.status()
	queued := map[string]int{}
	for _, q := range st.Queue {
		queued[sched.UnitKey(q.Service, q.Model)]++
	}
	gauge := func(d *prometheus.Desc, v int, labels ...string) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, float64(v), labels...)
	}
	for _, s := range st.Services {
		gauge(descQueue, queued[s.Name], s.Name)
		delete(queued, s.Name)
		gauge(descUsed, s.UsedMiB, s.Name)
		gauge(descPeak, s.PeakMiB, s.Name)
		gauge(descReserved, s.ReservedMiB, s.Name)
		for _, state := range unitStates {
			v := 0
			if s.State == state {
				v = 1
			}
			gauge(descState, v, s.Name, state)
		}
	}
	for unit, n := range queued { // queued for a model that fell back to its service
		gauge(descQueue, n, unit)
	}
	if g := st.GPU; g != nil {
		gauge(descGPU, g.TotalMiB, "total")
		gauge(descGPU, g.UsedMiB, "used")
		gauge(descGPU, g.ForeignMiB, "foreign")
		gauge(descGPU, g.ReserveMiB, "reserve")
		gauge(descGPU, g.HeadroomMiB, "headroom")
	}
}
