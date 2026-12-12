package api

import (
	"fmt"

	"github.com/prometheus/client_golang/prometheus"
)

type metrics struct {
	requests *prometheus.CounterVec
	duration *prometheus.HistogramVec
	clients  prometheus.Gauge
	events   *prometheus.CounterVec
	resyncs  *prometheus.CounterVec
}

func newMetrics(registerer prometheus.Registerer) (*metrics, error) {
	if registerer == nil {
		registerer = prometheus.NewRegistry()
	}
	m := &metrics{
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "sentinel_http_requests_total",
			Help: "Requests served.",
		}, []string{"route", "status"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "sentinel_http_request_duration_seconds",
			Help: "Time from request receipt through response completion, excluding streams.",
		}, []string{"route"}),
		clients: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "sentinel_stream_clients",
			Help: "Open event streams of this process.",
		}),
		events: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "sentinel_stream_events_total",
			Help: "Events sent to stream clients.",
		}, []string{"event"}),
		resyncs: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "sentinel_stream_resyncs_total",
			Help: "Resync events sent to stream clients.",
		}, []string{"reason"}),
	}
	for _, collector := range []prometheus.Collector{m.requests, m.duration, m.clients, m.events, m.resyncs} {
		if err := registerer.Register(collector); err != nil {
			return nil, fmt.Errorf("register API metrics: %w", err)
		}
	}
	return m, nil
}
