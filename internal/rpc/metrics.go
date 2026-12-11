package rpc

import (
	"errors"

	"github.com/prometheus/client_golang/prometheus"
)

type poolMetrics struct {
	requests           *prometheus.CounterVec
	duration           *prometheus.HistogramVec
	retries            *prometheus.CounterVec
	rateWait           *prometheus.HistogramVec
	circuitState       *prometheus.GaugeVec
	circuitTransitions *prometheus.CounterVec
	head               *prometheus.GaugeVec
	healthy            *prometheus.GaugeVec
	methodUnavailable  *prometheus.GaugeVec
}

func newPoolMetrics(registerer prometheus.Registerer) (*poolMetrics, error) {
	if registerer == nil {
		registerer = prometheus.NewRegistry()
	}
	m := &poolMetrics{
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "sentinel_rpc_requests_total",
			Help: "JSON-RPC calls by final outcome."}, []string{"chain", "provider", "method", "outcome"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "sentinel_rpc_request_duration_seconds",
			Help: "JSON-RPC call duration."}, []string{"chain", "provider", "method"}),
		retries: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "sentinel_rpc_retries_total",
			Help: "JSON-RPC retries and provider failovers."}, []string{"chain", "method"}),
		rateWait: prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "sentinel_rpc_rate_limit_wait_seconds",
			Help: "Time spent waiting for provider rate capacity."}, []string{"chain", "provider"}),
		circuitState: prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "sentinel_rpc_circuit_state",
			Help: "Provider circuit state: closed 0, half-open 1, open 2."}, []string{"chain", "provider"}),
		circuitTransitions: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "sentinel_rpc_circuit_transitions_total",
			Help: "Provider circuit transitions."}, []string{"chain", "provider", "to"}),
		head: prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "sentinel_rpc_provider_head_block",
			Help: "Latest observed provider head block."}, []string{"chain", "provider"}),
		healthy: prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "sentinel_rpc_provider_healthy",
			Help: "Whether a provider is currently selectable."}, []string{"chain", "provider"}),
		methodUnavailable: prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "sentinel_rpc_method_unavailable",
			Help: "Whether a JSON-RPC method is unavailable on a provider."}, []string{"chain", "provider", "method"}),
	}
	var err error
	if m.requests, err = registerMetric(registerer, m.requests); err != nil {
		return nil, err
	}
	if m.duration, err = registerMetric(registerer, m.duration); err != nil {
		return nil, err
	}
	if m.retries, err = registerMetric(registerer, m.retries); err != nil {
		return nil, err
	}
	if m.rateWait, err = registerMetric(registerer, m.rateWait); err != nil {
		return nil, err
	}
	if m.circuitState, err = registerMetric(registerer, m.circuitState); err != nil {
		return nil, err
	}
	if m.circuitTransitions, err = registerMetric(registerer, m.circuitTransitions); err != nil {
		return nil, err
	}
	if m.head, err = registerMetric(registerer, m.head); err != nil {
		return nil, err
	}
	if m.healthy, err = registerMetric(registerer, m.healthy); err != nil {
		return nil, err
	}
	if m.methodUnavailable, err = registerMetric(registerer, m.methodUnavailable); err != nil {
		return nil, err
	}
	return m, nil
}

func registerMetric[T prometheus.Collector](registerer prometheus.Registerer, collector T) (T, error) {
	err := registerer.Register(collector)
	if err == nil {
		return collector, nil
	}
	var already prometheus.AlreadyRegisteredError
	if errors.As(err, &already) {
		if existing, sameType := already.ExistingCollector.(T); sameType {
			return existing, nil
		}
	}
	var zero T
	return zero, err
}
