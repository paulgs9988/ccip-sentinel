package lifecycle

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

type projectorMetrics struct {
	events              *prometheus.CounterVec
	decodeFailures      *prometheus.CounterVec
	duration            *prometheus.HistogramVec
	summaries           *prometheus.CounterVec
	executionLatency    *prometheus.HistogramVec
	finalityLatency     *prometheus.HistogramVec
	executedBeforeReady *prometheus.CounterVec
	enrichment          *prometheus.CounterVec
}

func newProjectorMetrics(
	reg prometheus.Registerer, pool *pgxpool.Pool, chains map[core.ChainID]Chain,
) (projectorMetrics, error) {
	if reg == nil {
		reg = prometheus.NewRegistry()
	}
	m := projectorMetrics{
		events: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "sentinel_ccip_events_total",
			Help: "CCIP event rows inserted."}, []string{"chain", "event", "version"}),
		decodeFailures: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "sentinel_ccip_decode_failures_total",
			Help: "CCIP logs put into quarantine."}, []string{"chain", "reason"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "sentinel_lifecycle_project_duration_seconds",
			Help: "Lifecycle projection call duration."}, []string{"chain", "source"}),
		summaries: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "sentinel_lifecycle_summaries_written_total",
			Help: "Message summaries inserted or changed."}, []string{"chain"}),
		executionLatency: prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "sentinel_message_execution_latency_seconds",
			Help: "Observed message execution latency."}, []string{"source", "dest", "version"}),
		finalityLatency: prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "sentinel_message_finality_latency_seconds",
			Help: "Witnessed source finality latency."}, []string{"chain"}),
		executedBeforeReady: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "sentinel_messages_executed_before_ready_total",
			Help: "Messages first recorded executed before readiness."}, []string{"source", "dest"}),
		enrichment: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "sentinel_lifecycle_enrichment_total",
			Help: "Attempts to fetch execution transactions."}, []string{"chain", "outcome"}),
	}
	collectors := []prometheus.Collector{m.events, m.decodeFailures, newQuarantineCollector(pool, chains), m.duration, m.summaries,
		m.executionLatency, m.finalityLatency, m.executedBeforeReady, m.enrichment}
	for _, collector := range collectors {
		if err := reg.Register(collector); err != nil {
			var already prometheus.AlreadyRegisteredError
			if errors.As(err, &already) {
				return projectorMetrics{}, err
			}
			return projectorMetrics{}, err
		}
	}
	return m, nil
}

type quarantineCollector struct {
	pool   *pgxpool.Pool
	chains map[core.ChainID]string
	desc   *prometheus.Desc
}

func newQuarantineCollector(pool *pgxpool.Pool, configured map[core.ChainID]Chain) prometheus.Collector {
	chains := make(map[core.ChainID]string, len(configured))
	for id, chain := range configured {
		chains[id] = chain.Name
	}
	return &quarantineCollector{pool: pool, chains: chains, desc: prometheus.NewDesc(
		"sentinel_ccip_quarantined_logs", "CCIP logs currently in quarantine.", []string{"chain"}, nil,
	)}
}

func (c *quarantineCollector) Describe(ch chan<- *prometheus.Desc) { ch <- c.desc }

func (c *quarantineCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	rows, err := c.pool.Query(ctx, `
SELECT chain_id, count(*)
FROM decode_failures
GROUP BY chain_id`)
	if err != nil {
		return
	}
	defer rows.Close()
	counts := make(map[core.ChainID]int64, len(c.chains))
	for rows.Next() {
		var chain core.ChainID
		var count int64
		if err := rows.Scan(&chain, &count); err != nil {
			return
		}
		counts[chain] = count
	}
	if rows.Err() != nil {
		return
	}
	for id, name := range c.chains {
		ch <- prometheus.MustNewConstMetric(c.desc, prometheus.GaugeValue, float64(counts[id]), name)
	}
}
