package registry

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

type registryMetrics struct {
	discoveries  *prometheus.CounterVec
	statusChecks *prometheus.CounterVec
}

func newRegistryMetrics(
	pool *pgxpool.Pool,
	clock core.Clock,
	cfg ChainConfig,
	registerer prometheus.Registerer,
) (*registryMetrics, error) {
	if registerer == nil {
		registerer = prometheus.NewRegistry()
	}
	metrics := &registryMetrics{
		discoveries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "sentinel_registry_discoveries_total",
			Help: "Contract discovery runs by outcome.",
		}, []string{"chain", "outcome"}),
		statusChecks: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "sentinel_registry_status_checks_total",
			Help: "Lane status checks by outcome.",
		}, []string{"chain", "outcome"}),
	}
	for name, collector := range map[string]prometheus.Collector{
		"discoveries":     metrics.discoveries,
		"status checks":   metrics.statusChecks,
		"database gauges": newRegistryCollector(pool, clock, cfg),
		"lane status":     newLaneStatusCollector(pool, cfg),
	} {
		if err := registerer.Register(collector); err != nil {
			return nil, fmt.Errorf("register registry %s metric: %w", name, err)
		}
	}
	return metrics, nil
}

type registryCollector struct {
	pool        *pgxpool.Pool
	clock       core.Clock
	chainID     core.ChainID
	chainName   string
	contracts   *prometheus.Desc
	unconfirmed *prometheus.Desc
	rampsAge    *prometheus.Desc
}

func newRegistryCollector(pool *pgxpool.Pool, clock core.Clock, cfg ChainConfig) *registryCollector {
	return &registryCollector{
		pool: pool, clock: clock, chainID: cfg.ChainID, chainName: cfg.ChainName,
		contracts: prometheus.NewDesc(
			"sentinel_registry_contracts", "Contracts on record.",
			[]string{"chain", "role", "supported"}, nil),
		unconfirmed: prometheus.NewDesc(
			"sentinel_registry_unconfirmed_pairs", "Router pairs waiting for confirmation.",
			[]string{"chain"}, nil),
		rampsAge: prometheus.NewDesc(
			"sentinel_registry_ramps_read_age_seconds", "Age of the last complete Router OffRamp-list read.",
			[]string{"chain"}, nil),
	}
}

func (c *registryCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.contracts
	ch <- c.unconfirmed
	ch <- c.rampsAge
}

func (c *registryCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	rows, err := c.pool.Query(ctx, `
SELECT role, supported, count(*)
FROM contracts WHERE chain_id = $1
GROUP BY role, supported`, c.chainID)
	if err == nil {
		for rows.Next() {
			var role string
			var supported bool
			var count int64
			if rows.Scan(&role, &supported, &count) == nil {
				ch <- prometheus.MustNewConstMetric(c.contracts, prometheus.GaugeValue,
					float64(count), c.chainName, role, strconv.FormatBool(supported))
			}
		}
		rows.Close()
	}
	var unconfirmed int64
	if c.pool.QueryRow(ctx, `SELECT count(*) FROM lane_contracts WHERE chain_id = $1 AND NOT confirmed`,
		c.chainID).Scan(&unconfirmed) == nil {
		ch <- prometheus.MustNewConstMetric(c.unconfirmed, prometheus.GaugeValue,
			float64(unconfirmed), c.chainName)
	}
	var readAt *time.Time
	if c.pool.QueryRow(ctx, `
SELECT ramps_read_at FROM contracts
WHERE chain_id = $1 AND role = 'router'`, c.chainID).Scan(&readAt) == nil && readAt != nil {
		age := c.clock.Now().Sub(*readAt).Seconds()
		ch <- prometheus.MustNewConstMetric(c.rampsAge, prometheus.GaugeValue,
			max(0, age), c.chainName)
	}
}
