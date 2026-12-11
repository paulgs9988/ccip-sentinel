package chain

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

const stateCollectionTimeout = 2 * time.Second

var chainStatuses = [...]core.ChainStatus{
	core.ChainSyncing,
	core.ChainLive,
	core.ChainDegraded,
	core.ChainHalted,
	core.ChainUnknown,
}

type stateCollector struct {
	pool              *pgxpool.Pool
	head              *prometheus.Desc
	safe              *prometheus.Desc
	finalized         *prometheus.Desc
	verified          *prometheus.Desc
	headTimestamp     *prometheus.Desc
	status            *prometheus.Desc
	invalidMetricDesc *prometheus.Desc
}

func newStateCollector(pool *pgxpool.Pool) *stateCollector {
	return &stateCollector{
		pool: pool,
		head: prometheus.NewDesc(
			"sentinel_chain_head_block", "Last recorded chain head block.", []string{"chain"}, nil),
		safe: prometheus.NewDesc(
			"sentinel_chain_safe_block", "Last recorded safe block.", []string{"chain"}, nil),
		finalized: prometheus.NewDesc(
			"sentinel_chain_finalized_block", "Last recorded finalized block.", []string{"chain"}, nil),
		verified: prometheus.NewDesc(
			"sentinel_chain_verified_block", "Highest recorded reconciled block.", []string{"chain"}, nil),
		headTimestamp: prometheus.NewDesc(
			"sentinel_chain_head_timestamp_seconds", "Timestamp of the last recorded chain head in Unix seconds.",
			[]string{"chain"}, nil),
		status: prometheus.NewDesc(
			"sentinel_chain_status", "Whether the chain is in each ingestion status.", []string{"chain", "status"}, nil),
		invalidMetricDesc: prometheus.NewDesc(
			"sentinel_chain_state_collection_error", "Error collecting committed chain state.", nil, nil),
	}
}

func registerStateCollector(reg prometheus.Registerer, collector *stateCollector) error {
	if err := reg.Register(collector); err != nil {
		var already prometheus.AlreadyRegisteredError
		if errors.As(err, &already) {
			if _, ok := already.ExistingCollector.(*stateCollector); ok {
				return nil
			}
		}
		return core.E(core.KindInvalidRequest, "chain.store.metrics", err)
	}
	return nil
}

func (c *stateCollector) Describe(descs chan<- *prometheus.Desc) {
	descs <- c.head
	descs <- c.safe
	descs <- c.finalized
	descs <- c.verified
	descs <- c.headTimestamp
	descs <- c.status
}

func (c *stateCollector) Collect(metrics chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), stateCollectionTimeout)
	defer cancel()

	rows, err := c.pool.Query(ctx, `SELECT
c.name, cs.status, cs.head_number, cs.head_time,
cs.safe_number, cs.finalized_number, cs.verified_number
FROM chain_state cs
JOIN chains c ON c.chain_id = cs.chain_id
ORDER BY c.name`)
	if err != nil {
		metrics <- prometheus.NewInvalidMetric(c.invalidMetricDesc, fmt.Errorf("query chain state: %w", err))
		return
	}
	defer rows.Close()

	for rows.Next() {
		var name, status string
		var head, safe, finalized, verified pgtype.Int8
		var headTime pgtype.Timestamptz
		if err := rows.Scan(&name, &status, &head, &headTime, &safe, &finalized, &verified); err != nil {
			metrics <- prometheus.NewInvalidMetric(c.invalidMetricDesc, fmt.Errorf("scan chain state: %w", err))
			return
		}
		collectOptionalBlock(metrics, c.head, name, head)
		collectOptionalBlock(metrics, c.safe, name, safe)
		collectOptionalBlock(metrics, c.finalized, name, finalized)
		collectOptionalBlock(metrics, c.verified, name, verified)
		if headTime.Valid {
			metrics <- prometheus.MustNewConstMetric(
				c.headTimestamp, prometheus.GaugeValue, float64(headTime.Time.Unix()), name)
		}
		for _, candidate := range chainStatuses {
			value := 0.0
			if status == string(candidate) {
				value = 1
			}
			metrics <- prometheus.MustNewConstMetric(c.status, prometheus.GaugeValue, value, name, string(candidate))
		}
	}
	if err := rows.Err(); err != nil {
		metrics <- prometheus.NewInvalidMetric(c.invalidMetricDesc, fmt.Errorf("read chain state: %w", err))
	}
}

func collectOptionalBlock(metrics chan<- prometheus.Metric, desc *prometheus.Desc, chain string, number pgtype.Int8) {
	if number.Valid {
		metrics <- prometheus.MustNewConstMetric(desc, prometheus.GaugeValue, float64(number.Int64), chain)
	}
}
