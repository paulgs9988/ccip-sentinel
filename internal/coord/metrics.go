package coord

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

type outboxCollector struct {
	pool    *pgxpool.Pool
	clock   core.Clock
	pending *prometheus.Desc
	oldest  *prometheus.Desc
}

func newOutboxCollector(pool *pgxpool.Pool, clock core.Clock) prometheus.Collector {
	return &outboxCollector{
		pool:  pool,
		clock: clock,
		pending: prometheus.NewDesc(
			"sentinel_outbox_pending",
			"Undelivered and unburied outbox messages.",
			[]string{"topic"}, nil,
		),
		oldest: prometheus.NewDesc(
			"sentinel_outbox_oldest_pending_age_seconds",
			"Age of the oldest undelivered and unburied outbox message.",
			[]string{"topic"}, nil,
		),
	}
}

func (c *outboxCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.pending
	ch <- c.oldest
}

func (c *outboxCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	rows, err := c.pool.Query(ctx, `
SELECT topic, count(*), min(created_at)
FROM outbox
WHERE delivered_at IS NULL AND buried_at IS NULL
GROUP BY topic`)
	if err != nil {
		return
	}
	defer rows.Close()
	now := c.clock.Now()
	type sample struct {
		topic  string
		count  int64
		oldest time.Time
	}
	var samples []sample
	for rows.Next() {
		var value sample
		if err := rows.Scan(&value.topic, &value.count, &value.oldest); err != nil {
			return
		}
		samples = append(samples, value)
	}
	if rows.Err() != nil {
		return
	}
	for _, value := range samples {
		age := max(0, now.Sub(value.oldest).Seconds())
		ch <- prometheus.MustNewConstMetric(c.pending, prometheus.GaugeValue, float64(value.count), value.topic)
		ch <- prometheus.MustNewConstMetric(c.oldest, prometheus.GaugeValue, age, value.topic)
	}
}
