package incident

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
)

type collector struct {
	pool *pgxpool.Pool
	open *prometheus.Desc
}

func newCollector(pool *pgxpool.Pool) prometheus.Collector {
	return &collector{
		pool: pool,
		open: prometheus.NewDesc(
			"sentinel_incidents_open",
			"Open incidents grouped by kind and severity.",
			[]string{"kind", "severity"}, nil,
		),
	}
}

func (c *collector) Describe(ch chan<- *prometheus.Desc) { ch <- c.open }

func (c *collector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	rows, err := c.pool.Query(ctx, `
SELECT kind, severity, count(*)
FROM incidents
WHERE status = 'open'
GROUP BY kind, severity`)
	if err != nil {
		return
	}
	defer rows.Close()
	type sample struct {
		kind     string
		severity string
		count    int64
	}
	var samples []sample
	for rows.Next() {
		var value sample
		if err := rows.Scan(&value.kind, &value.severity, &value.count); err != nil {
			return
		}
		samples = append(samples, value)
	}
	if rows.Err() != nil {
		return
	}
	for _, value := range samples {
		ch <- prometheus.MustNewConstMetric(c.open, prometheus.GaugeValue, float64(value.count), value.kind, value.severity)
	}
}
