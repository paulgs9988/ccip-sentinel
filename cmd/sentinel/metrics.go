package main

import (
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
)

type poolCollector struct {
	pool     *pgxpool.Pool
	acquired *prometheus.Desc
	idle     *prometheus.Desc
	maximum  *prometheus.Desc
}

func newPoolCollector(pool *pgxpool.Pool) prometheus.Collector {
	return &poolCollector{
		pool: pool,
		acquired: prometheus.NewDesc(
			"sentinel_db_pool_acquired_connections", "Database connections currently acquired.", nil, nil,
		),
		idle: prometheus.NewDesc(
			"sentinel_db_pool_idle_connections", "Database connections currently idle.", nil, nil,
		),
		maximum: prometheus.NewDesc(
			"sentinel_db_pool_max_connections", "Configured maximum database connections.", nil, nil,
		),
	}
}

func (c *poolCollector) Describe(output chan<- *prometheus.Desc) {
	output <- c.acquired
	output <- c.idle
	output <- c.maximum
}

func (c *poolCollector) Collect(output chan<- prometheus.Metric) {
	statistics := c.pool.Stat()
	output <- prometheus.MustNewConstMetric(c.acquired, prometheus.GaugeValue, float64(statistics.AcquiredConns()))
	output <- prometheus.MustNewConstMetric(c.idle, prometheus.GaugeValue, float64(statistics.IdleConns()))
	output <- prometheus.MustNewConstMetric(c.maximum, prometheus.GaugeValue, float64(statistics.MaxConns()))
}
