package ingest

import (
	"errors"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

type engineMetrics struct {
	nextBlock         *prometheus.GaugeVec
	lagBlocks         *prometheus.GaugeVec
	lagSeconds        *prometheus.GaugeVec
	batches           *prometheus.CounterVec
	logs              *prometheus.CounterVec
	duration          *prometheus.HistogramVec
	span              *prometheus.GaugeVec
	logsOrphaned      *prometheus.CounterVec
	backfillRemaining *prometheus.GaugeVec
	reconcileRuns     *prometheus.CounterVec
	reconcileMissing  *prometheus.CounterVec
	reconcileExtra    *prometheus.CounterVec
}

func newEngineMetrics(reg prometheus.Registerer) (engineMetrics, error) {
	var out engineMetrics
	var err error
	if out.nextBlock, err = registerGaugeVec(reg, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "sentinel_ingest_next_block",
		Help: "First block not yet ingested by the live stream.",
	}, []string{"chain"})); err != nil {
		return engineMetrics{}, err
	}
	if out.lagBlocks, err = registerGaugeVec(reg, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "sentinel_ingest_lag_blocks",
		Help: "Live cursor lag behind the observed head in blocks.",
	}, []string{"chain"})); err != nil {
		return engineMetrics{}, err
	}
	if out.lagSeconds, err = registerGaugeVec(reg, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "sentinel_ingest_lag_seconds",
		Help: "Block-time lag between the observed head and the newest ingested range.",
	}, []string{"chain"})); err != nil {
		return engineMetrics{}, err
	}
	if out.batches, err = registerCounterVec(reg, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "sentinel_ingest_batches_total",
		Help: "Ingestion range attempts by source and outcome.",
	}, []string{"chain", "source", "outcome"})); err != nil {
		return engineMetrics{}, err
	}
	if out.logs, err = registerCounterVec(reg, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "sentinel_ingest_logs_total",
		Help: "Logs committed by ingestion source.",
	}, []string{"chain", "source"})); err != nil {
		return engineMetrics{}, err
	}
	if out.duration, err = registerHistogramVec(reg, prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "sentinel_ingest_batch_duration_seconds",
		Help:    "Ingestion batch stage duration.",
		Buckets: prometheus.DefBuckets,
	}, []string{"chain", "source", "stage"})); err != nil {
		return engineMetrics{}, err
	}
	if out.span, err = registerGaugeVec(reg, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "sentinel_ingest_range_span_blocks",
		Help: "Current adaptive live range span in blocks.",
	}, []string{"chain"})); err != nil {
		return engineMetrics{}, err
	}
	if out.logsOrphaned, err = registerCounterVec(reg, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "sentinel_ingest_logs_orphaned_total",
		Help: "Canonical logs marked orphaned by live rollback.",
	}, []string{"chain"})); err != nil {
		return engineMetrics{}, err
	}
	if out.backfillRemaining, err = registerGaugeVec(reg, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "sentinel_ingest_backfill_blocks_remaining",
		Help: "Blocks remaining across active backfill streams.",
	}, []string{"chain"})); err != nil {
		return engineMetrics{}, err
	}
	if out.reconcileRuns, err = registerCounterVec(reg, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "sentinel_reconcile_runs_total",
		Help: "Finalized range reconciliation passes by outcome.",
	}, []string{"chain", "outcome"})); err != nil {
		return engineMetrics{}, err
	}
	if out.reconcileMissing, err = registerCounterVec(reg, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "sentinel_reconcile_logs_missing_total",
		Help: "Canonical chain logs missing from stored canonical data during reconciliation.",
	}, []string{"chain"})); err != nil {
		return engineMetrics{}, err
	}
	if out.reconcileExtra, err = registerCounterVec(reg, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "sentinel_reconcile_logs_extra_total",
		Help: "Stored canonical logs absent or different on the canonical chain during reconciliation.",
	}, []string{"chain"})); err != nil {
		return engineMetrics{}, err
	}
	return out, nil
}

func registerGaugeVec(reg prometheus.Registerer, collector *prometheus.GaugeVec) (*prometheus.GaugeVec, error) {
	if err := reg.Register(collector); err != nil {
		var already prometheus.AlreadyRegisteredError
		if errors.As(err, &already) {
			if existing, ok := already.ExistingCollector.(*prometheus.GaugeVec); ok {
				return existing, nil
			}
		}
		return nil, core.E(core.KindInvalidRequest, "ingest.metrics", err)
	}
	return collector, nil
}

func registerCounterVec(reg prometheus.Registerer, collector *prometheus.CounterVec) (*prometheus.CounterVec, error) {
	if err := reg.Register(collector); err != nil {
		var already prometheus.AlreadyRegisteredError
		if errors.As(err, &already) {
			if existing, ok := already.ExistingCollector.(*prometheus.CounterVec); ok {
				return existing, nil
			}
		}
		return nil, core.E(core.KindInvalidRequest, "ingest.metrics", err)
	}
	return collector, nil
}

func registerHistogramVec(
	reg prometheus.Registerer,
	collector *prometheus.HistogramVec,
) (*prometheus.HistogramVec, error) {
	if err := reg.Register(collector); err != nil {
		var already prometheus.AlreadyRegisteredError
		if errors.As(err, &already) {
			if existing, ok := already.ExistingCollector.(*prometheus.HistogramVec); ok {
				return existing, nil
			}
		}
		return nil, core.E(core.KindInvalidRequest, "ingest.metrics", err)
	}
	return collector, nil
}
