package registry

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

type laneStatusCollector struct {
	pool      *pgxpool.Pool
	chainID   core.ChainID
	chainName string
	status    *prometheus.Desc
}

func newLaneStatusCollector(pool *pgxpool.Pool, cfg ChainConfig) *laneStatusCollector {
	return &laneStatusCollector{
		pool: pool, chainID: cfg.ChainID, chainName: cfg.ChainName,
		status: prometheus.NewDesc(
			"sentinel_lane_side_status", "Lane-status/v1 conclusions for a lane side; 1 means the labeled statement holds and 0 means it does not.",
			[]string{"chain", "role", "remote", "status"}, nil),
	}
}

func (c *laneStatusCollector) Describe(ch chan<- *prometheus.Desc) { ch <- c.status }

type laneSideStatus struct {
	role, remote  string
	configuration ConfigConclusion
	curse         CurseConclusion
}

func (s *laneSideStatus) add(answers SideAnswers) {
	configuration, curse := Conclusion(answers)
	if configuration == ConfigDisabled || s.configuration != ConfigDisabled && configuration == ConfigUnknown {
		s.configuration = configuration
	}
	if curse == CurseActive || s.curse != CurseActive && curse == CurseUnknown {
		s.curse = curse
	}
}

func (c *laneStatusCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	rows, err := c.pool.Query(ctx, `
SELECT lc.role, lc.remote_selector::text, lc.enabled, lc.fee_quoter_enabled,
       lc.cursed, lc.globally_cursed, lc.router_cursed
FROM lane_contracts lc
WHERE lc.chain_id = $1 AND lc.active AND lc.confirmed AND lc.watched
ORDER BY lc.role, lc.remote_selector, lc.address`, c.chainID)
	if err != nil {
		return
	}
	defer rows.Close()
	var current *laneSideStatus
	emit := func() {
		if current == nil {
			return
		}
		unknown := current.configuration == ConfigUnknown || current.curse == CurseUnknown
		for _, metric := range []struct {
			status string
			value  bool
		}{
			{status: "enabled", value: current.configuration == ConfigEnabled},
			{status: "disabled", value: current.configuration == ConfigDisabled},
			{status: "cursed", value: current.curse == CurseActive},
			{status: "unknown", value: unknown},
		} {
			value := 0.0
			if metric.value {
				value = 1
			}
			ch <- prometheus.MustNewConstMetric(c.status, prometheus.GaugeValue, value,
				c.chainName, current.role, current.remote, metric.status)
		}
	}
	for rows.Next() {
		var role, remote string
		var enabled, feeEnabled, cursed, globallyCursed, routerCursed *bool
		if rows.Scan(&role, &remote, &enabled, &feeEnabled, &cursed, &globallyCursed, &routerCursed) != nil {
			return
		}
		if current == nil || current.role != role || current.remote != remote {
			emit()
			current = &laneSideStatus{role: role, remote: remote,
				configuration: ConfigEnabled, curse: CurseClear}
		}
		current.add(SideAnswers{
			Role:             Role(role),
			Enabled:          truthFromPointer(enabled),
			FeeQuoterEnabled: truthFromPointer(feeEnabled),
			Cursed:           truthFromPointer(cursed),
			GloballyCursed:   truthFromPointer(globallyCursed),
			RouterCursed:     truthFromPointer(routerCursed),
		})
	}
	if rows.Err() == nil {
		emit()
	}
}

func truthFromPointer(value *bool) Truth {
	if value == nil {
		return TruthUnknown
	}
	if *value {
		return TruthTrue
	}
	return TruthFalse
}
