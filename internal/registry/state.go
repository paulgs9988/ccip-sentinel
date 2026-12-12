package registry

import (
	"context"

	"github.com/jackc/pgx/v5"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/store"
)

func (r *Registry) logFailure(operation string, err error) {
	r.logger.Error("registry "+operation+" failed", "chain", r.cfg.ChainName,
		"kind", errorKind(err), "error", err)
}

func errorKind(err error) string {
	kind := core.KindOf(err)
	return kind.String()
}

func (r *Registry) recordUnknownIfEmpty(ctx context.Context, lease core.Lease) error {
	return store.InTx(ctx, r.pool, func(tx pgx.Tx) error {
		if err := r.leases.CheckFence(ctx, tx, lease); err != nil {
			return err
		}
		addresses, err := filterAddresses(ctx, tx, r.cfg.ChainID)
		if err != nil || len(addresses) != 0 {
			return err
		}
		var hasRouter, hasSupportedRamp, hasUnconfirmedPair bool
		if err := tx.QueryRow(ctx, `SELECT
    EXISTS (SELECT 1 FROM contracts WHERE chain_id = $1 AND role = 'router'),
    EXISTS (SELECT 1 FROM contracts WHERE chain_id = $1 AND role IN ('onramp', 'offramp') AND supported),
    EXISTS (SELECT 1 FROM lane_contracts WHERE chain_id = $1 AND NOT confirmed)`,
			r.cfg.ChainID).Scan(&hasRouter, &hasSupportedRamp, &hasUnconfirmedPair); err != nil {
			return store.Classify(err)
		}
		reason := "Router not validated"
		switch {
		case hasRouter && !hasSupportedRamp:
			reason = "no supported ramp"
		case hasUnconfirmedPair:
			reason = "first pair not confirmed yet"
		case hasRouter:
			reason = "no supported confirmed ramp"
		}
		return r.window.SetStatus(ctx, tx, r.cfg.ChainID, core.ChainUnknown, reason, r.clock.Now())
	})
}
