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

func (r *Registry) recordUnknownIfEmpty(ctx context.Context, lease core.Lease, reason string) error {
	return store.InTx(ctx, r.pool, func(tx pgx.Tx) error {
		if err := r.leases.CheckFence(ctx, tx, lease); err != nil {
			return err
		}
		addresses, err := filterAddresses(ctx, tx, r.cfg.ChainID)
		if err != nil || len(addresses) != 0 {
			return err
		}
		return r.window.SetStatus(ctx, tx, r.cfg.ChainID, core.ChainUnknown, reason, r.clock.Now())
	})
}
