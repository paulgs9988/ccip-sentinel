package core

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
)

// PruneFunc deletes rows of one kind that are past their retention period: at
// most limit rows that became eligible before cutoff, inside the caller's
// transaction. It reports how many rows it deleted; fewer than limit means
// that none are left for now.
//
// The package that owns a table provides the function for it. The program's
// wiring hands the functions to the retention job, which therefore imports no
// package that owns a table.
type PruneFunc func(ctx context.Context, tx pgx.Tx, cutoff time.Time, limit int) (deleted int, err error)
