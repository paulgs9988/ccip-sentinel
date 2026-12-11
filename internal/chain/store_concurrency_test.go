package chain

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	dbstore "github.com/paulgs9988/ccip-sentinel/internal/store"
)

func TestStoreAppendSetPositionAndSetStatusCompleteWhileRawLogTransactionIsOpen(t *testing.T) {
	pool, store, chainID := newStoreTest(t)
	headers := chainHeaders(t, chainID, 4)
	operations := []struct {
		name   string
		marker byte
		run    func(pgx.Tx) error
	}{
		{name: "append", marker: 1, run: func(tx pgx.Tx) error {
			return store.Append(context.Background(), tx, chainID, []core.Header{headers[1]}, storeTestTime)
		}},
		{name: "set position", marker: 2, run: func(tx pgx.Tx) error {
			return store.SetPosition(context.Background(), tx, core.PositionUpdate{
				ChainID: chainID, ObservedAt: storeTestTime, Head: headers[4], Finalized: headers[2],
			})
		}},
		{name: "set status", marker: 3, run: func(tx pgx.Tx) error {
			return store.SetStatus(context.Background(), tx, chainID, core.ChainLive, "", storeTestTime)
		}},
	}
	for _, operation := range operations {
		t.Run(operation.name, func(t *testing.T) {
			release, waitHeld := holdTransaction(t, pool, func(tx pgx.Tx) error {
				return insertRawLog(tx, chainID, operation.marker)
			})
			completed := make(chan error, 1)
			go func() {
				completed <- dbstore.InTx(context.Background(), pool, func(tx pgx.Tx) error {
					if err := setLocalLockTimeout(tx); err != nil {
						return err
					}
					return operation.run(tx)
				})
			}()
			if err := <-completed; err != nil {
				t.Fatalf("operation while raw log transaction open: %v", err)
			}
			release()
			if err := waitHeld(); err != nil {
				t.Fatalf("commit raw log transaction: %v", err)
			}
		})
	}
}

func TestStoreRawLogInsertCompletesWhileAppendTransactionIsOpen(t *testing.T) {
	pool, store, chainID := newStoreTest(t)
	header := chainHeaders(t, chainID, 1)[1]
	release, waitHeld := holdTransaction(t, pool, func(tx pgx.Tx) error {
		return store.Append(context.Background(), tx, chainID, []core.Header{header}, storeTestTime)
	})
	completed := make(chan error, 1)
	go func() {
		completed <- dbstore.InTx(context.Background(), pool, func(tx pgx.Tx) error {
			if err := setLocalLockTimeout(tx); err != nil {
				return err
			}
			return insertRawLog(tx, chainID, 9)
		})
	}()
	if err := <-completed; err != nil {
		t.Fatalf("raw log insert while append transaction open: %v", err)
	}
	release()
	if err := waitHeld(); err != nil {
		t.Fatalf("commit append transaction: %v", err)
	}
}

func TestStoreSetVerifiedThenReconciliationAndAppendThenSetPositionCannotDeadlock(t *testing.T) {
	pool, store, chainID := newStoreTest(t)
	headers := chainHeaders(t, chainID, 5)
	requireTx(t, pool, func(tx pgx.Tx) error {
		return store.SetPosition(context.Background(), tx, core.PositionUpdate{
			ChainID: chainID, ObservedAt: storeTestTime, Head: headers[4], Finalized: headers[2],
		})
	})

	verifiedTx, err := pool.Begin(context.Background())
	if err != nil {
		t.Fatalf("begin verified transaction: %v", err)
	}
	defer func() { _ = verifiedTx.Rollback(context.Background()) }()
	if err := setLocalLockTimeout(verifiedTx); err != nil {
		t.Fatalf("set verified transaction lock timeout: %v", err)
	}
	if err := store.SetVerified(context.Background(), verifiedTx, chainID, 2, storeTestTime); err != nil {
		t.Fatalf("SetVerified(): %v", err)
	}

	appendTx, err := pool.Begin(context.Background())
	if err != nil {
		t.Fatalf("begin append transaction: %v", err)
	}
	defer func() { _ = appendTx.Rollback(context.Background()) }()
	if err := setLocalLockTimeout(appendTx); err != nil {
		t.Fatalf("set append transaction lock timeout: %v", err)
	}
	if err := store.Append(context.Background(), appendTx, chainID, []core.Header{headers[5]}, storeTestTime); err != nil {
		t.Fatalf("Append(): %v", err)
	}

	reconciliationDone := make(chan error, 1)
	go func() {
		_, execErr := verifiedTx.Exec(context.Background(), `INSERT INTO reconciliation_runs (
chain_id, from_block, to_block, checked_at, outcome,
logs_stored, logs_refetched, missing, extra
) VALUES ($1, 0, 1, $2, 'match', 0, 0, 0, 0)`, chainID, storeTestTime)
		reconciliationDone <- execErr
	}()
	positionDone := make(chan error, 1)
	go func() {
		positionDone <- store.SetPosition(context.Background(), appendTx, core.PositionUpdate{
			ChainID: chainID, ObservedAt: storeTestTime, Head: headers[5], Finalized: headers[2],
		})
	}()

	if err := <-reconciliationDone; err != nil {
		t.Fatalf("insert reconciliation run: %v", err)
	}
	if err := verifiedTx.Commit(context.Background()); err != nil {
		t.Fatalf("commit verified transaction: %v", err)
	}
	if err := <-positionDone; err != nil {
		t.Fatalf("SetPosition() after append: %v", err)
	}
	if err := appendTx.Commit(context.Background()); err != nil {
		t.Fatalf("commit append transaction: %v", err)
	}
}

func holdTransaction(
	t *testing.T,
	pool interface {
		Begin(context.Context) (pgx.Tx, error)
	},
	setup func(pgx.Tx) error,
) (func(), func() error) {
	t.Helper()
	release := make(chan struct{})
	ready := make(chan error, 1)
	done := make(chan error, 1)
	go func() {
		tx, err := pool.Begin(context.Background())
		if err != nil {
			ready <- err
			done <- err
			return
		}
		if err := setup(tx); err != nil {
			_ = tx.Rollback(context.Background())
			ready <- err
			done <- err
			return
		}
		ready <- nil
		<-release
		done <- tx.Commit(context.Background())
	}()
	if err := <-ready; err != nil {
		t.Fatalf("prepare held transaction: %v", err)
	}
	var releaseOnce sync.Once
	releaseHeld := func() {
		releaseOnce.Do(func() { close(release) })
	}
	var waitOnce sync.Once
	var heldErr error
	waitHeld := func() error {
		releaseHeld()
		waitOnce.Do(func() { heldErr = <-done })
		return heldErr
	}
	t.Cleanup(func() {
		if err := waitHeld(); err != nil {
			t.Errorf("finish held transaction: %v", err)
		}
	})
	return releaseHeld, waitHeld
}

func setLocalLockTimeout(tx pgx.Tx) error {
	_, err := tx.Exec(context.Background(), `SET LOCAL lock_timeout = '2s'`)
	return err
}

func insertRawLog(tx pgx.Tx, chainID core.ChainID, marker byte) error {
	hash := make([]byte, 32)
	hash[0] = marker
	txHash := make([]byte, 32)
	txHash[0] = marker
	address := make([]byte, 20)
	address[0] = marker
	_, err := tx.Exec(context.Background(), `INSERT INTO raw_logs (
chain_id, block_hash, log_index, block_number, block_time,
tx_hash, tx_index, address, topics, data, source, ingested_at
) VALUES ($1, $2, 0, 0, $3, $4, 0, $5, ARRAY[]::bytea[], $6, 'live', $3)`,
		chainID, hash, storeTestTime, txHash, address, []byte(fmt.Sprintf("log-%d", marker)))
	return err
}
