package chain

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	dbstore "github.com/paulgs9988/ccip-sentinel/internal/store"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

var storeTestTime = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

func TestStoreAppendStoresCanonicalBlocks(t *testing.T) {
	pool, store, chainID := newStoreTest(t)
	headers := chainHeaders(t, chainID, 3)
	requireTx(t, pool, func(tx pgx.Tx) error {
		return store.Append(context.Background(), tx, chainID, headers[1:], storeTestTime)
	})

	got := canonicalHeaders(t, pool, chainID)
	if !headersEqual(got, headers[1:]) {
		t.Fatalf("canonical headers = %#v, want %#v", got, headers[1:])
	}
}

func TestStoreTipReturnsNewestCanonicalBlock(t *testing.T) {
	pool, store, chainID := newStoreTest(t)
	headers := chainHeaders(t, chainID, 4)
	requireTx(t, pool, func(tx pgx.Tx) error {
		return store.Append(context.Background(), tx, chainID, []core.Header{headers[1], headers[4]}, storeTestTime)
	})

	tip, ok, err := store.Tip(context.Background(), chainID)
	if err != nil || !ok {
		t.Fatalf("Tip() = (%v, %v, %v)", tip, ok, err)
	}
	if !headerEqual(tip, headers[4]) {
		t.Fatalf("tip = %#v, want %#v", tip, headers[4])
	}
}

func TestStoreTipNeverReturnsAnOrphanedRow(t *testing.T) {
	pool, store, chainID := newStoreTest(t)
	headers := chainHeaders(t, chainID, 4)
	requireTx(t, pool, func(tx pgx.Tx) error {
		return store.Append(context.Background(), tx, chainID, headers[1:], storeTestTime)
	})
	requireTx(t, pool, func(tx pgx.Tx) error {
		_, err := store.Orphan(context.Background(), tx, chainID, 3, storeTestTime.Add(time.Minute))
		return err
	})
	tip, ok, err := store.Tip(context.Background(), chainID)
	if err != nil || !ok || tip != headers[3] {
		t.Fatalf("Tip() = (%#v, %v, %v), want canonical block 3", tip, ok, err)
	}
}

func TestStoreDescendingHonorsBelowAndLimit(t *testing.T) {
	pool, store, chainID := newStoreTest(t)
	headers := chainHeaders(t, chainID, 8)
	requireTx(t, pool, func(tx pgx.Tx) error {
		return store.Append(context.Background(), tx, chainID,
			[]core.Header{headers[1], headers[3], headers[5], headers[7]}, storeTestTime)
	})

	got, err := store.Descending(context.Background(), chainID, 7, 2)
	if err != nil {
		t.Fatalf("Descending(): %v", err)
	}
	want := []core.Header{headers[5], headers[3]}
	if !headersEqual(got, want) {
		t.Fatalf("descending = %#v, want %#v", got, want)
	}
}

func TestStoreDescendingDoesNotPreallocateTheRequestedLimit(t *testing.T) {
	_, store, chainID := newStoreTest(t)
	headers, err := store.Descending(context.Background(), chainID, 100, 32)
	if err != nil {
		t.Fatalf("Descending(): %v", err)
	}
	if len(headers) != 0 || cap(headers) != 0 {
		t.Fatalf("empty Descending() result len=%d cap=%d, want no requested-limit allocation", len(headers), cap(headers))
	}
}

func TestStoreAppendRejectsUnorderedDuplicateHeightAndAtOrBelowTipWithoutWriting(t *testing.T) {
	tests := []struct {
		name  string
		input func([]core.Header) []core.Header
		seed  bool
	}{
		{name: "unordered", input: func(h []core.Header) []core.Header { return []core.Header{h[3], h[2]} }},
		{name: "duplicate height", input: func(h []core.Header) []core.Header {
			duplicate := h[2]
			duplicate.Hash[0] ^= 0xff
			return []core.Header{h[2], duplicate}
		}},
		{name: "at or below tip", seed: true, input: func(h []core.Header) []core.Header { return []core.Header{h[2]} }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			pool, store, chainID := newStoreTest(t)
			headers := chainHeaders(t, chainID, 4)
			if test.seed {
				requireTx(t, pool, func(tx pgx.Tx) error {
					return store.Append(context.Background(), tx, chainID, []core.Header{headers[3]}, storeTestTime)
				})
			}
			before := countBlocks(t, pool, chainID)
			err := dbstore.InTx(context.Background(), pool, func(tx pgx.Tx) error {
				return store.Append(context.Background(), tx, chainID, test.input(headers), storeTestTime)
			})
			if core.KindOf(err) != core.KindInvalidRequest {
				t.Fatalf("Append() error = %v, want KindInvalidRequest", err)
			}
			if after := countBlocks(t, pool, chainID); after != before {
				t.Fatalf("block count changed from %d to %d", before, after)
			}
		})
	}
}

func TestStoreAppendRejectsAdjacentParentMismatchAsInconsistentWithoutWriting(t *testing.T) {
	pool, store, chainID := newStoreTest(t)
	headers := chainHeaders(t, chainID, 3)
	headers[2].ParentHash[0] ^= 0xff
	err := dbstore.InTx(context.Background(), pool, func(tx pgx.Tx) error {
		return store.Append(context.Background(), tx, chainID, headers[1:3], storeTestTime)
	})
	if core.KindOf(err) != core.KindInconsistent {
		t.Fatalf("Append() error = %v, want KindInconsistent", err)
	}
	if got := countBlocks(t, pool, chainID); got != 0 {
		t.Fatalf("stored %d blocks after rejected append", got)
	}
}

func TestStoreAppendRejectsParentMismatchAgainstStoredTipWithoutWriting(t *testing.T) {
	pool, store, chainID := newStoreTest(t)
	headers := chainHeaders(t, chainID, 3)
	requireTx(t, pool, func(tx pgx.Tx) error {
		return store.Append(context.Background(), tx, chainID, []core.Header{headers[1]}, storeTestTime)
	})
	headers[2].ParentHash[0] ^= 0xff
	err := dbstore.InTx(context.Background(), pool, func(tx pgx.Tx) error {
		return store.Append(context.Background(), tx, chainID, []core.Header{headers[2]}, storeTestTime)
	})
	if core.KindOf(err) != core.KindInconsistent {
		t.Fatalf("Append() error = %v, want KindInconsistent", err)
	}
	if got := countBlocks(t, pool, chainID); got != 1 {
		t.Fatalf("block count = %d, want 1", got)
	}
}

func TestStoreAppendAcceptsSparseGap(t *testing.T) {
	pool, store, chainID := newStoreTest(t)
	headers := chainHeaders(t, chainID, 5)
	requireTx(t, pool, func(tx pgx.Tx) error {
		return store.Append(context.Background(), tx, chainID, []core.Header{headers[1], headers[5]}, storeTestTime)
	})
	if got := countBlocks(t, pool, chainID); got != 2 {
		t.Fatalf("block count = %d, want 2", got)
	}
}

func TestStoreOrphanReturnsAscendingAndSetsOrphanedAt(t *testing.T) {
	pool, store, chainID := newStoreTest(t)
	headers := chainHeaders(t, chainID, 4)
	requireTx(t, pool, func(tx pgx.Tx) error {
		return store.Append(context.Background(), tx, chainID, headers[1:], storeTestTime)
	})
	at := storeTestTime.Add(time.Minute)
	var orphaned []core.BlockRef
	requireTx(t, pool, func(tx pgx.Tx) error {
		var err error
		orphaned, err = store.Orphan(context.Background(), tx, chainID, 2, at)
		return err
	})
	want := []core.BlockRef{headers[3].Ref(), headers[4].Ref()}
	if !slices.Equal(orphaned, want) {
		t.Fatalf("orphaned = %#v, want %#v", orphaned, want)
	}
	rows := countRows(t, pool, `SELECT count(*) FROM blocks
WHERE chain_id=$1 AND NOT canonical AND orphaned_at=$2`, chainID, at)
	if rows != 2 {
		t.Fatalf("rows with orphaned_at = %d, want 2", rows)
	}
}

func TestStoreAppendAllowsNewBlockAtOrphanedHeight(t *testing.T) {
	pool, store, chainID := newStoreTest(t)
	first := chainHeaders(t, chainID, 3)
	requireTx(t, pool, func(tx pgx.Tx) error {
		return store.Append(context.Background(), tx, chainID, first[1:], storeTestTime)
	})
	requireTx(t, pool, func(tx pgx.Tx) error {
		_, err := store.Orphan(context.Background(), tx, chainID, 1, storeTestTime.Add(time.Minute))
		return err
	})
	replacement := []core.Header{first[2], first[3]}
	replacement[0].Hash[0] ^= 0xff
	replacement[1].Hash[0] ^= 0xff
	replacement[1].ParentHash = replacement[0].Hash
	requireTx(t, pool, func(tx pgx.Tx) error {
		return store.Append(context.Background(), tx, chainID, replacement, storeTestTime.Add(2*time.Minute))
	})
	if got := countRows(t, pool, `SELECT count(*) FROM blocks WHERE chain_id=$1 AND canonical`, chainID); got != 3 {
		t.Fatalf("canonical count = %d, want 3", got)
	}
}

func TestStoreAppendRestoresAnOrphanedHashToCanonical(t *testing.T) {
	pool, store, chainID := newStoreTest(t)
	headers := chainHeaders(t, chainID, 3)
	requireTx(t, pool, func(tx pgx.Tx) error {
		return store.Append(context.Background(), tx, chainID, headers[1:], storeTestTime)
	})
	requireTx(t, pool, func(tx pgx.Tx) error {
		_, err := store.Orphan(context.Background(), tx, chainID, 0, storeTestTime.Add(time.Minute))
		return err
	})
	requireTx(t, pool, func(tx pgx.Tx) error {
		return store.Append(context.Background(), tx, chainID, headers[1:], storeTestTime.Add(2*time.Minute))
	})
	if got := countRows(t, pool, `SELECT count(*) FROM blocks
WHERE chain_id=$1 AND canonical AND orphaned_at IS NULL`, chainID); got != 3 {
		t.Fatalf("restored canonical count = %d, want 3", got)
	}
}

func TestStorePruneRemovesCanonicalAndOrphanedRowsThroughHeightAndReportsCount(t *testing.T) {
	pool, store, chainID := newStoreTest(t)
	headers := chainHeaders(t, chainID, 5)
	requireTx(t, pool, func(tx pgx.Tx) error {
		return store.Append(context.Background(), tx, chainID, headers[1:], storeTestTime)
	})
	requireTx(t, pool, func(tx pgx.Tx) error {
		_, err := store.Orphan(context.Background(), tx, chainID, 2, storeTestTime.Add(time.Minute))
		return err
	})
	var deleted int64
	requireTx(t, pool, func(tx pgx.Tx) error {
		var err error
		deleted, err = store.Prune(context.Background(), tx, chainID, 4)
		return err
	})
	if deleted != 4 {
		t.Fatalf("deleted = %d, want 4", deleted)
	}
	if got := countBlocks(t, pool, chainID); got != 1 {
		t.Fatalf("remaining blocks = %d, want 1", got)
	}
}

func TestStorePositionRoundTripAndStatusCreation(t *testing.T) {
	pool, store, chainID := newStoreTest(t)
	headers := chainHeaders(t, chainID, 8)
	safe := headers[6].Ref()
	update := core.PositionUpdate{
		ChainID: chainID, ObservedAt: storeTestTime,
		Head: headers[8], Safe: &safe, Finalized: headers[5],
	}
	requireTx(t, pool, func(tx pgx.Tx) error {
		return store.SetPosition(context.Background(), tx, update)
	})
	position, ok, err := store.Position(context.Background(), chainID)
	if err != nil || !ok {
		t.Fatalf("Position() = (%#v, %v, %v)", position, ok, err)
	}
	if position.Status != core.ChainUnknown || position.Head != headers[8].Ref() ||
		position.Safe != safe || position.Finalized != headers[5].Ref() ||
		position.HeadTime != headers[8].Time || position.FinalizedTime != headers[5].Time ||
		position.HeadObservedAt != storeTestTime || position.FinalizedObservedAt != storeTestTime {
		t.Fatalf("position did not round trip: %#v", position)
	}
	requireTx(t, pool, func(tx pgx.Tx) error {
		return store.SetStatus(context.Background(), tx, chainID, core.ChainLive, "caught up", storeTestTime.Add(time.Minute))
	})
	position, _, err = store.Position(context.Background(), chainID)
	if err != nil || position.Status != core.ChainLive || position.StatusReason != "caught up" {
		t.Fatalf("status round trip = %#v, %v", position, err)
	}
}

func TestStoreSetPositionKeepsFirstObservedTimeForUnchangedFinalizedBlock(t *testing.T) {
	pool, store, chainID := newStoreTest(t)
	headers := chainHeaders(t, chainID, 5)
	requireTx(t, pool, func(tx pgx.Tx) error {
		return store.SetPosition(context.Background(), tx, core.PositionUpdate{
			ChainID: chainID, ObservedAt: storeTestTime, Head: headers[4], Finalized: headers[2],
		})
	})
	requireTx(t, pool, func(tx pgx.Tx) error {
		return store.SetPosition(context.Background(), tx, core.PositionUpdate{
			ChainID: chainID, ObservedAt: storeTestTime.Add(time.Hour), Head: headers[5], Finalized: headers[2],
		})
	})
	position, _, err := store.Position(context.Background(), chainID)
	if err != nil || position.FinalizedObservedAt != storeTestTime {
		t.Fatalf("FinalizedObservedAt = %v, want first observation %v (err %v)",
			position.FinalizedObservedAt, storeTestTime, err)
	}
}

func TestStoreSetPositionMovesFinalizedObservedTimeOnlyWhenFinalizedAdvances(t *testing.T) {
	pool, store, chainID := newStoreTest(t)
	headers := chainHeaders(t, chainID, 6)
	second := storeTestTime.Add(time.Hour)
	third := second.Add(time.Hour)
	for _, update := range []core.PositionUpdate{
		{ChainID: chainID, ObservedAt: storeTestTime, Head: headers[4], Finalized: headers[2]},
		{ChainID: chainID, ObservedAt: second, Head: headers[5], Finalized: headers[3]},
		{ChainID: chainID, ObservedAt: third, Head: headers[6], Finalized: headers[3]},
	} {
		requireTx(t, pool, func(tx pgx.Tx) error {
			return store.SetPosition(context.Background(), tx, update)
		})
		position, _, err := store.Position(context.Background(), chainID)
		if err != nil {
			t.Fatalf("Position(): %v", err)
		}
		want := storeTestTime
		if update.Finalized.Number == 3 {
			want = second
		}
		if position.FinalizedObservedAt != want {
			t.Fatalf("finalized %d observed at %v, want %v", update.Finalized.Number, position.FinalizedObservedAt, want)
		}
	}
}

func TestStoreSetPositionNilSafeKeepsItAndRaisesItWhenFinalizedPasses(t *testing.T) {
	pool, store, chainID := newStoreTest(t)
	headers := chainHeaders(t, chainID, 9)
	safe := headers[5].Ref()
	requireTx(t, pool, func(tx pgx.Tx) error {
		return store.SetPosition(context.Background(), tx, core.PositionUpdate{
			ChainID: chainID, ObservedAt: storeTestTime, Head: headers[7], Safe: &safe, Finalized: headers[3],
		})
	})
	requireTx(t, pool, func(tx pgx.Tx) error {
		return store.SetPosition(context.Background(), tx, core.PositionUpdate{
			ChainID: chainID, ObservedAt: storeTestTime.Add(time.Minute), Head: headers[8], Finalized: headers[4],
		})
	})
	position, _, _ := store.Position(context.Background(), chainID)
	if position.Safe != safe {
		t.Fatalf("safe = %v, want retained %v", position.Safe, safe)
	}
	requireTx(t, pool, func(tx pgx.Tx) error {
		return store.SetPosition(context.Background(), tx, core.PositionUpdate{
			ChainID: chainID, ObservedAt: storeTestTime.Add(2 * time.Minute), Head: headers[9], Finalized: headers[6],
		})
	})
	position, _, _ = store.Position(context.Background(), chainID)
	if position.Safe != headers[6].Ref() {
		t.Fatalf("safe = %v, want raised final %v", position.Safe, headers[6].Ref())
	}
}

func TestStoreSetPositionRejectsFinalizedMovingBackOrChangingHashWithoutRecording(t *testing.T) {
	tests := []struct {
		name      string
		finalized func([]core.Header) core.Header
	}{
		{name: "moves backward", finalized: func(h []core.Header) core.Header { return h[3] }},
		{name: "changes hash", finalized: func(h []core.Header) core.Header {
			changed := h[4]
			changed.Hash[0] ^= 0xff
			return changed
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			pool, store, chainID := newStoreTest(t)
			headers := chainHeaders(t, chainID, 8)
			requireTx(t, pool, func(tx pgx.Tx) error {
				return store.SetPosition(context.Background(), tx, core.PositionUpdate{
					ChainID: chainID, ObservedAt: storeTestTime, Head: headers[7], Finalized: headers[4],
				})
			})
			err := dbstore.InTx(context.Background(), pool, func(tx pgx.Tx) error {
				return store.SetPosition(context.Background(), tx, core.PositionUpdate{
					ChainID: chainID, ObservedAt: storeTestTime.Add(time.Minute), Head: headers[8], Finalized: test.finalized(headers),
				})
			})
			if core.KindOf(err) != core.KindInvalidRequest {
				t.Fatalf("SetPosition() error = %v, want KindInvalidRequest", err)
			}
			position, _, _ := store.Position(context.Background(), chainID)
			if position.Head != headers[7].Ref() || position.Finalized != headers[4].Ref() {
				t.Fatalf("position changed after rejection: %#v", position)
			}
		})
	}
}

func TestStoreSetVerifiedIsMonotonic(t *testing.T) {
	pool, store, chainID := newStoreTest(t)
	headers := chainHeaders(t, chainID, 5)
	requireTx(t, pool, func(tx pgx.Tx) error {
		return store.SetPosition(context.Background(), tx, core.PositionUpdate{
			ChainID: chainID, ObservedAt: storeTestTime, Head: headers[5], Finalized: headers[3],
		})
	})
	requireTx(t, pool, func(tx pgx.Tx) error {
		return store.SetVerified(context.Background(), tx, chainID, 9, storeTestTime.Add(time.Minute))
	})
	requireTx(t, pool, func(tx pgx.Tx) error {
		return store.SetVerified(context.Background(), tx, chainID, 4, storeTestTime.Add(2*time.Minute))
	})
	position, _, _ := store.Position(context.Background(), chainID)
	if !position.VerifiedKnown || position.Verified != 9 || !position.UpdatedAt.Equal(storeTestTime.Add(time.Minute)) {
		t.Fatalf("verified position = %#v", position)
	}
}

func TestStoreSetVerifiedRejectsAChainWithoutARecordedPosition(t *testing.T) {
	pool, store, chainID := newStoreTest(t)
	err := dbstore.InTx(context.Background(), pool, func(tx pgx.Tx) error {
		return store.SetVerified(context.Background(), tx, chainID, 3, storeTestTime)
	})
	if core.KindOf(err) != core.KindInvalidRequest {
		t.Fatalf("SetVerified() error = %v, want KindInvalidRequest", err)
	}
}

func TestStoreSetVerifiedRejectsAStatusOnlyChainState(t *testing.T) {
	pool, store, chainID := newStoreTest(t)
	requireTx(t, pool, func(tx pgx.Tx) error {
		return store.SetStatus(context.Background(), tx, chainID, core.ChainSyncing, "starting", storeTestTime)
	})
	err := dbstore.InTx(context.Background(), pool, func(tx pgx.Tx) error {
		return store.SetVerified(context.Background(), tx, chainID, 3, storeTestTime)
	})
	if core.KindOf(err) != core.KindInvalidRequest {
		t.Fatalf("SetVerified() error = %v, want KindInvalidRequest", err)
	}
	position, known, readErr := store.Position(context.Background(), chainID)
	if readErr != nil || !known || position.VerifiedKnown {
		t.Fatalf("status-only position after rejection = (%#v, %v, %v)", position, known, readErr)
	}
}

func TestStoreRewindClearsFinalityAndLowersVerified(t *testing.T) {
	pool, store, chainID := newStoreTest(t)
	headers := chainHeaders(t, chainID, 10)
	safe := headers[8].Ref()
	requireTx(t, pool, func(tx pgx.Tx) error {
		return store.SetPosition(context.Background(), tx, core.PositionUpdate{
			ChainID: chainID, ObservedAt: storeTestTime, Head: headers[10], Safe: &safe, Finalized: headers[7],
		})
	})
	requireTx(t, pool, func(tx pgx.Tx) error {
		return store.SetVerified(context.Background(), tx, chainID, 9, storeTestTime)
	})
	requireTx(t, pool, func(tx pgx.Tx) error {
		return store.Rewind(context.Background(), tx, chainID, 4, storeTestTime.Add(time.Minute))
	})
	position, _, _ := store.Position(context.Background(), chainID)
	if position.SafeKnown || position.FinalizedKnown || !position.VerifiedKnown || position.Verified != 4 ||
		position.Head != headers[10].Ref() {
		t.Fatalf("rewound position = %#v", position)
	}
}

func TestStoreRewindDoesNotRaiseVerifiedHeight(t *testing.T) {
	pool, store, chainID := newStoreTest(t)
	headers := chainHeaders(t, chainID, 6)
	requireTx(t, pool, func(tx pgx.Tx) error {
		return store.SetPosition(context.Background(), tx, core.PositionUpdate{
			ChainID: chainID, ObservedAt: storeTestTime, Head: headers[6], Finalized: headers[3],
		})
	})
	requireTx(t, pool, func(tx pgx.Tx) error {
		return store.SetVerified(context.Background(), tx, chainID, 2, storeTestTime)
	})
	requireTx(t, pool, func(tx pgx.Tx) error {
		return store.Rewind(context.Background(), tx, chainID, 5, storeTestTime.Add(time.Minute))
	})
	position, _, err := store.Position(context.Background(), chainID)
	if err != nil || position.Verified != 2 {
		t.Fatalf("verified after rewind = %d, want 2 (err %v)", position.Verified, err)
	}
}

func TestStoreChainsNeverSeeEachOthersRows(t *testing.T) {
	pool := testkit.NewDB(t)
	first := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 11})
	second := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 22})
	store, err := NewStore(pool, prometheus.NewRegistry())
	if err != nil {
		t.Fatalf("NewStore(): %v", err)
	}
	firstHeaders := chainHeaders(t, first.ChainID, 2)
	secondHeaders := chainHeaders(t, second.ChainID, 3)
	requireTx(t, pool, func(tx pgx.Tx) error {
		if err := store.Append(context.Background(), tx, first.ChainID, []core.Header{firstHeaders[2]}, storeTestTime); err != nil {
			return err
		}
		return store.Append(context.Background(), tx, second.ChainID, []core.Header{secondHeaders[3]}, storeTestTime)
	})
	firstTip, _, _ := store.Tip(context.Background(), first.ChainID)
	secondTip, _, _ := store.Tip(context.Background(), second.ChainID)
	if firstTip.Hash != firstHeaders[2].Hash || secondTip.Hash != secondHeaders[3].Hash {
		t.Fatalf("cross-chain tips = %#v and %#v", firstTip, secondTip)
	}
}

func newStoreTest(t *testing.T) (*pgxpool.Pool, *Store, core.ChainID) {
	t.Helper()
	pool := testkit.NewDB(t)
	seed := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 111})
	store, err := NewStore(pool, prometheus.NewRegistry())
	if err != nil {
		t.Fatalf("NewStore(): %v", err)
	}
	return pool, store, seed.ChainID
}

func chainHeaders(t *testing.T, chainID core.ChainID, height int) []core.Header {
	t.Helper()
	chain := testkit.NewChain(t, chainID)
	headers := make([]core.Header, 1, height+1)
	headers[0], _ = chain.HeaderAt(0)
	headers = append(headers, chain.Mine(height)...)
	return headers
}

func requireTx(t *testing.T, pool *pgxpool.Pool, fn func(pgx.Tx) error) {
	t.Helper()
	if err := dbstore.InTx(context.Background(), pool, fn); err != nil {
		t.Fatalf("transaction: %v", err)
	}
}

func canonicalHeaders(t *testing.T, pool *pgxpool.Pool, chainID core.ChainID) []core.Header {
	t.Helper()
	rows, err := pool.Query(context.Background(), `SELECT number, hash, parent_hash, block_time
FROM blocks WHERE chain_id=$1 AND canonical ORDER BY number`, chainID)
	if err != nil {
		t.Fatalf("query canonical headers: %v", err)
	}
	defer rows.Close()
	var result []core.Header
	for rows.Next() {
		header, err := scanHeader(rows)
		if err != nil {
			t.Fatalf("scan canonical header: %v", err)
		}
		result = append(result, header)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("canonical rows: %v", err)
	}
	return result
}

func countBlocks(t *testing.T, pool *pgxpool.Pool, chainID core.ChainID) int {
	t.Helper()
	return countRows(t, pool, `SELECT count(*) FROM blocks WHERE chain_id=$1`, chainID)
}

func countRows(t *testing.T, pool *pgxpool.Pool, query string, args ...any) int {
	t.Helper()
	var count int
	if err := pool.QueryRow(context.Background(), query, args...).Scan(&count); err != nil {
		t.Fatalf("count rows: %v", err)
	}
	return count
}

func headerEqual(a, b core.Header) bool {
	return a.Number == b.Number && a.Hash == b.Hash && a.ParentHash == b.ParentHash && a.Time.Equal(b.Time)
}

func headersEqual(a, b []core.Header) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !headerEqual(a[i], b[i]) {
			return false
		}
	}
	return true
}
