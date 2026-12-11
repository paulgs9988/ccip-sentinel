package db_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

// The tests in this file run the migrations as a whole and then exercise what
// the schema itself promises: the check at commit that no message summary
// lacks a state, the notifications behind the event stream, and the
// constraints the specification refers to (docs/spec/ARCHITECTURE.md sections
// 6.1, 7.1, 22 and 28.6).

const (
	checkViolation     = "23514"
	integrityViolation = "23000"
)

var schemaTime = time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)

// filled returns n bytes of the same value.
func filled(n int, value byte) []byte {
	out := make([]byte, n)
	for i := range out {
		out[i] = value
	}
	return out
}

func sqlState(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code
	}
	return ""
}

func mustExec(t *testing.T, db interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}, sql string, args ...any) {
	t.Helper()
	if _, err := db.Exec(context.Background(), sql, args...); err != nil {
		t.Fatalf("%s: %v", firstLine(sql), err)
	}
}

func firstLine(sql string) string {
	line, _, _ := strings.Cut(strings.TrimSpace(sql), "\n")
	return line
}

// inTx runs fn in one transaction and returns the error of its commit.
func inTx(t *testing.T, pool *pgxpool.Pool, fn func(tx pgx.Tx)) error {
	t.Helper()
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	fn(tx)
	return tx.Commit(ctx)
}

const (
	insertPlaceholder = `INSERT INTO messages (message_id, created_at, updated_at) VALUES ($1, $2, $2)`
	// foldToSent gives a placeholder the summary of a message whose send was
	// seen on chain 1.
	foldToSent = `UPDATE messages SET state = 'sent', version = '2.0', source_selector = 1, dest_selector = 2,
send_chain_id = 1, send_block_number = 10, send_block_hash = $3, send_log_index = 0, send_tx_hash = $3, sent_at = $2,
ordering_time = $2, updated_at = $2 WHERE message_id = $1`
)

func summaryState(t *testing.T, pool *pgxpool.Pool, id []byte) (state *string, found bool) {
	t.Helper()
	err := pool.QueryRow(context.Background(), `SELECT state FROM messages WHERE message_id = $1`, id).Scan(&state)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, false
	}
	if err != nil {
		t.Fatalf("read summary: %v", err)
	}
	return state, true
}

func TestSummaryWithoutStateCannotCommit(t *testing.T) {
	pool := testkit.NewDB(t)
	testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 1})
	block := filled(32, 0xb1)

	t.Run("a placeholder left alone fails the commit", func(t *testing.T) {
		id := filled(32, 0x01)
		err := inTx(t, pool, func(tx pgx.Tx) { mustExec(t, tx, insertPlaceholder, id, schemaTime) })
		if got := sqlState(err); got != integrityViolation {
			t.Fatalf("commit error = %v (SQLSTATE %q), want %s", err, got, integrityViolation)
		}
		if _, found := summaryState(t, pool, id); found {
			t.Fatal("the placeholder was stored")
		}
	})

	t.Run("a placeholder that is given a state commits", func(t *testing.T) {
		id := filled(32, 0x02)
		err := inTx(t, pool, func(tx pgx.Tx) {
			mustExec(t, tx, insertPlaceholder, id, schemaTime)
			mustExec(t, tx, foldToSent, id, schemaTime, block)
		})
		if err != nil {
			t.Fatalf("commit: %v", err)
		}
		if state, found := summaryState(t, pool, id); !found || state == nil || *state != "sent" {
			t.Fatalf("summary = %v, found %v; want state sent", state, found)
		}
	})

	t.Run("a placeholder that is deleted again commits", func(t *testing.T) {
		id := filled(32, 0x03)
		err := inTx(t, pool, func(tx pgx.Tx) {
			mustExec(t, tx, insertPlaceholder, id, schemaTime)
			mustExec(t, tx, `DELETE FROM messages WHERE message_id = $1`, id)
		})
		if err != nil {
			t.Fatalf("commit: %v", err)
		}
		if _, found := summaryState(t, pool, id); found {
			t.Fatal("the deleted placeholder is stored")
		}
	})

	t.Run("taking the state away from a stored summary fails the commit", func(t *testing.T) {
		id := filled(32, 0x04)
		if err := inTx(t, pool, func(tx pgx.Tx) {
			mustExec(t, tx, insertPlaceholder, id, schemaTime)
			mustExec(t, tx, foldToSent, id, schemaTime, block)
		}); err != nil {
			t.Fatalf("store the summary: %v", err)
		}
		err := inTx(t, pool, func(tx pgx.Tx) {
			mustExec(t, tx, `UPDATE messages SET state = NULL WHERE message_id = $1`, id)
		})
		if got := sqlState(err); got != integrityViolation {
			t.Fatalf("commit error = %v (SQLSTATE %q), want %s", err, got, integrityViolation)
		}
		if state, found := summaryState(t, pool, id); !found || state == nil || *state != "sent" {
			t.Fatalf("summary = %v, found %v; want it unchanged in state sent", state, found)
		}
	})

	t.Run("one forgotten placeholder fails the whole transaction", func(t *testing.T) {
		folded, forgotten := filled(32, 0x05), filled(32, 0x06)
		err := inTx(t, pool, func(tx pgx.Tx) {
			mustExec(t, tx, insertPlaceholder, folded, schemaTime)
			mustExec(t, tx, insertPlaceholder, forgotten, schemaTime)
			mustExec(t, tx, foldToSent, folded, schemaTime, block)
		})
		if got := sqlState(err); got != integrityViolation {
			t.Fatalf("commit error = %v (SQLSTATE %q), want %s", err, got, integrityViolation)
		}
		for _, id := range [][]byte{folded, forgotten} {
			if _, found := summaryState(t, pool, id); found {
				t.Fatalf("summary %x was stored by a transaction that must not commit", id[:1])
			}
		}
	})
}

// hintListener reads the notifications of one test database.
type hintListener struct {
	t      *testing.T
	pool   *pgxpool.Pool
	conn   *pgxpool.Conn
	marker int
}

func listenForHints(t *testing.T, pool *pgxpool.Pool) *hintListener {
	t.Helper()
	ctx := context.Background()
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire the listening connection: %v", err)
	}
	t.Cleanup(func() {
		_, _ = conn.Exec(context.Background(), "UNLISTEN *")
		conn.Release()
	})
	if _, err := conn.Exec(ctx, "LISTEN "+core.NotifyChannel); err != nil {
		t.Fatalf("listen: %v", err)
	}
	return &hintListener{t: t, pool: pool, conn: conn}
}

// committed runs fn in one transaction, commits it, and returns the hints that
// transaction announced. Notifications arrive in commit order, so everything
// before the marker that is sent afterwards belongs to fn.
func (l *hintListener) committed(fn func(tx pgx.Tx)) []core.Hint {
	l.t.Helper()
	if err := inTx(l.t, l.pool, fn); err != nil {
		l.t.Fatalf("commit: %v", err)
	}
	l.marker++
	marker := fmt.Sprintf(`{"topic":"end-of-case","id":%d}`, l.marker)
	mustExec(l.t, l.pool, `SELECT pg_notify($1, $2)`, core.NotifyChannel, marker)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var hints []core.Hint
	for {
		notification, err := l.conn.Conn().WaitForNotification(ctx)
		if err != nil {
			l.t.Fatalf("wait for notification: %v", err)
		}
		if notification.Payload == marker {
			return hints
		}
		decoder := json.NewDecoder(strings.NewReader(notification.Payload))
		decoder.DisallowUnknownFields()
		var hint core.Hint
		if err := decoder.Decode(&hint); err != nil {
			l.t.Fatalf("payload %q is not a core.Hint: %v", notification.Payload, err)
		}
		hints = append(hints, hint)
	}
}

func (l *hintListener) expect(name string, want []core.Hint, fn func(tx pgx.Tx)) {
	l.t.Helper()
	got := l.committed(fn)
	if !reflect.DeepEqual(got, want) {
		l.t.Errorf("%s: hints = %+v, want %+v", name, got, want)
	}
}

const insertProviderStatus = `INSERT INTO provider_status (
chain_id, name, host, state, circuit, latency_p50_ms, latency_p95_ms, success_rate, requests_per_minute,
rate_limited, consecutive_failures, supports_finalized, window_seconds, reporter, updated_at
) VALUES ($1, $2, 'rpc.example', 'healthy', 'closed', 10, 20, 1, 30, 0, 0, TRUE, 60, 'test', $3)`

func TestChangesAreAnnounced(t *testing.T) {
	pool := testkit.NewDB(t)
	chain := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 7})
	id := chain.ChainID
	listener := listenForHints(t, pool)
	later := schemaTime.Add(time.Minute)

	chainHint := []core.Hint{{Topic: core.HintChain, ChainID: id}}
	listener.expect("chain state recorded", chainHint, func(tx pgx.Tx) {
		mustExec(t, tx, `INSERT INTO chain_state (chain_id, status, updated_at) VALUES ($1, 'syncing', $2)`, id, schemaTime)
	})
	listener.expect("head moved", chainHint, func(tx pgx.Tx) {
		mustExec(t, tx, `UPDATE chain_state SET head_number = 10, head_hash = $2, head_time = $3, head_observed_at = $3,
updated_at = $3 WHERE chain_id = $1`, id, filled(32, 0xa1), later)
	})
	listener.expect("status changed", chainHint, func(tx pgx.Tx) {
		mustExec(t, tx, `UPDATE chain_state SET status = 'live', updated_at = $2 WHERE chain_id = $1`, id, later)
	})
	listener.expect("verified height raised", chainHint, func(tx pgx.Tx) {
		mustExec(t, tx, `UPDATE chain_state SET verified_number = 5 WHERE chain_id = $1`, id)
	})
	listener.expect("the same position written again", nil, func(tx pgx.Tx) {
		mustExec(t, tx, `UPDATE chain_state SET head_observed_at = $2, updated_at = $2 WHERE chain_id = $1`,
			id, later.Add(time.Second))
	})

	providerHint := []core.Hint{{Topic: core.HintProvider, ChainID: id}}
	listener.expect("two provider rows in one transaction are one hint", providerHint, func(tx pgx.Tx) {
		mustExec(t, tx, insertProviderStatus, id, "primary", schemaTime)
		mustExec(t, tx, insertProviderStatus, id, "standby", schemaTime)
	})
	listener.expect("provider row rewritten", providerHint, func(tx pgx.Tx) {
		mustExec(t, tx, `UPDATE provider_status SET updated_at = $2 WHERE chain_id = $1 AND name = 'primary'`, id, later)
	})
	listener.expect("provider row deleted", providerHint, func(tx pgx.Tx) {
		mustExec(t, tx, `DELETE FROM provider_status WHERE chain_id = $1 AND name = 'standby'`, id)
	})

	syncHint := []core.Hint{{Topic: core.HintSync, ChainID: id}}
	listener.expect("cursor created", syncHint, func(tx pgx.Tx) {
		mustExec(t, tx, `INSERT INTO ingest_cursors (
chain_id, stream, kind, filter_hash, filter, from_block, from_block_time, next_block, status, created_at, updated_at
) VALUES ($1, 'live', 'live', $2, '{}', 100, $3, 100, 'active', $3, $3)`, id, filled(32, 0xf1), schemaTime)
	})
	listener.expect("cursor moved", syncHint, func(tx pgx.Tx) {
		mustExec(t, tx, `UPDATE ingest_cursors SET next_block = 101, updated_at = $2 WHERE chain_id = $1`, id, later)
	})
	listener.expect("cursor touched without moving", nil, func(tx pgx.Tx) {
		mustExec(t, tx, `UPDATE ingest_cursors SET updated_at = $2 WHERE chain_id = $1`, id, later.Add(time.Second))
	})

	var reorgID int64
	got := listener.committed(func(tx pgx.Tx) {
		err := tx.QueryRow(context.Background(), `INSERT INTO reorgs (
chain_id, detected_at, ancestor_number, ancestor_hash, old_tip_number, old_tip_hash, new_head_number, new_head_hash,
depth, blocks_orphaned, logs_orphaned
) VALUES ($1, $2, 8, $3, 10, $4, 11, $5, 2, 2, 0) RETURNING id`,
			id, schemaTime, filled(32, 0x08), filled(32, 0x0a), filled(32, 0x0b)).Scan(&reorgID)
		if err != nil {
			t.Fatalf("record a reorganisation: %v", err)
		}
	})
	if want := []core.Hint{{Topic: core.HintReorg, ID: reorgID, ChainID: id}}; !reflect.DeepEqual(got, want) {
		t.Errorf("reorganisation recorded: hints = %+v, want %+v", got, want)
	}

	var incidentID int64
	got = listener.committed(func(tx pgx.Tx) {
		err := tx.QueryRow(context.Background(), `INSERT INTO incidents (
kind, dedup_key, severity, status, title, summary, provenance, data_source, opened_at, updated_at
) VALUES ('chain_halted', 'chain:7', 'warning', 'open', 'title', 'summary', 'observed', 'simulated', $1, $1)
RETURNING id`, schemaTime).Scan(&incidentID)
		if err != nil {
			t.Fatalf("open an incident: %v", err)
		}
	})
	incidentHint := []core.Hint{{Topic: core.HintIncident, ID: incidentID}}
	if !reflect.DeepEqual(got, incidentHint) {
		t.Errorf("incident opened: hints = %+v, want %+v", got, incidentHint)
	}
	listener.expect("incident escalated", incidentHint, func(tx pgx.Tx) {
		mustExec(t, tx, `UPDATE incidents SET severity = 'critical', updated_at = $2 WHERE id = $1`, incidentID, later)
	})
	listener.expect("incident refreshed without a change", nil, func(tx pgx.Tx) {
		mustExec(t, tx, `UPDATE incidents SET updated_at = $2 WHERE id = $1`, incidentID, later.Add(time.Second))
	})
	listener.expect("incident resolved", incidentHint, func(tx pgx.Tx) {
		mustExec(t, tx, `UPDATE incidents SET status = 'resolved', resolution = 'cleared', resolved_at = $2,
updated_at = $2 WHERE id = $1`, incidentID, later.Add(time.Minute))
	})

	const remote = "16015286601757825753"
	ramp := filled(20, 0x52)
	laneHint := []core.Hint{{Topic: core.HintLane, ChainID: id, Role: "onramp", Remote: remote}}
	listener.expect("lane contract recorded", laneHint, func(tx pgx.Tx) {
		mustExec(t, tx, `INSERT INTO contracts (
chain_id, address, role, family, supported, type_and_version, origin, first_seen_at, last_seen_at
) VALUES ($1, $2, 'onramp', '2.0', TRUE, 'OnRamp 2.0.0', 'discovered', $3, $3)`, id, ramp, schemaTime)
		mustExec(t, tx, `INSERT INTO lane_contracts (
chain_id, role, remote_selector, address, active, watched, confirmed, named_block_number, named_block_hash,
first_seen_at, last_seen_at
) VALUES ($1, 'onramp', $2::numeric, $3, TRUE, TRUE, FALSE, 118, $4, $5, $5)`,
			id, remote, ramp, filled(32, 0x76), schemaTime)
	})
	listener.expect("lane contract confirmed", laneHint, func(tx pgx.Tx) {
		mustExec(t, tx, `UPDATE lane_contracts SET confirmed = TRUE, named_block_number = NULL, named_block_hash = NULL
WHERE chain_id = $1`, id)
	})
	listener.expect("lane status read and different", laneHint, func(tx pgx.Tx) {
		mustExec(t, tx, `UPDATE lane_contracts SET enabled = TRUE, cursed = FALSE, globally_cursed = FALSE,
status_block_number = 120, status_checked_at = $2, last_seen_at = $2 WHERE chain_id = $1`, id, later)
	})
	listener.expect("lane status read and the same", nil, func(tx pgx.Tx) {
		mustExec(t, tx, `UPDATE lane_contracts SET status_block_number = 121, status_checked_at = $2, last_seen_at = $2
WHERE chain_id = $1`, id, later.Add(time.Minute))
	})
	listener.expect("lane cursed", laneHint, func(tx pgx.Tx) {
		mustExec(t, tx, `UPDATE lane_contracts SET cursed = TRUE WHERE chain_id = $1`, id)
	})
	listener.expect("fee quoter gate read", laneHint, func(tx pgx.Tx) {
		mustExec(t, tx, `UPDATE lane_contracts SET fee_quoter_enabled = FALSE WHERE chain_id = $1`, id)
	})
	listener.expect("router curse read", laneHint, func(tx pgx.Tx) {
		mustExec(t, tx, `UPDATE lane_contracts SET router_cursed = TRUE WHERE chain_id = $1`, id)
	})
	listener.expect("lane contract removed", laneHint, func(tx pgx.Tx) {
		mustExec(t, tx, `DELETE FROM lane_contracts WHERE chain_id = $1`, id)
	})

	listener.expect("a transaction that changes nothing", nil, func(tx pgx.Tx) {
		mustExec(t, tx, `SELECT 1`)
	})
}

func TestRolledBackChangesAreNotAnnounced(t *testing.T) {
	pool := testkit.NewDB(t)
	chain := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 9})
	listener := listenForHints(t, pool)

	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	mustExec(t, tx, `INSERT INTO chain_state (chain_id, status, updated_at) VALUES ($1, 'syncing', $2)`,
		chain.ChainID, schemaTime)
	if err := tx.Rollback(ctx); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	listener.expect("after a rollback", nil, func(pgx.Tx) {})
}

func TestSchemaConstraints(t *testing.T) {
	pool := testkit.NewDB(t)
	chain := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 3})
	id := chain.ChainID
	ctx := context.Background()

	// expect runs one statement in its own transaction, so that a refused
	// statement leaves nothing behind for the next case.
	expect := func(t *testing.T, wantState, sql string, args ...any) {
		t.Helper()
		_, err := pool.Exec(ctx, sql, args...)
		if got := sqlState(err); got != wantState {
			t.Errorf("%s: error = %v (SQLSTATE %q), want SQLSTATE %q", firstLine(sql), err, got, wantState)
		}
	}

	t.Run("a finality policy carries only the parameter of its mode", func(t *testing.T) {
		const insertChain = `INSERT INTO chains (
chain_id, selector, name, display_name, network_type, data_source, finality_mode, finality_depth, finality_tag_offset,
updated_at) VALUES ($1::bigint, $1::bigint, 'chain-' || $1::bigint::text, 'chain', 'local', 'simulated', $2, $3, $4, $5)`
		expect(t, "", insertChain, 101, "depth", 12, 0, schemaTime)
		expect(t, "", insertChain, 102, "tag", 0, 0, schemaTime)
		expect(t, "", insertChain, 103, "tag", 0, 2, schemaTime)
		expect(t, checkViolation, insertChain, 104, "depth", 0, 0, schemaTime)
		expect(t, checkViolation, insertChain, 105, "tag", 12, 0, schemaTime)
		expect(t, checkViolation, insertChain, 106, "depth", 12, 2, schemaTime)
	})

	t.Run("a live stream records the time of its first block", func(t *testing.T) {
		const insertCursor = `INSERT INTO ingest_cursors (
chain_id, stream, kind, filter_hash, filter, from_block, from_block_time, to_block, next_block, status, created_at,
updated_at) VALUES ($1, $2, $3, $4, '{}', 100, $5, $6, 100, 'active', $7, $7)`
		hash := filled(32, 0xf1)
		expect(t, checkViolation, insertCursor, id, "live", "live", hash, nil, nil, schemaTime)
		expect(t, "", insertCursor, id, "live", "live", hash, schemaTime, nil, schemaTime)
		expect(t, "", insertCursor, id, "backfill/1", "backfill", hash, nil, 200, schemaTime)
		expect(t, "", `UPDATE ingest_cursors SET created_head_time = $2 WHERE chain_id = $1 AND stream = 'backfill/1'`,
			id, schemaTime)
	})

	t.Run("a resolved incident says why it was closed", func(t *testing.T) {
		const insertIncident = `INSERT INTO incidents (
kind, dedup_key, severity, status, title, summary, provenance, data_source, opened_at, updated_at, resolved_at,
resolution) VALUES ('messages_delayed', $1, 'warning', $2, 'title', 'summary', 'inferred', 'simulated', $3, $3, $4, $5)`
		expect(t, "", insertIncident, "open", "open", schemaTime, nil, nil)
		expect(t, "", insertIncident, "cleared", "resolved", schemaTime, schemaTime, "cleared")
		expect(t, "", insertIncident, "expired", "resolved", schemaTime, schemaTime, "expired")
		expect(t, checkViolation, insertIncident, "no reason", "resolved", schemaTime, schemaTime, nil)
		expect(t, checkViolation, insertIncident, "open with a reason", "open", schemaTime, nil, "cleared")
		expect(t, checkViolation, insertIncident, "another reason", "resolved", schemaTime, schemaTime, "fixed")
	})

	t.Run("a contract carries only the references of its role", func(t *testing.T) {
		const insertContract = `INSERT INTO contracts (
chain_id, address, role, family, supported, origin, fee_quoter, arm_proxy, first_seen_at, last_seen_at
) VALUES ($1, $2, $3, $4, TRUE, 'discovered', $5, $6, $7, $7)`
		other := filled(20, 0xc0)
		expect(t, "", insertContract, id, filled(20, 0xc1), "router", nil, nil, other, schemaTime)
		expect(t, "", insertContract, id, filled(20, 0xc2), "onramp", "2.0", other, nil, schemaTime)
		expect(t, "", insertContract, id, filled(20, 0xc3), "offramp", "1.6", nil, nil, schemaTime)
		expect(t, checkViolation, insertContract, id, filled(20, 0xc4), "router", nil, other, nil, schemaTime)
		expect(t, checkViolation, insertContract, id, filled(20, 0xc5), "onramp", "2.0", nil, other, schemaTime)
		expect(t, checkViolation, insertContract, id, filled(20, 0xc6), "offramp", "1.6", other, nil, schemaTime)

		// A contract that is not read says why, with one of the known reasons.
		const insertUnsupported = `INSERT INTO contracts (
chain_id, address, role, supported, unsupported_reason, origin, first_seen_at, last_seen_at
) VALUES ($1, $2, 'offramp', $3, $4, 'discovered', $5, $5)`
		for i, reason := range []string{"older_version", "unknown_version", "unreadable", "selector_mismatch"} {
			expect(t, "", insertUnsupported, id, filled(20, byte(0xd0+i)), false, reason, schemaTime)
		}
		expect(t, checkViolation, insertUnsupported, id, filled(20, 0xd8), false, "other", schemaTime)
		expect(t, checkViolation, insertUnsupported, id, filled(20, 0xd9), false, nil, schemaTime)
		expect(t, checkViolation, insertUnsupported, id, filled(20, 0xda), true, "older_version", schemaTime)

		// Only a Router records a read of its ramp list, and a read is recorded whole.
		const readRamps = `UPDATE contracts SET ramps_read_block_number = $3, ramps_read_block_time = $4,
ramps_read_at = $5 WHERE chain_id = $1 AND address = $2`
		expect(t, "", readRamps, id, filled(20, 0xc1), 90, schemaTime, schemaTime)
		expect(t, "", readRamps, id, filled(20, 0xc1), nil, nil, nil)
		expect(t, checkViolation, readRamps, id, filled(20, 0xc1), 90, nil, schemaTime)
		expect(t, checkViolation, readRamps, id, filled(20, 0xc1), 90, schemaTime, nil)
		expect(t, checkViolation, readRamps, id, filled(20, 0xc1), nil, schemaTime, schemaTime)
		expect(t, checkViolation, readRamps, id, filled(20, 0xc1), -1, schemaTime, schemaTime)
		expect(t, checkViolation, readRamps, id, filled(20, 0xc3), 90, schemaTime, schemaTime)

		const insertPair = `INSERT INTO lane_contracts (
chain_id, role, remote_selector, address, active, watched, confirmed, named_block_number, named_block_hash,
fee_quoter_enabled, first_seen_at, last_seen_at) VALUES ($1, $2, $3, $4, TRUE, TRUE, $5, $6, $7, $8, $9, $9)`
		anchor := filled(32, 0xc7)
		// A pair is confirmed, or it names the block of the read that is still to be checked.
		expect(t, "", insertPair, id, "onramp", 11, filled(20, 0xc2), true, nil, nil, true, schemaTime)
		expect(t, "", insertPair, id, "onramp", 12, filled(20, 0xc2), false, 40, anchor, nil, schemaTime)
		expect(t, checkViolation, insertPair, id, "onramp", 13, filled(20, 0xc2), false, nil, nil, nil, schemaTime)
		expect(t, checkViolation, insertPair, id, "onramp", 14, filled(20, 0xc2), true, 40, anchor, nil, schemaTime)
		expect(t, checkViolation, insertPair, id, "onramp", 15, filled(20, 0xc2), false, 40, nil, nil, schemaTime)
		// Only an OnRamp has a FeeQuoter gate.
		expect(t, "", insertPair, id, "offramp", 11, filled(20, 0xc3), true, nil, nil, nil, schemaTime)
		expect(t, checkViolation, insertPair, id, "offramp", 12, filled(20, 0xc3), true, nil, nil, true, schemaTime)
	})

	const insertSend = `INSERT INTO message_sends (
chain_id, block_hash, log_index, block_number, block_time, tx_hash, onramp, version, message_id, source_selector,
dest_selector, body_decoded, sequence_number, sender, receiver, fee_token, fee_amount, finality_mode, payload_length,
canonical, orphaned_at, final, ready, ready_by, ready_block_number, ready_head_time, ready_observed_at,
ready_witnessed, observed_at, observed_source
) VALUES ($1, $2, 0, 50, $3, $4, $5, '2.0', $6, 3, 4, $7, $8, $9, $10, $11, 1000, 'finalized', $12,
$13, $14, $15, $16, $17, $18, $19, $20, $21, $3, 'live')`
	// A ready send carries the two times at which it was recorded ready; the
	// cases below take them away one at a time through the returned slice.
	const readyHeadTime, readyObservedAt, readyWitnessed = 18, 19, 20
	send := func(block byte, decoded bool, canonical, final, ready bool, readyBy any, readyBlock any) []any {
		var sequence, receiver, payload, orphanedAt, headTime, observedAt any
		if decoded {
			sequence, receiver, payload = 7, filled(20, 0xee), 0
		}
		if !canonical {
			orphanedAt = schemaTime
		}
		if ready {
			headTime, observedAt = schemaTime, schemaTime.Add(2*time.Second)
		}
		return []any{
			id, filled(32, block), schemaTime, filled(32, 0x77), filled(20, 0x0a), filled(32, block), decoded, sequence,
			filled(20, 0x5e), receiver, filled(20, 0xfe), payload, canonical, orphanedAt, final, ready, readyBy, readyBlock,
			headTime, observedAt, false,
		}
	}

	t.Run("send rows", func(t *testing.T) {
		expect(t, "", insertSend, send(0x01, true, true, false, false, nil, nil)...)
		expect(t, "", insertSend, send(0x02, true, true, true, true, "finalized", 60)...)
		expect(t, "", insertSend, send(0x03, true, true, false, true, "depth", 55)...)
		expect(t, "", insertSend, send(0x04, false, true, false, false, nil, nil)...)
		expect(t, "", insertSend, send(0x05, true, false, false, false, nil, nil)...)
		// A final send is ready.
		expect(t, checkViolation, insertSend, send(0x11, true, true, true, false, nil, nil)...)
		// A ready send says which condition was met and by which block.
		expect(t, checkViolation, insertSend, send(0x12, true, true, false, true, nil, 55)...)
		expect(t, checkViolation, insertSend, send(0x13, true, true, false, true, "safe", nil)...)
		// A send that is not ready names neither.
		expect(t, checkViolation, insertSend, send(0x14, true, true, false, false, "safe", nil)...)
		// A row that is not canonical carries no facts.
		expect(t, checkViolation, insertSend, send(0x15, true, false, true, true, "finalized", 60)...)
		// A ready send says when it was recorded ready, on both clocks.
		args := send(0x16, true, true, false, true, "depth", 55)
		args[readyHeadTime] = nil
		expect(t, checkViolation, insertSend, args...)
		args = send(0x17, true, true, false, true, "depth", 55)
		args[readyObservedAt] = nil
		expect(t, checkViolation, insertSend, args...)
		// A send that is not ready carries neither time, and was not seen to become ready.
		args = send(0x18, true, true, false, false, nil, nil)
		args[readyHeadTime] = schemaTime
		expect(t, checkViolation, insertSend, args...)
		args = send(0x19, true, true, false, false, nil, nil)
		args[readyWitnessed] = true
		expect(t, checkViolation, insertSend, args...)
		args = send(0x1a, true, true, false, true, "depth", 55)
		args[readyWitnessed] = true
		expect(t, "", insertSend, args...)
		// The same log is one row.
		expect(t, "23505", insertSend, send(0x01, true, true, false, false, nil, nil)...)
	})

	t.Run("a send whose body was not decoded has none of the body's fields", func(t *testing.T) {
		args := send(0x21, false, true, false, false, nil, nil)
		args[7] = 7 // a sequence number
		expect(t, checkViolation, insertSend, args...)
		args = send(0x22, true, true, false, false, nil, nil)
		args[9] = nil // no receiver
		expect(t, checkViolation, insertSend, args...)
	})

	t.Run("a summary has the evidence its state rests on", func(t *testing.T) {
		const bare = `INSERT INTO messages (
message_id, state, version, source_selector, dest_selector, ordering_time, created_at, updated_at
) VALUES ($1, $2, $3, 3, 4, $4, $4, $4)`
		expect(t, "", bare, filled(32, 0x31), "orphaned", "1.6", schemaTime)
		// A stated summary names its version.
		expect(t, checkViolation, bare, filled(32, 0x32), "orphaned", nil, schemaTime)
		// No state rests on nothing.
		for i, state := range []string{"sent", "source_finalized", "committed", "failed", "executed", "verified"} {
			expect(t, checkViolation, bare, filled(32, 0x33+byte(i)), state, "1.6", schemaTime)
		}

		const withSend = `INSERT INTO messages (
message_id, state, version, source_selector, dest_selector, ordering_time, created_at, updated_at,
send_chain_id, send_block_number, send_block_hash, send_log_index, send_tx_hash, sent_at, source_ready,
source_ready_head_time, source_ready_observed_at
) VALUES ($1, $2, '2.0', 3, 4, $3, $3, $3, $4, 50, $5, 0, $5, $3, $6,
CASE WHEN $6 THEN $3::timestamptz END, CASE WHEN $6 THEN $3::timestamptz END)`
		hash := filled(32, 0x50)
		expect(t, "", withSend, filled(32, 0x41), "sent", schemaTime, id, hash, false)
		expect(t, "", withSend, filled(32, 0x42), "source_finalized", schemaTime, id, hash, true)
		// A ready send makes the message source_finalized, and nothing else does.
		expect(t, checkViolation, withSend, filled(32, 0x43), "sent", schemaTime, id, hash, true)
		expect(t, checkViolation, withSend, filled(32, 0x44), "source_finalized", schemaTime, id, hash, false)
		// A send is not a commit.
		expect(t, checkViolation, withSend, filled(32, 0x45), "committed", schemaTime, id, hash, true)

		// A ready summary says when the send was recorded ready, on both clocks; one that is not says nothing.
		const readyTimes = `UPDATE messages SET source_ready_head_time = $2, source_ready_observed_at = $3,
source_ready_witnessed = $4 WHERE message_id = $1`
		expect(t, checkViolation, readyTimes, filled(32, 0x42), nil, schemaTime, false)
		expect(t, checkViolation, readyTimes, filled(32, 0x42), schemaTime, nil, false)
		expect(t, "", readyTimes, filled(32, 0x42), schemaTime, schemaTime, true)
		expect(t, checkViolation, readyTimes, filled(32, 0x41), schemaTime, schemaTime, false)
		expect(t, checkViolation, readyTimes, filled(32, 0x41), nil, nil, true)

		const withExecution = `INSERT INTO messages (
message_id, state, version, source_selector, dest_selector, ordering_time, created_at, updated_at,
exec_chain_id, exec_block_number, exec_block_hash, exec_log_index, exec_tx_hash, exec_time, exec_success, attempts,
failed_attempts) VALUES ($1, $2, '2.0', 3, 4, $3, $3, $3, $4, 70, $5, 1, $5, $3, $6, $7, $8)`
		expect(t, "", withExecution, filled(32, 0x61), "executed", schemaTime, id, hash, true, 2, 1)
		expect(t, "", withExecution, filled(32, 0x62), "failed", schemaTime, id, hash, false, 1, 1)
		expect(t, checkViolation, withExecution, filled(32, 0x63), "executed", schemaTime, id, hash, false, 1, 1)
		expect(t, checkViolation, withExecution, filled(32, 0x64), "failed", schemaTime, id, hash, true, 1, 0)
		// More failures than attempts.
		expect(t, checkViolation, withExecution, filled(32, 0x65), "executed", schemaTime, id, hash, true, 1, 2)
		// An execution without a send is not a sent message.
		expect(t, checkViolation, withExecution, filled(32, 0x66), "sent", schemaTime, id, hash, true, 1, 0)
	})

	t.Run("a commit root covers a range that is not empty", func(t *testing.T) {
		const insertRoot = `INSERT INTO commit_roots (
chain_id, block_hash, log_index, root_index, block_number, block_time, tx_hash, offramp, dest_selector,
source_selector, onramp, min_seq_nr, max_seq_nr, merkle_root, blessed, observed_at, observed_source
) VALUES ($1, $2, 0, $3, 80, $4, $5, $6, 3, 4, $7, $8, $9, $10, FALSE, $4, 'backfill')`
		args := func(root int, lowest, highest int64) []any {
			return []any{
				id, filled(32, 0x80), root, schemaTime, filled(32, 0x81), filled(20, 0x0f), filled(32, 0x0a), lowest, highest,
				filled(32, 0x99),
			}
		}
		expect(t, "", insertRoot, args(0, 5, 5)...)
		expect(t, "", insertRoot, args(1, 6, 9)...)
		expect(t, checkViolation, insertRoot, args(2, 9, 6)...)
	})

	t.Run("a quarantined log goes with its raw log", func(t *testing.T) {
		block := filled(32, 0x90)
		mustExec(t, pool, `INSERT INTO raw_logs (
chain_id, block_hash, log_index, block_number, block_time, tx_hash, tx_index, address, topic0, topics, data, source,
ingested_at) VALUES ($1, $2, 4, 90, $3, $4, 0, $5, $6, ARRAY[$6::bytea], '\x', 'live', $3)`,
			id, block, schemaTime, filled(32, 0x91), filled(20, 0x0f), filled(32, 0x92))
		const quarantine = `INSERT INTO decode_failures (
chain_id, block_hash, log_index, block_number, address, topic0, reason, detail, decoder_version, first_failed_at,
last_failed_at) VALUES ($1, $2, $3, 90, $4, $5, $6, 'detail', 1, $7, $7)`
		expect(t, "", quarantine, id, block, 4, filled(20, 0x0f), filled(32, 0x92), "layout", schemaTime)
		// A reason the decoder does not have.
		expect(t, checkViolation, quarantine, id, block, 4, filled(20, 0x0f), filled(32, 0x92), "unknown", schemaTime)
		// A commit root wider than the service follows is a reason of its own.
		expect(t, "", `UPDATE decode_failures SET reason = 'root_span', retry_requested = TRUE
WHERE chain_id = $1 AND block_hash = $2 AND log_index = 4`, id, block)
		// A log that is not stored cannot be quarantined.
		expect(t, "23503", quarantine, id, block, 5, filled(20, 0x0f), filled(32, 0x92), "layout", schemaTime)

		mustExec(t, pool, `DELETE FROM raw_logs WHERE chain_id = $1 AND block_hash = $2`, id, block)
		var left int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM decode_failures WHERE chain_id = $1`, id).Scan(&left); err != nil {
			t.Fatalf("count quarantined logs: %v", err)
		}
		if left != 0 {
			t.Errorf("%d quarantined logs left after their raw log was deleted", left)
		}
	})
}
