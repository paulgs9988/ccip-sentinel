package coord

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/store"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

type outboxPayload struct {
	Value string `json:"value"`
}

func newTestOutbox(t *testing.T) (*Outbox, *pgxpool.Pool, *testkit.Clock) {
	t.Helper()
	pool := testkit.NewDB(t)
	clock := testkit.NewClock(leaseTestStart)
	return NewOutbox(pool, clock, nil), pool, clock
}

func enqueueTestMessage(t *testing.T, outbox *Outbox, pool *pgxpool.Pool, topic, key string) {
	t.Helper()
	if err := store.InTx(context.Background(), pool, func(tx pgx.Tx) error {
		return outbox.Enqueue(context.Background(), tx, topic, key, outboxPayload{Value: key})
	}); err != nil {
		t.Fatalf("Enqueue %s/%s: %v", topic, key, err)
	}
}

func TestOutboxEnqueueFollowsCommitAndRollback(t *testing.T) {
	outbox, pool, _ := newTestOutbox(t)
	ctx := context.Background()
	if err := store.InTx(ctx, pool, func(tx pgx.Tx) error {
		return outbox.Enqueue(ctx, tx, "alerts", "committed", outboxPayload{Value: "yes"})
	}); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := outbox.Enqueue(ctx, tx, "alerts", "rolled-back", outboxPayload{Value: "no"}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	var keys []string
	rows, err := pool.Query(ctx, `SELECT dedup_key FROM outbox ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			t.Fatal(err)
		}
		keys = append(keys, key)
	}
	if len(keys) != 1 || keys[0] != "committed" {
		t.Fatalf("stored keys = %v", keys)
	}
}

func TestOutboxDuplicateTopicAndKeyIsNoop(t *testing.T) {
	outbox, pool, _ := newTestOutbox(t)
	ctx := context.Background()
	if err := store.InTx(ctx, pool, func(tx pgx.Tx) error {
		if err := outbox.Enqueue(ctx, tx, "alerts", "same", outboxPayload{Value: "first"}); err != nil {
			return err
		}
		return outbox.Enqueue(ctx, tx, "alerts", "same", outboxPayload{Value: "second"})
	}); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM outbox`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	var payload []byte
	if err := pool.QueryRow(ctx, `SELECT payload FROM outbox`).Scan(&payload); err != nil {
		t.Fatal(err)
	}
	if count != 1 || string(payload) != `{"value": "first"}` && string(payload) != `{"value":"first"}` {
		t.Fatalf("count=%d payload=%s", count, payload)
	}
}

func TestOutboxClaimOrdersLimitsAndIsolatesTopics(t *testing.T) {
	outbox, pool, clock := newTestOutbox(t)
	for _, key := range []string{"late", "first", "second"} {
		enqueueTestMessage(t, outbox, pool, "alerts", key)
	}
	enqueueTestMessage(t, outbox, pool, "other", "foreign")
	if _, err := pool.Exec(context.Background(), `
UPDATE outbox SET available_at = $1::timestamptz + interval '1 minute' WHERE dedup_key = 'late'`, clock.Now()); err != nil {
		t.Fatal(err)
	}
	messages, err := outbox.Claim(context.Background(), "worker", "alerts", 2, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if len(messages) != 2 || messages[0].Key != "first" || messages[1].Key != "second" {
		t.Fatalf("claimed = %+v", messages)
	}
	for _, message := range messages {
		var payload outboxPayload
		if err := json.Unmarshal(message.Payload, &payload); err != nil || payload.Value != message.Key {
			t.Fatalf("payload for %s = %+v, err=%v", message.Key, payload, err)
		}
	}
	foreign, err := outbox.Claim(context.Background(), "worker", "other", 10, time.Minute)
	if err != nil || len(foreign) != 1 || foreign[0].Key != "foreign" {
		t.Fatalf("foreign claim = %+v, %v", foreign, err)
	}
}

func TestTwoConsumersNeverShareALiveClaim(t *testing.T) {
	outbox, pool, _ := newTestOutbox(t)
	enqueueTestMessage(t, outbox, pool, "alerts", "one")
	first, err := outbox.Claim(context.Background(), "one", "alerts", 1, time.Minute)
	if err != nil || len(first) != 1 {
		t.Fatalf("first claim = %+v, %v", first, err)
	}
	second, err := outbox.Claim(context.Background(), "two", "alerts", 1, time.Minute)
	if err != nil || len(second) != 0 {
		t.Fatalf("second claim = %+v, %v", second, err)
	}
}

func TestExpiredClaimIsReclaimedWithIncrementedAttemptsAndLateAckSkipped(t *testing.T) {
	outbox, pool, clock := newTestOutbox(t)
	enqueueTestMessage(t, outbox, pool, "alerts", "one")
	first, err := outbox.Claim(context.Background(), "old", "alerts", 1, time.Minute)
	if err != nil || len(first) != 1 || first[0].Attempts != 1 {
		t.Fatalf("first claim = %+v, %v", first, err)
	}
	clock.Advance(time.Minute)
	second, err := outbox.Claim(context.Background(), "new", "alerts", 1, time.Minute)
	if err != nil || len(second) != 1 || second[0].ID != first[0].ID || second[0].Attempts != 2 {
		t.Fatalf("second claim = %+v, %v", second, err)
	}
	count, err := outbox.Ack(context.Background(), "old", first[0].ID)
	if err != nil || count != 0 {
		t.Fatalf("late Ack = %d, %v", count, err)
	}
	var delivered *time.Time
	if err := pool.QueryRow(context.Background(), `SELECT delivered_at FROM outbox WHERE id = $1`, first[0].ID).Scan(&delivered); err != nil {
		t.Fatal(err)
	}
	if delivered != nil {
		t.Fatalf("late Ack set delivered_at = %v", delivered)
	}
}

func TestCurrentClaimantCanAckRetryAndBury(t *testing.T) {
	outbox, pool, clock := newTestOutbox(t)
	for _, key := range []string{"ack", "retry", "bury"} {
		enqueueTestMessage(t, outbox, pool, "alerts", key)
	}
	messages, err := outbox.Claim(context.Background(), "worker", "alerts", 3, time.Minute)
	if err != nil || len(messages) != 3 {
		t.Fatalf("Claim = %+v, %v", messages, err)
	}
	byKey := map[string]core.OutboxMessage{}
	for _, message := range messages {
		byKey[message.Key] = message
	}
	if count, err := outbox.Ack(context.Background(), "worker", byKey["ack"].ID); err != nil || count != 1 {
		t.Fatalf("Ack = %d, %v", count, err)
	}
	retryAt := clock.Now().Add(2 * time.Minute)
	if err := outbox.Retry(context.Background(), "worker", byKey["retry"].ID, retryAt, "temporary"); err != nil {
		t.Fatalf("Retry: %v", err)
	}
	if err := outbox.Bury(context.Background(), "worker", byKey["bury"].ID, "permanent"); err != nil {
		t.Fatalf("Bury: %v", err)
	}
	if err := outbox.Retry(context.Background(), "other", byKey["retry"].ID, retryAt, "late"); !errors.Is(err, core.ErrClaimLost) {
		t.Fatalf("foreign Retry = %v", err)
	}
	if err := outbox.Bury(context.Background(), "other", byKey["bury"].ID, "late"); !errors.Is(err, core.ErrClaimLost) {
		t.Fatalf("foreign Bury = %v", err)
	}

	now, err := outbox.Claim(context.Background(), "next", "alerts", 10, time.Minute)
	if err != nil || len(now) != 0 {
		t.Fatalf("immediate claim = %+v, %v", now, err)
	}
	clock.Advance(2 * time.Minute)
	due, err := outbox.Claim(context.Background(), "next", "alerts", 10, time.Minute)
	if err != nil || len(due) != 1 || due[0].Key != "retry" || due[0].Attempts != 2 {
		t.Fatalf("due claim = %+v, %v", due, err)
	}
	var available time.Time
	var retryReason string
	if err := pool.QueryRow(context.Background(), `
SELECT available_at, last_error FROM outbox WHERE id = $1`, byKey["retry"].ID).Scan(&available, &retryReason); err != nil {
		t.Fatal(err)
	}
	if !available.Equal(retryAt) || retryReason != "temporary" {
		t.Fatalf("retry state = (%v, %q)", available, retryReason)
	}
	var buriedAt *time.Time
	var buryReason string
	if err := pool.QueryRow(context.Background(), `
SELECT buried_at, last_error FROM outbox WHERE id = $1`, byKey["bury"].ID).Scan(&buriedAt, &buryReason); err != nil {
		t.Fatal(err)
	}
	if buriedAt == nil || buryReason != "permanent" {
		t.Fatalf("bury state = (%v, %q)", buriedAt, buryReason)
	}
}

func TestPruneOutboxHonorsTransactionCutoffLimitAndKeepsUndeliveredAndBuriedRows(t *testing.T) {
	outbox, pool, clock := newTestOutbox(t)
	for _, key := range []string{"old-1", "old-2", "old-3", "cutoff", "new", "buried", "pending"} {
		enqueueTestMessage(t, outbox, pool, "alerts", key)
	}
	bound := clock.Now().Add(-time.Hour)
	if _, err := pool.Exec(context.Background(), `
UPDATE outbox
SET delivered_at = CASE
    WHEN dedup_key LIKE 'old-%' THEN $1::timestamptz - interval '1 minute'
	WHEN dedup_key = 'cutoff' THEN $1
    WHEN dedup_key = 'new' THEN $1::timestamptz + interval '1 minute'
END
WHERE dedup_key LIKE 'old-%' OR dedup_key IN ('cutoff', 'new')`, bound); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(context.Background(), `
UPDATE outbox SET buried_at = $1 WHERE dedup_key = 'buried'`, clock.Now()); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	rollbackTx := tx
	t.Cleanup(func() { _ = rollbackTx.Rollback(context.Background()) })
	deleted, err := PruneOutbox(context.Background(), tx, bound.Add(time.Hour), bound, 2)
	if err != nil || deleted != 2 {
		t.Fatalf("PruneOutbox = %d, %v", deleted, err)
	}
	if err := tx.Rollback(context.Background()); err != nil {
		t.Fatal(err)
	}
	var oldBeforeCommit int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM outbox WHERE dedup_key LIKE 'old-%'`).Scan(&oldBeforeCommit); err != nil {
		t.Fatal(err)
	}
	if oldBeforeCommit != 3 {
		t.Fatalf("rolled-back prune left %d old rows, want 3", oldBeforeCommit)
	}
	tx, err = pool.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	commitTx := tx
	t.Cleanup(func() { _ = commitTx.Rollback(context.Background()) })
	deleted, err = PruneOutbox(context.Background(), tx, bound.Add(time.Hour), bound, 100)
	if err != nil || deleted != 3 {
		t.Fatalf("committed PruneOutbox = %d, %v", deleted, err)
	}
	if err := tx.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	var remaining []string
	if err := pool.QueryRow(context.Background(), `SELECT array_agg(dedup_key ORDER BY id) FROM outbox`).Scan(&remaining); err != nil {
		t.Fatal(err)
	}
	want := []string{"cutoff", "new", "buried", "pending"}
	if fmt.Sprint(remaining) != fmt.Sprint(want) {
		t.Fatalf("remaining keys = %v, want %v", remaining, want)
	}
}

func TestOutboxMetricsCountPendingRowsWithOneGroupedScrape(t *testing.T) {
	pool := testkit.NewDB(t)
	clock := testkit.NewClock(leaseTestStart)
	reg := prometheus.NewRegistry()
	outbox := NewOutbox(pool, clock, reg)
	enqueueTestMessage(t, outbox, pool, "alerts", "one")
	enqueueTestMessage(t, outbox, pool, "alerts", "two")
	clock.Advance(time.Minute)
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, family := range families {
		if family.GetName() == "sentinel_outbox_pending" {
			found = true
			if len(family.Metric) != 1 || family.Metric[0].GetGauge().GetValue() != 2 {
				t.Fatalf("pending metric = %+v", family.Metric)
			}
		}
	}
	if !found {
		t.Fatal("sentinel_outbox_pending was not collected")
	}
}

func TestOutboxConcurrentClaimersClaimEveryMessageExactlyOnce(t *testing.T) {
	basePool, databaseURL := testkit.NewDBURL(t)
	config, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	config.MaxConns = 12
	pool, err := pgxpool.NewWithConfig(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if err := pool.Ping(context.Background()); err != nil {
		t.Fatal(err)
	}
	basePool.Close()
	warm := make([]*pgxpool.Conn, 0, config.MaxConns)
	for range config.MaxConns {
		connection, acquireErr := pool.Acquire(context.Background())
		if acquireErr != nil {
			t.Fatal(acquireErr)
		}
		warm = append(warm, connection)
	}
	for _, connection := range warm {
		connection.Release()
	}
	clock := testkit.NewClock(leaseTestStart)
	outbox := NewOutbox(pool, clock, nil)
	const messageCount = 600
	for i := range messageCount {
		enqueueTestMessage(t, outbox, pool, "alerts", fmt.Sprintf("message-%03d", i))
	}

	const workers = 12
	start := make(chan struct{})
	type claimedMessage struct {
		message  core.OutboxMessage
		consumer string
	}
	results := make(chan claimedMessage, messageCount*workers)
	errorsSeen := make(chan error, workers)
	claimCtx, cancelClaims := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancelClaims()
	var wait sync.WaitGroup
	for i := range workers {
		wait.Add(1)
		go func() {
			defer wait.Done()
			<-start
			consumer := fmt.Sprintf("worker-%d", i)
			for {
				messages, claimErr := outbox.Claim(claimCtx, consumer, "alerts", 7, time.Hour)
				if claimErr != nil {
					errorsSeen <- claimErr
					return
				}
				if len(messages) == 0 {
					return
				}
				for _, message := range messages {
					results <- claimedMessage{message: message, consumer: consumer}
				}
			}
		}()
	}
	close(start)
	wait.Wait()
	close(results)
	close(errorsSeen)
	for claimErr := range errorsSeen {
		t.Errorf("Claim: %v", claimErr)
	}
	seen := make(map[int64]string, messageCount)
	for claimed := range results {
		if consumer, exists := seen[claimed.message.ID]; exists {
			t.Fatalf("message %d claimed twice by %s and %s", claimed.message.ID, consumer, claimed.consumer)
		}
		seen[claimed.message.ID] = claimed.consumer
		if claimed.message.Attempts != 1 {
			t.Fatalf("message %d attempts = %d, want 1", claimed.message.ID, claimed.message.Attempts)
		}
	}
	if len(seen) != messageCount {
		t.Fatalf("distinct claimed messages = %d, want %d", len(seen), messageCount)
	}
}

func TestOutboxClaimOrderFollowsAvailabilityBeforeID(t *testing.T) {
	outbox, pool, clock := newTestOutbox(t)
	for _, key := range []string{"highest-id-last", "middle", "lowest-id-first"} {
		enqueueTestMessage(t, outbox, pool, "alerts", key)
	}
	if _, err := pool.Exec(context.Background(), `
UPDATE outbox
SET available_at = CASE dedup_key
    WHEN 'highest-id-last' THEN $1::timestamptz - interval '1 minute'
    WHEN 'middle' THEN $1::timestamptz - interval '2 minutes'
    WHEN 'lowest-id-first' THEN $1::timestamptz - interval '3 minutes'
END`, clock.Now()); err != nil {
		t.Fatal(err)
	}
	for index, want := range []string{"lowest-id-first", "middle", "highest-id-last"} {
		messages, claimErr := outbox.Claim(context.Background(), fmt.Sprintf("worker-%d", index), "alerts", 1, time.Minute)
		if claimErr != nil {
			t.Fatal(claimErr)
		}
		if len(messages) != 1 || messages[0].Key != want {
			t.Fatalf("claim %d = %+v, want key %q", index, messages, want)
		}
	}
}

func TestOutboxForeignRetryAndBuryLeaveCurrentClaimsUnchanged(t *testing.T) {
	outbox, pool, clock := newTestOutbox(t)
	for _, key := range []string{"retry", "bury"} {
		enqueueTestMessage(t, outbox, pool, "alerts", key)
	}
	messages, err := outbox.Claim(context.Background(), "owner", "alerts", 2, time.Minute)
	if err != nil || len(messages) != 2 {
		t.Fatalf("Claim = %+v, %v", messages, err)
	}
	byKey := map[string]core.OutboxMessage{}
	for _, message := range messages {
		byKey[message.Key] = message
	}
	if err := outbox.Retry(context.Background(), "foreign", byKey["retry"].ID, clock.Now().Add(time.Hour), "foreign retry"); !errors.Is(err, core.ErrClaimLost) {
		t.Fatalf("foreign Retry = %v, want ErrClaimLost", err)
	}
	if err := outbox.Bury(context.Background(), "foreign", byKey["bury"].ID, "foreign bury"); !errors.Is(err, core.ErrClaimLost) {
		t.Fatalf("foreign Bury = %v, want ErrClaimLost", err)
	}
	rows, err := pool.Query(context.Background(), `
SELECT dedup_key, locked_by, last_error, buried_at
FROM outbox
ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		var key, lockedBy string
		var lastError *string
		var buriedAt *time.Time
		if err := rows.Scan(&key, &lockedBy, &lastError, &buriedAt); err != nil {
			t.Fatal(err)
		}
		if lockedBy != "owner" || lastError != nil || buriedAt != nil {
			t.Fatalf("%s state locked_by=%q last_error=%v buried_at=%v", key, lockedBy, lastError, buriedAt)
		}
		count++
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if count != 2 {
		t.Fatalf("rows = %d, want 2", count)
	}
}
