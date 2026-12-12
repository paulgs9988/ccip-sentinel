package coord

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/store"
)

// Outbox is a PostgreSQL transactional outbox.
type Outbox struct {
	pool  *pgxpool.Pool
	clock core.Clock

	delivered *prometheus.CounterVec
	retries   *prometheus.CounterVec
	buried    *prometheus.CounterVec
}

var _ core.Outbox = (*Outbox)(nil)

// NewOutbox constructs a transactional outbox.
func NewOutbox(pool *pgxpool.Pool, clock core.Clock, reg prometheus.Registerer) *Outbox {
	o := &Outbox{
		pool:  pool,
		clock: clock,
		delivered: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "sentinel_outbox_delivered_total",
			Help: "Outbox messages acknowledged as delivered.",
		}, []string{"topic"}),
		retries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "sentinel_outbox_retries_total",
			Help: "Outbox messages rescheduled after delivery failure.",
		}, []string{"topic"}),
		buried: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "sentinel_outbox_buried_total",
			Help: "Outbox messages marked permanently undeliverable.",
		}, []string{"topic"}),
	}
	if reg != nil {
		reg.MustRegister(o.delivered, o.retries, o.buried, newOutboxCollector(pool, clock))
	}
	return o
}

// Enqueue stores one idempotently keyed message in the caller's transaction.
func (o *Outbox) Enqueue(ctx context.Context, tx pgx.Tx, topic, key string, payload any) error {
	encoded, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	now := o.clock.Now()
	_, err = tx.Exec(ctx, `
INSERT INTO outbox (topic, dedup_key, payload, created_at, available_at)
VALUES ($1, $2, $3, $4, $4)
ON CONFLICT (topic, dedup_key) DO NOTHING`, topic, key, encoded, now)
	return store.Classify(err)
}

// Claim claims due messages without waiting behind other claimers.
func (o *Outbox) Claim(
	ctx context.Context,
	consumer, topic string,
	limit int,
	visibility time.Duration,
) ([]core.OutboxMessage, error) {
	if limit <= 0 {
		return []core.OutboxMessage{}, nil
	}
	now := o.clock.Now()
	rows, err := o.pool.Query(ctx, `
WITH candidates AS (
    SELECT id
    FROM outbox
    WHERE topic = $1
      AND delivered_at IS NULL
      AND buried_at IS NULL
      AND available_at <= $2
      AND (locked_by IS NULL OR locked_until <= $2)
    ORDER BY available_at, id
    FOR UPDATE SKIP LOCKED
    LIMIT $3
), claimed AS (
    UPDATE outbox AS o
    SET locked_by = $4, locked_until = $5, attempts = o.attempts + 1
    FROM candidates AS c
    WHERE o.id = c.id
    RETURNING o.id, o.topic, o.dedup_key, o.payload, o.created_at, o.attempts, o.available_at
)
SELECT id, topic, dedup_key, payload, created_at, attempts
FROM claimed
ORDER BY available_at, id`, topic, now, limit, consumer, now.Add(visibility))
	if err != nil {
		return nil, store.Classify(err)
	}
	defer rows.Close()

	messages := make([]core.OutboxMessage, 0, limit)
	for rows.Next() {
		var message core.OutboxMessage
		if err := rows.Scan(&message.ID, &message.Topic, &message.Key, &message.Payload, &message.CreatedAt, &message.Attempts); err != nil {
			return nil, store.Classify(err)
		}
		messages = append(messages, message)
	}
	if err := rows.Err(); err != nil {
		return nil, store.Classify(err)
	}
	return messages, nil
}

// Ack marks only messages currently owned by consumer as delivered.
func (o *Outbox) Ack(ctx context.Context, consumer string, ids ...int64) (int, error) {
	if len(ids) == 0 {
		return 0, nil
	}
	rows, err := o.pool.Query(ctx, `
UPDATE outbox
SET delivered_at = $3, locked_by = NULL, locked_until = NULL
WHERE id = ANY($1) AND locked_by = $2
  AND delivered_at IS NULL AND buried_at IS NULL
RETURNING topic`, ids, consumer, o.clock.Now())
	if err != nil {
		return 0, store.Classify(err)
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		var topic string
		if err := rows.Scan(&topic); err != nil {
			return 0, store.Classify(err)
		}
		o.delivered.WithLabelValues(topic).Inc()
		count++
	}
	if err := rows.Err(); err != nil {
		return 0, store.Classify(err)
	}
	return count, nil
}

// Retry releases a current claim and schedules its next delivery attempt.
func (o *Outbox) Retry(ctx context.Context, consumer string, id int64, retryAt time.Time, reason string) error {
	var topic string
	err := o.pool.QueryRow(ctx, `
UPDATE outbox
SET available_at = $3, last_error = $4, locked_by = NULL, locked_until = NULL
WHERE id = $1 AND locked_by = $2
  AND delivered_at IS NULL AND buried_at IS NULL
RETURNING topic`, id, consumer, retryAt, reason).Scan(&topic)
	if errors.Is(err, pgx.ErrNoRows) {
		return core.ErrClaimLost
	}
	if err != nil {
		return store.Classify(err)
	}
	o.retries.WithLabelValues(topic).Inc()
	return nil
}

// Bury permanently removes a currently claimed message from delivery.
func (o *Outbox) Bury(ctx context.Context, consumer string, id int64, reason string) error {
	var topic string
	err := o.pool.QueryRow(ctx, `
UPDATE outbox
SET buried_at = $3, last_error = $4, locked_by = NULL, locked_until = NULL
WHERE id = $1 AND locked_by = $2
  AND delivered_at IS NULL AND buried_at IS NULL
RETURNING topic`, id, consumer, o.clock.Now(), reason).Scan(&topic)
	if errors.Is(err, pgx.ErrNoRows) {
		return core.ErrClaimLost
	}
	if err != nil {
		return store.Classify(err)
	}
	o.buried.WithLabelValues(topic).Inc()
	return nil
}

var _ core.PruneFunc = PruneOutbox

// PruneOutbox removes a bounded batch of old delivered messages in the
// caller's transaction. It is a core.PruneFunc; it changes no row that it
// keeps, so it has no use for the time of the call.
func PruneOutbox(ctx context.Context, tx pgx.Tx, _, cutoff time.Time, limit int) (int, error) {
	if limit <= 0 {
		return 0, nil
	}
	command, err := tx.Exec(ctx, `
DELETE FROM outbox
WHERE id = ANY(ARRAY(
    SELECT id FROM outbox
    WHERE delivered_at IS NOT NULL AND delivered_at < $1
    LIMIT $2
))`, cutoff, limit)
	if err != nil {
		return 0, store.Classify(err)
	}
	return int(command.RowsAffected()), nil
}
