// Package incident stores incident transitions and their transactional outbox
// messages.
package incident

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/store"
)

// Store persists incidents and announces their state transitions.
type Store struct {
	outbox core.Outbox
}

var _ core.IncidentStore = (*Store)(nil)

// NewStore constructs an incident store.
func NewStore(pool *pgxpool.Pool, outbox core.Outbox, reg prometheus.Registerer) *Store {
	if reg != nil {
		reg.MustRegister(newCollector(pool))
	}
	return &Store{outbox: outbox}
}

// Open opens or refreshes an incident and enqueues its transition atomically.
func (s *Store) Open(ctx context.Context, tx pgx.Tx, incident core.Incident) (int64, bool, error) {
	evidence := incident.Evidence
	if evidence == nil {
		evidence = []core.Evidence{}
	}
	encodedEvidence, err := json.Marshal(evidence)
	if err != nil {
		return 0, false, err
	}

	for {
		var id int64
		var previous core.Severity
		var storedPeak sql.NullString
		err := tx.QueryRow(ctx, `
SELECT id, severity, peak_severity
FROM incidents
WHERE kind = $1 AND dedup_key = $2 AND status = 'open'
FOR UPDATE`, incident.Kind, incident.Key).Scan(&id, &previous, &storedPeak)
		if err == nil {
			peak := peakSeverity(previous, storedPeak, incident.Severity)
			_, err = tx.Exec(ctx, `
UPDATE incidents
SET severity = $2, peak_severity = $3, title = $4, summary = $5, evidence = $6, updated_at = $7
WHERE id = $1`, id, incident.Severity, peak, incident.Title, incident.Summary, encodedEvidence, incident.At)
			if err != nil {
				return 0, false, store.Classify(err)
			}
			if severityRank(incident.Severity) > severityRank(previous) {
				key := fmt.Sprintf("%d/escalated/%s/%d", id, incident.Severity, incident.At.UnixMilli())
				event := core.IncidentEvent{
					IncidentID: id,
					Transition: core.IncidentEscalated,
					Severity:   incident.Severity,
				}
				if err := s.outbox.Enqueue(ctx, tx, core.OutboxTopicIncident, key, event); err != nil {
					return 0, false, err
				}
			}
			return id, false, nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return 0, false, store.Classify(err)
		}

		var chainID any
		if incident.ChainID != 0 {
			chainID = incident.ChainID
		}
		var laneID any
		if incident.LaneID != "" {
			laneID = incident.LaneID
		}
		var messageID any
		if incident.MessageID != nil {
			messageID = incident.MessageID.Bytes()
		}
		err = tx.QueryRow(ctx, `
INSERT INTO incidents (
    kind, dedup_key, severity, status, title, summary, provenance,
    data_source, chain_id, lane_id, message_id, evidence, opened_at, updated_at
)
VALUES ($1, $2, $3, 'open', $4, $5, $6, $7, $8, $9, $10, $11, $12, $12)
ON CONFLICT (kind, dedup_key) WHERE status = 'open' DO NOTHING
RETURNING id`, incident.Kind, incident.Key, incident.Severity, incident.Title,
			incident.Summary, incident.Provenance, incident.DataSource, chainID, laneID,
			messageID, encodedEvidence, incident.At).Scan(&id)
		if errors.Is(err, pgx.ErrNoRows) {
			continue
		}
		if err != nil {
			return 0, false, store.Classify(err)
		}
		event := core.IncidentEvent{
			IncidentID: id,
			Transition: core.IncidentOpened,
			Severity:   incident.Severity,
		}
		if err := s.outbox.Enqueue(ctx, tx, core.OutboxTopicIncident, fmt.Sprintf("%d/opened", id), event); err != nil {
			return 0, false, err
		}
		return id, true, nil
	}
}

func peakSeverity(previous core.Severity, stored sql.NullString, current core.Severity) any {
	highest := previous
	if stored.Valid && severityRank(core.Severity(stored.String)) > severityRank(highest) {
		highest = core.Severity(stored.String)
	}
	if severityRank(current) >= severityRank(highest) {
		return nil
	}
	return highest
}

// Resolve closes the open incident, records why, and enqueues the transition
// atomically. A resolution other than the two core defines is refused before
// anything is written.
func (s *Store) Resolve(
	ctx context.Context,
	tx pgx.Tx,
	kind core.IncidentKind,
	key string,
	resolution core.IncidentResolution,
	at time.Time,
) (bool, error) {
	switch resolution {
	case core.ResolutionCleared, core.ResolutionExpired:
	default:
		return false, core.Errorf(core.KindInvalidRequest, "incident.resolve", "unknown resolution %q", resolution)
	}
	var id int64
	var severity core.Severity
	err := tx.QueryRow(ctx, `
UPDATE incidents
SET status = 'resolved', updated_at = $3, resolved_at = $3, resolution = $4
WHERE kind = $1 AND dedup_key = $2 AND status = 'open'
RETURNING id, severity`, kind, key, at, resolution).Scan(&id, &severity)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, store.Classify(err)
	}
	event := core.IncidentEvent{
		IncidentID: id,
		Transition: core.IncidentResolved,
		Severity:   severity,
	}
	if err := s.outbox.Enqueue(ctx, tx, core.OutboxTopicIncident, fmt.Sprintf("%d/resolved", id), event); err != nil {
		return false, err
	}
	return true, nil
}

func severityRank(severity core.Severity) int {
	switch severity {
	case core.SeverityInfo:
		return 1
	case core.SeverityWarning:
		return 2
	case core.SeverityCritical:
		return 3
	default:
		return 0
	}
}
